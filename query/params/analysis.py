"""
Inference of a query's parameters from its template (the Jinja AST).

`analyze(ast, exclude)` returns an InferredParam per template variable,
classified by how the template uses it:

| usage                                        | inferred                       |
|----------------------------------------------|--------------------------------|
| `{{ x }}` (also `x | upper`, `x ~ 'a'`)      | value; required unless guarded |
| `{{ x | default(<literal>) }}`               | optional, default = literal    |
| `{% if x %}`, `not x`, `x is defined`        | flag (when only tested)        |
| `{% for i in x %}`, `x | join(...)`          | list                           |
| `x == 'a'`, `x in ('a', 'b')` with literals  | choice, choices = the literals |
| `x.attr`, `x['key']`                         | object                         |
| anything else                                | unknown                        |

Kind, when a variable is used in several ways (first match wins):
object > list > choice > value > flag (only tested) > unknown.

A variable is required only when the analysis can prove it: it is output, or
an attribute of it is taken, outside a guard. Guards: the body of an `if` (or
inline `if`) whose test requires the name to be defined (`x`, `x is defined`,
`x == <literal>`, joined by `and`), and the `else` of a test that requires it
to be undefined (`not x`, `x is undefined`). Macro and call-block bodies count
as guarded: they only output when called. Anything the analysis can't follow
(`{% set y = x %}{{ y }}`) is optional; render catches the real case.

Variables are reported in order of first appearance.

Includes and imports (with `env`):
- `{% include 'x.sql' %}` (also a list of names: the first that exists) is
  followed with the guards at the include. Its variables get
  `InferredParam.template` unless the query itself uses them. Names the
  query or an including template stores (`{% set %}`, loop variables, macro
  arguments) are not parameters of an included template.
- `{% include ... without context %}` and imports without context (the
  default) are skipped: they don't see the parameters.
- `{% import/from ... with context %}` is followed with every use guarded
  (only macros output).
- A dynamic name, a template that is missing or has a syntax error, and
  `{% extends %}` give `not_analysed` (info). An include of a template that
  is already being followed (a cycle) is skipped.

The analysis never raises on a parsed template; it returns its issues.
"""

from collections.abc import Iterable
from dataclasses import dataclass
from enum import StrEnum
from typing import Any

from jinja2 import Environment, TemplateNotFound, TemplateSyntaxError, meta, nodes

from query.params.meta import DeclaredParam, Issue, QueryMeta
from query.params.types import is_list_type


class ParamKind(StrEnum):
    VALUE = 'value'
    FLAG = 'flag'
    LIST = 'list'
    CHOICE = 'choice'
    OBJECT = 'object'
    UNKNOWN = 'unknown'


@dataclass(frozen=True)
class InferredParam:
    """
    A parameter as inferred from the template.

    Fields:
    - name: The variable.
    - kind: How the template uses it.
    - optional: False only if the template outputs it unguarded.
    - default: The literal of `| default(...)`, if all such uses agree.
    - choices: The literals it is compared with (kind choice only).
    - template: The included template it was found in; None for the query
      itself.
    """
    name: str
    kind: ParamKind
    optional: bool
    default: Any = None
    choices: tuple[Any, ...] | None = None
    template: str | None = None


@dataclass(frozen=True)
class EffectiveParam:
    """
    A parameter as it applies: each field declared if present, otherwise
    inferred.

    Fields:
    - name: The parameter.
    - inferred: The inference; None if not used in the template.
    - declared: The declaration; None if not in the meta block.
    - kind: From the declared type or choices, otherwise inferred.
    - type: Declared; 'bool' for an inferred flag; otherwise None.
    - optional: See `is_optional`.
    - default, choices: Declared, otherwise inferred.
    """
    name: str
    inferred: InferredParam | None
    declared: DeclaredParam | None
    kind: ParamKind
    type: str | None
    optional: bool
    default: Any
    choices: tuple[Any, ...] | None


# region walk
class _Use(StrEnum):
    OUTPUT = 'output'
    TEST = 'test'
    ITERATE = 'iterate'
    ATTR = 'attr'
    COMPARE = 'compare'
    DEFAULT = 'default'
    OTHER = 'other'


@dataclass(frozen=True)
class _Seen:
    use: _Use
    guarded: bool
    values: tuple[Any, ...] = ()


# How a bare Name is used in each expression context.
_MODE_USE = {
    'output': _Use.OUTPUT,
    'test': _Use.TEST,
    'iterate': _Use.ITERATE,
    'attr': _Use.ATTR,
    'other': _Use.OTHER,
}
_DEFAULT_FILTERS = frozenset({'default', 'd'})
_COMPARE_OPS = frozenset({'eq', 'ne', 'in', 'notin'})
_OPERATORS = (nodes.BinExpr, nodes.UnaryExpr, nodes.Concat)


class _Walker:
    def __init__(self, exclude: set[str], env: Environment | None) -> None:
        self.exclude = exclude
        self.env = env
        self.seen: dict[str, list[_Seen]] = {}
        self.origin: dict[str, str | None] = {}     # template of first use; None: the query
        self.candidates: dict[str, str | None] = {}  # every parameter name, with its template
        self.issues: list[Issue] = []
        self.template: str | None = None             # template being walked; None: the query
        self.names: set[str] = set()                  # parameter names of that template
        self.stack: list[str] = []                    # included templates being followed
        self.stored: set[str] = set()                 # names stored by the templates on the stack

    def record(self, name: str, use: _Use, guarded: bool, values: tuple[Any, ...] = ()) -> None:
        if name in self.names:
            self.seen.setdefault(name, []).append(_Seen(use, guarded, values))
            if self.template is None or name not in self.origin:
                self.origin[name] = self.template

    def issue(self, message: str) -> None:
        where = f"in `{self.template}`: " if self.template is not None else ''
        self.issues.append(Issue('info', 'not_analysed', None, where + message))

    def enter(self, ast: nodes.Template, template: str | None, guards: frozenset[str], soft: bool) -> None:
        """Walk `ast` (the query, or an included template) with `guards`."""
        saved = (self.template, self.names, self.stored)
        self.stored = self.stored | _stored(ast)
        names = meta.find_undeclared_variables(ast) - self.exclude
        if template is not None:
            names -= saved[2]                         # stored by the including templates
            self.stack.append(template)
        self.template, self.names = template, names
        for name in names:
            self.candidates.setdefault(name, template)
        try:
            self.stmts(ast.body, guards, soft)
        finally:
            if template is not None:
                self.stack.pop()
            self.template, self.names, self.stored = saved

    def follow(self, node: nodes.Include | nodes.Import | nodes.FromImport, guards: frozenset[str], soft: bool) -> None:
        """An include or import: walk the template it names, if it sees the context."""
        what = 'include' if isinstance(node, nodes.Include) else 'import'
        candidates = _static_names(node.template)
        if candidates is None:
            self.expr(node.template, 'other', guards, soft)
            if node.with_context:
                self.issue(f"{what} with a dynamic name is not followed")
            return
        if not node.with_context:
            return
        if self.env is None or self.env.loader is None:
            self.issue(f"{what} of `{candidates[0]}` is not followed: no template loader")
            return
        for name in candidates:
            if name in self.stack:
                return                                # a cycle: already being followed
            try:
                source, *_ = self.env.loader.get_source(self.env, name)
            except TemplateNotFound:
                continue
            except Exception as e:                    # never let the analysis raise
                self.issue(f"{what} of `{name}` is not followed: {type(e).__name__}: {e}")
                return
            try:
                ast = self.env.parse(source, name=name)
            except TemplateSyntaxError as e:
                self.issue(f"{what} of `{name}` is not followed: syntax error on line {e.lineno}")
                return
            self.enter(ast, name, guards, soft or what == 'import')
            return
        self.issue(f"{what} of `{' or '.join(candidates)}` is not followed: template not found")

    # statements
    def stmts(self, body: Iterable[nodes.Node], guards: frozenset[str], soft: bool) -> None:
        for node in body:
            self.stmt(node, guards, soft)

    def stmt(self, node: nodes.Node, guards: frozenset[str], soft: bool) -> None:
        if isinstance(node, nodes.Output):
            for child in node.nodes:
                self.expr(child, 'output', guards, soft)
        elif isinstance(node, nodes.If):
            self.if_(node, guards, soft)
        elif isinstance(node, nodes.For):
            self.expr(node.iter, 'iterate', guards, soft)
            if node.test is not None:
                self.expr(node.test, 'test', guards, soft)
            self.stmts(node.body, guards, soft)
            self.stmts(node.else_, guards, soft)
        elif isinstance(node, (nodes.Include, nodes.Import, nodes.FromImport)):
            self.follow(node, guards, soft)
        elif isinstance(node, nodes.Extends):
            self.expr(node.template, 'other', guards, soft)
            self.issue('extends is not followed')
        elif isinstance(node, (nodes.Macro, nodes.CallBlock)):
            if isinstance(node, nodes.CallBlock):
                self.expr(node.call, 'other', guards, soft)
            for default in node.defaults:
                self.expr(default, 'other', guards, soft)
            self.stmts(node.body, guards, soft=True)
        else:
            self.children(node, guards, soft)

    def if_(self, node: nodes.If, guards: frozenset[str], soft: bool) -> None:
        self.expr(node.test, 'test', guards, soft)
        self.stmts(node.body, guards | _defined_if_true(node.test), soft)
        rest = guards | _defined_if_false(node.test)
        for elif_ in node.elif_:
            self.expr(elif_.test, 'test', rest, soft)
            self.stmts(elif_.body, rest | _defined_if_true(elif_.test), soft)
            rest = rest | _defined_if_false(elif_.test)
        self.stmts(node.else_, rest, soft)

    def children(self, node: nodes.Node, guards: frozenset[str], soft: bool) -> None:
        for child in node.iter_child_nodes():
            if isinstance(child, nodes.Expr):
                self.expr(child, 'other', guards, soft)
            else:
                self.stmt(child, guards, soft)

    # expressions
    def expr(self, node: nodes.Node, mode: str, guards: frozenset[str], soft: bool) -> None:
        if isinstance(node, nodes.Name):
            if node.ctx == 'load':
                self.record(node.name, _MODE_USE[mode], soft or node.name in guards)
        elif isinstance(node, nodes.Filter) and node.node is not None:
            self.filter(node, mode, guards, soft)
        elif isinstance(node, (nodes.Getattr, nodes.Getitem)):
            self.expr(node.node, 'attr', guards, soft)
            if isinstance(node, nodes.Getitem):
                self.expr(node.arg, 'other', guards, soft)
        elif isinstance(node, nodes.Test):
            self.expr(node.node, 'test', guards, soft)
            self.args(node, guards, soft)
        elif isinstance(node, nodes.Compare):
            self.compare(node, guards, soft)
        elif isinstance(node, (nodes.Not, nodes.And, nodes.Or)):
            for child in node.iter_child_nodes():
                self.expr(child, 'test', guards, soft)
        elif isinstance(node, nodes.CondExpr):
            self.expr(node.test, 'test', guards, soft)
            self.expr(node.expr1, mode, guards | _defined_if_true(node.test), soft)
            if node.expr2 is not None:
                self.expr(node.expr2, mode, guards | _defined_if_false(node.test), soft)
        elif isinstance(node, _OPERATORS):
            for child in node.iter_child_nodes():
                self.expr(child, mode, guards, soft)
        else:
            for child in node.iter_child_nodes():
                self.expr(child, 'other', guards, soft)

    def filter(self, node: nodes.Filter, mode: str, guards: frozenset[str], soft: bool) -> None:
        if node.name in _DEFAULT_FILTERS and isinstance(node.node, nodes.Name):
            literal = _literal(node.args[0]) if node.args else _Missing
            if literal is not _Missing:
                self.record(node.node.name, _Use.DEFAULT, True, (literal,))
            # Never undefined past `default`: the use itself is guarded.
            self.expr(node.node, mode, guards | {node.node.name}, soft)
        elif node.name == 'join':
            self.expr(node.node, 'iterate', guards, soft)
        else:
            self.expr(node.node, mode, guards, soft)
        self.args(node, guards, soft)

    def args(self, node: nodes.Filter | nodes.Test, guards: frozenset[str], soft: bool) -> None:
        for arg in [*node.args, *(kw.value for kw in node.kwargs)]:
            self.expr(arg, 'other', guards, soft)
        for dyn in (node.dyn_args, node.dyn_kwargs):
            if dyn is not None:
                self.expr(dyn, 'other', guards, soft)

    def compare(self, node: nodes.Compare, guards: frozenset[str], soft: bool) -> None:
        values = _compared_literals(node)
        if values is not None:
            name = node.expr.name
            self.record(name, _Use.COMPARE, soft or name in guards, values)
            return
        self.expr(node.expr, 'other', guards, soft)
        for op in node.ops:
            self.expr(op.expr, 'other', guards, soft)


class _MissingType:
    pass


_Missing = _MissingType()


def _literal(node: nodes.Node) -> Any:
    """The constant value of `node` (a literal, list or tuple of literals); _Missing otherwise."""
    if not isinstance(node, (nodes.Const, nodes.List, nodes.Tuple)):
        return _Missing
    try:
        return node.as_const()
    except nodes.Impossible:
        return _Missing


def _compared_literals(node: nodes.Compare) -> tuple[Any, ...] | None:
    """Literals a Name is compared with (`x == 'a'`, `x in ('a', 'b')`); None if not that form."""
    if not isinstance(node.expr, nodes.Name) or not node.ops:
        return None
    values: list[Any] = []
    for op in node.ops:
        if op.op not in _COMPARE_OPS:
            return None
        literal = _literal(op.expr)
        if literal is _Missing:
            return None
        if op.op in ('in', 'notin'):
            if not isinstance(literal, (list, tuple)):
                return None
            values.extend(literal)
        else:
            values.append(literal)
    return tuple(values)


def _static_names(node: nodes.Node) -> list[str] | None:
    """Template names of an include or import: a literal or a list of literals; None if dynamic."""
    literal = _literal(node)
    if isinstance(literal, str):
        return [literal]
    if isinstance(literal, (list, tuple)) and literal and all(isinstance(n, str) for n in literal):
        return list(literal)
    return None


def _stored(ast: nodes.Template) -> set[str]:
    """Names `ast` stores anywhere: `{% set %}`, loop targets, macro arguments."""
    return {n.name for n in ast.find_all(nodes.Name) if n.ctx in ('store', 'param')}


def _defined_if_true(test: nodes.Node) -> frozenset[str]:
    """Names that must be defined when `test` is true."""
    if isinstance(test, nodes.Name):
        return frozenset({test.name})
    if isinstance(test, nodes.Test) and test.name == 'defined' and isinstance(test.node, nodes.Name):
        return frozenset({test.node.name})
    if isinstance(test, nodes.Compare) and isinstance(test.expr, nodes.Name):
        if all(op.op in ('eq', 'in') for op in test.ops) and _compared_literals(test) is not None:
            return frozenset({test.expr.name})
    if isinstance(test, nodes.And):
        return _defined_if_true(test.left) | _defined_if_true(test.right)
    if isinstance(test, nodes.Not):
        return _defined_if_false(test.node)
    return frozenset()


def _defined_if_false(test: nodes.Node) -> frozenset[str]:
    """Names that must be defined when `test` is false."""
    if isinstance(test, nodes.Not):
        return _defined_if_true(test.node)
    if isinstance(test, nodes.Test) and test.name == 'undefined' and isinstance(test.node, nodes.Name):
        return frozenset({test.node.name})
    if isinstance(test, nodes.Or):
        return _defined_if_false(test.left) | _defined_if_false(test.right)
    return frozenset()


# region combine
def _inferred(name: str, seen: list[_Seen], template: str | None) -> InferredParam:
    uses = {s.use for s in seen}
    if _Use.ATTR in uses:
        kind = ParamKind.OBJECT
    elif _Use.ITERATE in uses:
        kind = ParamKind.LIST
    elif _Use.COMPARE in uses:
        kind = ParamKind.CHOICE
    elif _Use.OUTPUT in uses:
        kind = ParamKind.VALUE
    elif uses and uses <= {_Use.TEST, _Use.DEFAULT}:
        kind = ParamKind.FLAG
    else:
        kind = ParamKind.UNKNOWN
    optional = not any(s.use in (_Use.OUTPUT, _Use.ATTR) and not s.guarded for s in seen)
    defaults = [s.values[0] for s in seen if s.use is _Use.DEFAULT]
    default = defaults[0] if defaults and all(_same(d, defaults[0]) for d in defaults) else None
    choices = None
    if kind is ParamKind.CHOICE:
        found: list[Any] = []
        for s in seen:
            for v in s.values if s.use is _Use.COMPARE else ():
                if not any(_same(v, f) for f in found):
                    found.append(v)
        choices = tuple(found)
    return InferredParam(name, kind, optional, default, choices, template)


def _same(a: Any, b: Any) -> bool:
    """Equal and of the same type (1, True and 1.0 differ)."""
    return type(a) is type(b) and a == b


def analyze(
    ast: nodes.Template,
    exclude: Iterable[str] = (),
    env: Environment | None = None,
) -> tuple[dict[str, InferredParam], list[Issue]]:
    """
    The template variables of `ast` and of the templates it includes (as
    `find_undeclared_variables` gives them, minus `exclude`), classified by
    their use, in order of first appearance; and the issues (not_analysed).
    Includes and imports are followed through `env`'s loader.
    """
    walker = _Walker(set(exclude), env)
    walker.enter(ast, None, frozenset(), soft=False)
    found = {
        name: _inferred(name, seen, walker.origin[name])
        for name, seen in walker.seen.items()
    }
    # A name find_undeclared_variables reports but the walk didn't see.
    for name in sorted(walker.candidates.keys() - found.keys()):
        found[name] = InferredParam(
            name, ParamKind.UNKNOWN, optional=True, template=walker.candidates[name],
        )
    return found, walker.issues


# region resolve
def resolve(
    query_meta: QueryMeta | None,
    inferred: dict[str, InferredParam],
) -> dict[str, EffectiveParam]:
    """
    The effective parameters: declared ones in block order, then the
    undeclared inferred ones in order of appearance.
    """
    declared = query_meta.parameters if query_meta is not None else {}
    names = [*declared, *(n for n in inferred if n not in declared)]
    return {name: _effective(name, declared.get(name), inferred.get(name)) for name in names}


def is_optional(p: DeclaredParam | None, i: InferredParam | None) -> bool:
    """
    Whether a parameter may be omitted: true with a declared default;
    otherwise the declared `optional`; otherwise inferred; true for a
    parameter the template doesn't use.
    """
    if p is not None and p.default is not None:
        return True
    if p is not None and p.optional is not None:
        return p.optional
    return i.optional if i is not None else True


def _effective(name: str, p: DeclaredParam | None, i: InferredParam | None) -> EffectiveParam:
    if p is not None and is_list_type(p.type):
        kind = ParamKind.LIST
    elif p is not None and p.type == 'bool':
        kind = ParamKind.FLAG
    elif p is not None and p.choices is not None:
        kind = ParamKind.CHOICE
    elif i is not None:
        kind = i.kind
    else:
        kind = ParamKind.VALUE
    if p is not None and p.type is not None:
        type_ = p.type
    else:
        type_ = 'bool' if i is not None and i.kind is ParamKind.FLAG else None
    optional = is_optional(p, i)

    def field(attr: str) -> Any:
        if p is not None and getattr(p, attr) is not None:
            return getattr(p, attr)
        return getattr(i, attr) if i is not None else None

    return EffectiveParam(
        name=name, inferred=i, declared=p, kind=kind, type=type_,
        optional=optional, default=field('default'), choices=field('choices'),
    )
