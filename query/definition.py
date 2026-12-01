import difflib
import re
import warnings
from collections.abc import Mapping
from dataclasses import dataclass, field
from functools import cached_property
from pathlib import Path
from types import TracebackType
from typing import Any, TypeAlias

from jinja2 import (
    BaseLoader,
    Environment,
    FileSystemLoader,
    TemplateError as JinjaTemplateError,
    TemplateNotFound,
    TemplateSyntaxError,
    Undefined,
    UndefinedError,
    meta,
)

import sqlparse
from sqlparse.sql import Token, TokenList
from sqlparse.tokens import CTE, DML

from query import utils
from query.wrap import aggspec
from query.wrap import compose
from query.wrap.keywords import TRIGGERS, WrapKeywords, docstring
from query.config import CONFIG, get_paths_from_config
from query.params import analysis
from query.params.analysis import EffectiveParam, InferredParam
from query.params.checks import (
    check_connection,
    check_declared,
    check_inferred,
    declared_defaults,
    is_passed,
)
from query.params.meta import Issue, QueryMeta, read_meta
from query import errors
from query.errors import (
    InvalidKeyword,
    KeywordError,
    ParamError,
    ParamWarning,
    QueryNotFound,
    TemplateError,
    TemplateRaise,
)


SqlString: TypeAlias = str

DEFAULT_QUERY_NAME = '<inline>'


def get_template_loader(
    paths: Path|str|list[Path|str]|None = None,
) -> FileSystemLoader:
    if paths is None:
        paths = []
    elif isinstance(paths, (Path, str)):
        paths = [paths]
    paths = [*paths, '.', *get_paths_from_config('queries', flatten=True)]
    return FileSystemLoader(paths)


# Owner of an Undefined for a variable that was not passed at all (as opposed
# to a missing attribute of a passed value). Taken from Jinja's own default
# rather than imported, so a change of the sentinel doesn't break the import.
_NO_OWNER = Undefined()._undefined_obj


class NotPassed(UndefinedError):
    """
    Raised by OutputUndefined for a variable that was not passed. Internal:
    `Query.render` converts it to TemplateError.
    """

    def __init__(self, name: str) -> None:
        super().__init__(f"'{name}' is undefined")
        self.name = name


class OutputUndefined(Undefined):
    """
    Undefined that fails when output (converted to text), so a variable that
    is not passed can't silently render as ''. Tests, iteration and filters
    such as `default` and `join` behave as with Jinja's default Undefined.
    """
    __slots__ = ()

    def __str__(self) -> str:
        if self._undefined_obj is _NO_OWNER:
            raise NotPassed(self._undefined_name)
        self._fail_with_undefined_error()


def get_environment(
    paths: Path|str|list[Path|str]|None = None,
    loader: BaseLoader|None = None,
) -> Environment:
    """
    Jinja environment for query templates: the loader (`paths` plus the
    configured query folders and '.', or `loader`), the `raise()` helper and
    the `format_string` filter, and OutputUndefined. Build custom environments
    with this function: one made directly with `jinja2.Environment` renders a
    variable that is not passed as ''.
    """
    if loader is None:
        loader = get_template_loader(paths)

    def raise_helper(msg):
        # https://stackoverflow.com/a/29262304/10403856
        raise TemplateRaise(msg)

    def format_string(text: str, fmt: str, *args):
        return fmt.format(text, *args)

    env = Environment(
        loader=loader,
        trim_blocks=True,
        lstrip_blocks=True,
        undefined=OutputUndefined,
    )
    env.globals['raise'] = raise_helper
    env.filters['format_string'] = format_string
    return env


ENV: Environment = get_environment()


# Keywords execute_query consumes before the template sees them: its own
# keyword parameters and get_sql's options. A template variable with one of
# these names gets no value through execute_query (it raises). Kept explicit;
# a test checks it against both signatures.
EXECUTION_KEYWORDS: frozenset[str] = frozenset({
    'env', 'parse_dates', 'index_col', 'dtype', 'dtype_backend', 'squeeze',
    'raise_errors', 'max_rows', 'progress',
    'print_sql', 'save_to_path', 'print_vars',
})
# Template variables that can't get a value: reported as reserved_name.
RESERVED_NAMES: dict[str, str] = {
    **{
        name: f"`{name}` is a library keyword: passing it raises KeywordError. "
              "Rename the variable."
        for name in TRIGGERS
    },
    **{
        name: f"`{name}` is a keyword of execute_query: it never reaches the "
              "template, and execute_query raises KeywordError. Rename the variable."
        for name in EXECUTION_KEYWORDS
    },
}
# Defaults for the aggregation keywords, from config; applied by Query.render.
AGG_DEFAULTS: dict[str, Any] = CONFIG['defaults']['aggregation']
DOCSTRING: str = docstring(AGG_DEFAULTS)


# region query
@dataclass(frozen=True)
class Query:
    """
    A query template: from a query file, or inline text.

    Fields:
    - text: SQL/Jinja source: file contents, or the string as passed.
    - name: As passed ('matching/eindstatus') for `from_name`, the resolved
        path for `from_path`, '<inline>' for `from_text`.
    - path: Resolved file path; None for inline SQL.
    - env: Jinja environment used for rendering and analysis.
    """
    text: str
    name: str
    path: str | None
    env: Environment = field(default=ENV, repr=False, compare=False)

    @classmethod
    def from_name(cls, name: str | Path, env: Environment | None = None) -> 'Query':
        """
        Query file `name`, found through the loader's search paths (the
        configured query folders and '.'). '.sql' is added if missing.

        Raises:
        - QueryNotFound: No such file in the search paths.
        """
        env = ENV if env is None else env
        query = _find(name, env)
        if query is None:
            raise _query_not_found(str(name), env)
        return query

    @classmethod
    def from_path(cls, path: str | Path, env: Environment | None = None) -> 'Query':
        """
        Query file at `path`, anywhere on disk (e.g. an absolute path the
        loader can't find). `{% include %}` in it still goes through the loader.

        Raises:
        - QueryNotFound: The file can't be read.
        """
        path = Path(path).resolve()
        try:
            text = path.read_text(encoding='utf-8')
        except OSError:
            raise QueryNotFound(query_name=str(path), searched=[], suggestions=[]) from None
        return cls(text, name=str(path), path=str(path), env=ENV if env is None else env)

    @classmethod
    def from_text(cls, text: str, env: Environment | None = None) -> 'Query':
        """Inline query template `text`."""
        return cls(text, name=DEFAULT_QUERY_NAME, path=None, env=ENV if env is None else env)

    def params(self) -> set[str]:
        """Template variables of the query (not following `{% include %}`)."""
        return meta.find_undeclared_variables(self.env.parse(self.text))

    @cached_property
    def _meta_read(self) -> tuple[QueryMeta | None, list[Issue]]:
        return read_meta(self.text)

    @cached_property
    def meta(self) -> QueryMeta | None:
        """
        The meta block (`{# meta ... #}` first in the file); None if there
        is none or it is not valid TOML. Issues in the block: `check`.
        """
        return self._meta_read[0]

    @cached_property
    def _analysis(self) -> tuple[dict[str, InferredParam], list[Issue]] | TemplateSyntaxError:
        try:
            ast = self.env.parse(self.text)
        except TemplateSyntaxError as e:
            return e
        return analysis.analyze(ast, exclude=AGG_DEFAULTS, env=self.env)

    def _variables(self) -> set[str] | None:
        """Names of the analysed variables (following includes); None on a syntax error."""
        found = self._analysis
        return None if isinstance(found, TemplateSyntaxError) else set(found[0])

    def analyze(self) -> dict[str, InferredParam]:
        """
        The template variables, classified by how the template uses them
        (see `query.params.analysis`), including those of the templates it
        includes. The aggregation defaults (AGG_DEFAULTS) are left out: the
        library supplies them. What couldn't be followed is reported by
        `check` (not_analysed).

        Raises:
        - TemplateError: The template has a syntax error.
        """
        found = self._analysis
        if isinstance(found, TemplateSyntaxError):
            raise _template_error(found, self, {}) from found
        return dict(found[0])

    def resolve(self) -> dict[str, EffectiveParam]:
        """
        The effective parameters: declared fields where present, otherwise
        inferred. Declared parameters in block order, then the others.

        Raises:
        - TemplateError: The template has a syntax error.
        """
        return analysis.resolve(self.meta, self.analyze())

    def check(
        self,
        params: Mapping[str, Any] | None = None,
        *,
        connection: str | None = None,
    ) -> list[Issue]:
        """
        Issues of the meta block; of `params` against the declared parameters
        (missing_required, type_mismatch, invalid_choice); of the template
        against the meta block and `params` (missing_inferred,
        unused_declared, undeclared, reserved_name, not_analysed). With
        `connection`: connection_mismatch if the block declares another one.
        None passed counts as not passed.
        A template with a syntax error gets no inferred issues (render
        reports the error).
        """
        params = {} if params is None else params
        meta, issues = self._meta_read
        issues = list(issues)
        analysed = not isinstance(self._analysis, TemplateSyntaxError)
        if meta is not None:
            issues += check_declared(meta, params, self._analysis[0] if analysed else None)
            if connection is not None:
                issues += check_connection(meta, connection)
        if analysed:
            inferred, not_analysed = self._analysis
            issues += not_analysed
            issues += check_inferred(meta, inferred, params, RESERVED_NAMES)
        return issues

    def render(self, **params) -> 'SQL':
        """
        Render the query with `params`. When the query has a meta block, the
        parameters are checked first and declared defaults are injected for
        parameters not passed (None counts as not passed); warnings are
        emitted as ParamWarning. The aggregation defaults (AGG_DEFAULTS) are
        used for rendering. `SQL.params` holds `params` as passed,
        `SQL.defaults` the injected defaults.

        Raises:
        - ParamError: The meta block is invalid, or `params` violate the
          declared parameters. Nothing is rendered.
        Warnings (ParamWarning): unknown_field, unused_declared, reserved_name.
        - TemplateError: Rendering the query (or a file it includes) failed,
          e.g. a variable that is not passed is output.
        - KeywordError: Library keywords (where, values, ...) are invalid,
          or a passed library keyword is also a variable of the query.
        """
        _check_keyword_clash(self, params)
        issues = self.check(params)
        found = [i for i in issues if i.level == 'error']
        if found:
            raise ParamError(self.name, issues=tuple(found), passed=dict(params), path=self.path)
        # missing_inferred is for forms; render raises on the real case.
        _warn(self.name, [i for i in issues if i.code != 'missing_inferred'])
        defaults: dict[str, Any] = {}
        context = AGG_DEFAULTS | params
        if self.meta is not None:
            defaults = declared_defaults(self.meta, params)
            # A declared parameter passed as None is not passed: undefined
            # in the template unless it has a default.
            given = {
                k: v for k, v in params.items()
                if k not in self.meta.parameters or is_passed(params, k)
            }
            context = AGG_DEFAULTS | given | defaults
        try:
            rendered = self.env.from_string(self.text).render(**context)
        except Exception as e:
            raise _template_error(e, self, params, defaults) from e
        if any(name in params for name in TRIGGERS):
            try:
                rendered = wrap_sql(rendered, env=self.env, **context)
            except Exception as e:
                # Wrong keyword arguments are by far the most likely cause, so
                # everything is reported as KeywordError; the cause is chained.
                raise _keyword_error(e, self) from e
        return SQL(rendered, query=self, params=dict(params), defaults=defaults)


@dataclass(frozen=True, eq=False)
class SQL:
    """
    A rendered query, as sent to the database. Created by `Query.render`.
    Displays as SQL (highlighted in notebooks); `str(sql)` or `sql.text` gives
    the string.

    Fields:
    - text: The rendered SQL.
    - query: The query it was rendered from.
    - params: The parameters as passed.
    - defaults: Declared defaults (meta block) injected for parameters not
      passed. AGG_DEFAULTS are in neither.
    """
    text: str
    query: Query
    params: dict[str, Any]
    defaults: dict[str, Any] = field(default_factory=dict)

    def __str__(self) -> str:
        return self.text

    def __repr__(self) -> str:
        return self.text

    def _repr_html_(self) -> str:
        return errors.sql_html(self.text)


# Statements that return rows: a one-line string starting with one of these
# is taken as SQL. Extend when needed.
_SQL_START = frozenset({'select', 'with'})
_FIRST_WORD = re.compile(r'\s*\(*\s*(\w+)')


def _find(name: str | Path, env: Environment) -> Query | None:
    """The query file `name` resolves to through the loader; None if not found."""
    path = Path(name)
    if path.suffix != '.sql':
        path = path.with_suffix(path.suffix + '.sql')
    try:
        text, filename, _ = env.loader.get_source(env, path.as_posix())
    except TemplateNotFound:
        return None
    filename = str(Path(filename).resolve()) if filename else None
    return Query(text, name=str(name), path=filename, env=env)


def as_query(source: 'Query|Path|str', env: Environment|None = None) -> Query:
    """
    `source` as a Query. A Query is returned unchanged (with its own env). A
    string or Path is, in this order:
    1. a string with a newline: SQL;
    2. a query file the loader finds, or an existing absolute path: that file;
    3. a string whose first word is in _SQL_START: SQL;
    4. otherwise QueryNotFound.
    Anything else, including an SQL, raises TypeError: an SQL is already
    rendered, so its callers (get_sql, QueryExecution) handle it themselves.
    """
    if isinstance(source, Query):
        return source
    env = ENV if env is None else env
    if isinstance(source, str) and '\n' in source:
        return Query.from_text(source, env)
    if not isinstance(source, (str, Path)):
        raise TypeError(f"expected Query, Path or str, got {type(source).__name__}")
    query = _find(source, env)
    if query is not None:
        return query
    if Path(source).is_absolute() and Path(source).is_file():
        return Query.from_path(source, env)
    if isinstance(source, str):
        match = _FIRST_WORD.match(source)
        if match and match[1].lower() in _SQL_START:
            return Query.from_text(source, env)
    raise _query_not_found(str(source), env)


# region get sql
@utils.add_to_docstring(DOCSTRING)
def get_sql(
    source: 'SQL|Query|Path|str',
    *,
    env: Environment|None = None,
    save_to_path: Path|str|None = None,
    print_sql: bool = False,
    print_vars: bool = False,
    **kwargs
) -> SQL:
    """
    Render a query (a query name or file path, an SQL string, or a Query) and
    return it as SQL.

    Parameters:
    - source (SQL|Query|Path|str): Query name or file path, SQL string, or a
        Query. An SQL (already rendered) is returned unchanged.
    - env (Environment|None):
        Jinja2 environment. If not provided, the default environment is used.
        A Query keeps its own environment.
    - save_to_path (Path|str|None): Path to save rendered query.
    - print_sql (bool): If True, prints rendered query.
    - print_vars (bool): If True, prints template variables.
    - **kwargs: Additional keyword arguments to be passed to template.

    Returns:
    SQL: The rendered query; `.text` gives the string.

    Raises:
    - QueryNotFound: `source` is neither a query file nor SQL.
    - TemplateError: Rendering the query (or a file it includes) failed.
    - KeywordError: Library keywords (where, values, ...) are invalid.
    - TypeError: `source` is an SQL and keyword arguments were passed.
    """
    if isinstance(source, SQL):
        if kwargs:
            raise TypeError(
                f"query is already rendered; parameters {sorted(kwargs)} would be ignored"
            )
        return source
    query = as_query(source, env)

    if print_vars:
        print(query.params())

    sql = query.render(**kwargs)

    if print_sql:
        print(sql.text)
    if save_to_path:
        Path(save_to_path).write_text(sql.text)

    return sql


def get_params(
    source: 'Query|Path|str',
    *,
    env: Environment|None = None,
) -> set[str]:
    """
    Get parameters in `source`.

    Parameters:
    - source (Query|Path|str): Query name or file path, SQL string, or a Query.
    - env (Environment|None):
        Jinja2 environment. If not provided, the default environment is used.

    Returns:
    set: Set of variables in query statement.
    """
    return as_query(source, env).params()


def get_raw_sql(
    source: Path|str,
    *,
    env: Environment|None = None,
    save_to_path: Path|str|None = None,
    print_sql: bool = False,
    **kwargs
) -> str:
    raw_sql = try_path(source, env=env)
    if print_sql:
        print(raw_sql)
    if save_to_path:
        Path(save_to_path).write_text(raw_sql)
    return raw_sql


def try_path(
    source: 'Query|Path|str',
    *,
    env: Environment|None = None,
) -> SqlString:
    """
    Source text of `source`: the query file's contents, or the SQL string.

    Kept for backwards compatibility; see `Query`.

    Parameters:
    - source (Query|Path|str): Query name or file path, SQL string, or a Query.
    - env (Environment|None):
        Jinja2 environment. If not provided, the default environment is used.

    Returns:
    SqlString: A string representing a sql query.
    """
    return as_query(source, env).text


# region errors
def _searchpaths(env: Environment) -> list[Path]:
    """Search paths of the loader, resolved; empty for loaders without them."""
    paths = getattr(env.loader, 'searchpath', None) or []
    return [Path(p).resolve() for p in paths]


def _query_not_found(name: str, env: Environment) -> QueryNotFound:
    searched = _searchpaths(env)
    # The current directory is searched, but not scanned for suggestions: in
    # a notebook it can be any (large) folder.
    cwd = Path.cwd().resolve()
    known = set()
    for base in searched:
        if base == cwd or not base.is_dir():
            continue
        for file in base.rglob('*.sql'):
            known.add(file.relative_to(base).with_suffix('').as_posix())
    wanted = name.replace('\\', '/').removesuffix('.sql')
    return QueryNotFound(
        query_name=name,
        searched=[str(p) for p in searched],
        suggestions=difflib.get_close_matches(wanted, sorted(known), n=3),
    )


def _message(e: Exception) -> str:
    """Message of `e`: Jinja's own message, otherwise 'TypeName: message'."""
    if isinstance(e, TemplateRaise):
        return str(e)
    if isinstance(e, TemplateNotFound):
        return f"included template not found: {e.name}"
    if isinstance(e, JinjaTemplateError):
        return e.message or str(e)
    return f"{type(e).__name__}: {e}"


def _last_template_frame(tb: TracebackType | None) -> tuple[str | None, int | None]:
    """
    (filename, lineno) of the innermost template frame in `tb`; (None, None)
    if there is none.

    Jinja rewrites tracebacks so templates appear as frames with the
    template's file and line; templates rendered with `from_string` appear as
    '<template>'. The rewritten frames are recognised by the
    `__jinja_exception__` global Jinja gives them (jinja2.debug). Not by
    filename: with '.' as a search path, any Python file under the current
    directory would look like a template.
    """
    found: tuple[str | None, int | None] = (None, None)
    while tb is not None:
        if '__jinja_exception__' in tb.tb_frame.f_globals:
            found = (tb.tb_frame.f_code.co_filename, tb.tb_lineno)
        tb = tb.tb_next
    return found


def _relative_name(filename: str, searched: list[Path]) -> str | None:
    """`filename` relative to the first search path it lies under, or None."""
    path = Path(filename).resolve()
    for base in searched:
        if path.is_relative_to(base):
            return path.relative_to(base).as_posix()
    return None


def _template_error(
    e: Exception,
    query: Query,
    params: dict[str, Any],
    defaults: dict[str, Any] | None = None,
) -> TemplateError:
    """
    TemplateError for an exception raised while rendering `query` with
    `params` (and injected `defaults`). The template and line come from the
    exception (syntax errors) or from the traceback (other errors).
    '<template>' or no filename means the query itself.
    """
    if isinstance(e, NotPassed):
        names = [*params, *(f"{name} (default)" for name in defaults or {})]
        passed = ', '.join(names) or '(none)'
        message = f"variable `{e.name}` is not passed and has no default\npassed: {passed}"
    else:
        message = _message(e)
    if isinstance(e, TemplateRaise):
        return TemplateError(query.name, template=query.name, message=message, path=query.path)

    if isinstance(e, TemplateSyntaxError):
        filename, lineno = e.filename, e.lineno
    else:
        filename, lineno = _last_template_frame(e.__traceback__)

    if filename in (None, '<template>'):
        return TemplateError(
            query.name, template=query.name, message=message,
            source=query.text, lineno=lineno, path=query.path,
        )

    env = query.env
    name = _relative_name(filename, _searchpaths(env)) or filename
    try:
        source, *_ = env.loader.get_source(env, name)
    except Exception:           # context lines are optional; never hide the error
        source = None
    return TemplateError(
        query.name, template=name, message=message,
        source=source, lineno=lineno, path=str(Path(filename).resolve()),
    )


def _warn(query_name: str, issues: list[Issue]) -> None:
    """Emit the warning-level `issues` as ParamWarning."""
    for issue in issues:
        if issue.level == 'warning':
            warnings.warn(ParamWarning(f"{query_name}: {issue.message}"), stacklevel=3)


def _check_keyword_clash(query: Query, params: dict[str, Any]) -> None:
    """
    A passed wrap keyword that is also a variable of the query would reach
    both the template and the wrapper. Only names passed in `params` count:
    a template may use such a name as an optional variable that is never
    passed. Shared settings (the labels) are meant for both. Variables of
    included templates count; a syntax error is left to render.
    """
    passed = set(params) & set(TRIGGERS)
    if not passed:
        return
    clash = sorted(passed & (query._variables() or set()))
    if clash:
        names = ', '.join(f'`{name}`' for name in clash)
        raise KeywordError(
            query.name, keywords=tuple(clash),
            message=f'{names}: both a variable of the query and a library keyword. '
                    'Rename the variable in the query.')


def _keyword_error(e: Exception, query: Query) -> KeywordError:
    """KeywordError for an exception raised in `wrap_sql` (or aggspec)."""
    if isinstance(e, InvalidKeyword):
        return KeywordError(query.name, keywords=e.keywords, message=e.message)
    if isinstance(e, aggspec.ValidationError):
        return KeywordError(query.name, keywords=('values',), message=str(e))
    return KeywordError(query.name, keywords=(), message=_message(e))


# region find sql
def find_query(*keywords, how='like', **kwargs):
    """
    Search for queries across all configured query paths based on filename/path.

    Parameters:
    - *keywords (str): Substrings for matching query paths.
    - how (str): One of 'like', 'regex', 'exact' for matching strategy.

    Returns:
    - dict: Dictionary with base paths as keys and lists of matching relative paths as values.
    """
    def matches_keyword(path_str, keyword, search_type):
        if search_type == 'like':
            return keyword.lower() in path_str.lower()
        elif search_type == 'regex':
            import re
            return bool(re.search(keyword, path_str, re.IGNORECASE))
        elif search_type == 'exact':
            return keyword.lower() == path_str.lower()

    matches = {}
    query_paths = get_paths_from_config('queries', flatten=True)

    for base_path in query_paths:
        base_matches = []
        for sql_file in base_path.rglob('*.sql'):
            relative_path = sql_file.relative_to(base_path).with_suffix('')
            relative_str = str(relative_path).replace('\\', '/')

            if all(matches_keyword(relative_str, kw, how) for kw in keywords):
                base_matches.append(relative_str)

        if base_matches:
            matches[str(base_path)] = sorted(base_matches)

    return matches

# region dynamic sql
@aggspec.build_value_specs
def wrap_sql(
    sql: str,
    *,
    env: Environment|None = None,
    **kwargs
) -> str:
    """
    Wraps SQL query in stages that allow for ad hoc modifications of the query (such as: randomize order, fetch only first n rows, aggregate, etc.). The stages are composed by `query.wrap.compose`; their layout is in `definitions/utils/stage/`.

    Parameters:
    - sql (str): The input SQL query.
    - env (Environment|None): The Jinja2 environment. Use default if None.
    - **kwargs: The keywords of `WrapKeywords`; other names are ignored.

    Returns:
    str: The wrapped SQL query.
    """
    tokens = sqlparse.parse(sql)[0].tokens
    has_cte = any(token.ttype is CTE for token in tokens)
    body, main_statement = split_sql_from_tokens(tokens)
    if has_cte:
        body, main_statement = _move_trailing_comments(body, main_statement)

    return compose.compose(
        ENV if env is None else env,
        WrapKeywords.from_kwargs(kwargs),
        body=body,
        has_cte=has_cte,
        main_statement=main_statement,
    )


# Comments (and whitespace) at the end of a text.
_TRAILING_COMMENTS = re.compile(r'(?:\s*(?:--[^\n]*|/\*.*?\*/))+\s*$', re.S)


def _move_trailing_comments(body: str, main_statement: str) -> tuple[str, str]:
    """
    Comments between the query's own CTEs and its main statement move to the
    front of the main statement. Otherwise the comma that joins the stages
    to those CTEs would follow the comment, and end up inside a `--` comment.
    """
    m = _TRAILING_COMMENTS.search(body)
    if not m:
        return body, main_statement
    return body[:m.start()], body[m.start():].lstrip() + main_statement


def split_sql_from_tokens(
    tokens: list[Token|TokenList]
) -> tuple[str, str]:
    """
    Extracts the body (including comments, CTEs, etc.) and the main statement from a SQL query.

    Parameters:
    - tokens (list[Token|TokenList]): List of tokens representing the SQL query.

    Returns:
    tuple[str, str]: A tuple containing two strings:
        - The body.
        - The main statement.
    """
    body = ''
    main_statement = ''
    is_main = False

    for token in tokens:
        is_main = is_main or token.ttype is DML
        if is_main:
            main_statement += str(token)
        else:
            body += str(token)

    return body, main_statement
