"""
Checks of passed parameters against the declared ones (the meta block).

- missing_required (error): a declared parameter that is required is not
  passed. Required: no declared default, and `optional = false` or, without
  a declared `optional`, inferred required (`analysis.is_optional`).
- type_mismatch (error): a passed value doesn't match its declared type.
- invalid_choice (error): a passed value (for list[T]: an element) is not one
  of the declared choices.
- connection_mismatch (warning): the query is executed through another
  connection than the one it declares.
- missing_inferred (warning): an undeclared parameter the template outputs
  unguarded is not passed. For forms (osiris-explorer); `Query.render` doesn't
  emit it, render raises instead.
- unused_declared (warning): declared, but not used in the template.
- undeclared (info): used in the template, not declared (only with a meta
  block).
- reserved_name (warning): a template variable with a name that can't get a
  value (`reserved`: name -> message).

`None` passed for a declared parameter counts as not passed: it is not
checked, and a declared default is injected for it.
"""

from collections.abc import Mapping
from typing import Any

from query.params.analysis import InferredParam, is_optional
from query.params.meta import Issue, QueryMeta, in_choices
from query.params.types import matches


def is_passed(params: Mapping[str, Any], name: str) -> bool:
    """Whether `name` is passed in `params`; None counts as not passed."""
    return params.get(name) is not None


def check_declared(
    meta: QueryMeta,
    params: Mapping[str, Any],
    inferred: Mapping[str, InferredParam] | None = None,
) -> list[Issue]:
    """
    Issues of `params` against the parameters declared in `meta`. Without
    `inferred` (no analysis), only `optional = false` makes a parameter
    without default required.
    """
    inferred = {} if inferred is None else inferred
    issues = []
    for name, p in meta.parameters.items():
        if not is_passed(params, name):
            if not is_optional(p, inferred.get(name)):
                note = ' (None counts as not passed)' if name in params else ''
                issues.append(Issue(
                    'error', 'missing_required', name,
                    f"required parameter `{name}` is not passed{note}",
                ))
            continue
        value = params[name]
        if p.type is not None and matches(value, p.type) is False:
            issues.append(Issue(
                'error', 'type_mismatch', name,
                f"`{name}`: {value!r} doesn't match type `{p.type}`",
            ))
            continue
        if p.choices is not None and not in_choices(value, p.choices, p.type):
            issues.append(Issue(
                'error', 'invalid_choice', name,
                f"`{name}`: {value!r} is not one of {list(p.choices)!r}",
            ))
    return issues


def declared_defaults(meta: QueryMeta, params: Mapping[str, Any]) -> dict[str, Any]:
    """Declared defaults of the parameters not passed in `params`."""
    return {
        name: p.default for name, p in meta.parameters.items()
        if p.default is not None and not is_passed(params, name)
    }


def check_connection(meta: QueryMeta, connection: str) -> list[Issue]:
    """connection_mismatch if `meta` declares a connection other than `connection`."""
    if meta.connection is None or meta.connection == connection:
        return []
    return [Issue(
        'warning', 'connection_mismatch', None,
        f"query is written for connection `{meta.connection}`, executed through `{connection}`",
    )]


def check_inferred(
    meta: QueryMeta | None,
    inferred: Mapping[str, InferredParam],
    params: Mapping[str, Any],
    reserved: Mapping[str, str] | None = None,
) -> list[Issue]:
    """
    Issues from comparing the template's variables with the meta block,
    `params` and the `reserved` names (name -> message).
    """
    declared = meta.parameters if meta is not None else {}
    reserved = {} if reserved is None else reserved
    issues = []
    for name, i in inferred.items():
        if name in reserved:
            issues.append(Issue('warning', 'reserved_name', name, reserved[name]))
        if name in declared:
            continue
        if not i.optional and not is_passed(params, name):
            issues.append(Issue(
                'warning', 'missing_inferred', name,
                f"`{name}` is output by the template but not passed",
            ))
        if meta is not None:
            issues.append(Issue(
                'info', 'undeclared', name,
                f"`{name}` is used in the template but not declared",
            ))
    for name in declared:
        if name not in inferred:
            issues.append(Issue(
                'warning', 'unused_declared', name,
                f"`{name}` is declared but not used in the template",
            ))
    return issues
