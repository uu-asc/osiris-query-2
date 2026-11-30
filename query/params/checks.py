"""
Checks of passed parameters against the declared ones (the meta block).

- missing_required (error): a declared required parameter is not passed.
- type_mismatch (error): a passed value doesn't match its declared type.
- invalid_choice (error): a passed value (for list[T]: an element) is not one
  of the declared choices.
- connection_mismatch (warning): the query is executed through another
  connection than the one it declares.

`None` passed for a declared parameter counts as not passed: it is not
checked, and a declared default is injected for it.
"""

from collections.abc import Mapping
from typing import Any

from query.params.meta import Issue, QueryMeta, in_choices
from query.params.types import matches


def is_passed(params: Mapping[str, Any], name: str) -> bool:
    """Whether `name` is passed in `params`; None counts as not passed."""
    return params.get(name) is not None


def check_declared(meta: QueryMeta, params: Mapping[str, Any]) -> list[Issue]:
    """Issues of `params` against the parameters declared in `meta`."""
    issues = []
    for name, p in meta.parameters.items():
        if not is_passed(params, name):
            if p.default is None and not p.optional:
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
