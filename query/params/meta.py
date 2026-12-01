"""
The meta block of a query file: a Jinja comment marked `meta`, first in the
file, containing TOML. Jinja removes it at render time.

    {# meta
    connection = "osiris"
    description = "Instroom per collegejaar."

    [info]
    category = "instroom"

    [parameters.collegejaar]
    type = "int"
    description = "Collegejaar, e.g. 2024"
    #}
    select ...

`read_meta(text)` returns the block (or None) and the issues found in it.
The issues are returned separately: a block that doesn't parse has no
QueryMeta to attach them to.

Block checks:
- misplaced_meta (error): a `{# meta` comment that is not the first thing in
  the file (it is not read).
- invalid_toml (error): the block doesn't parse as TOML.
- invalid_field (error): a defined field has the wrong type; it is left out.
- invalid_default (error): a declared default doesn't match its own type or
  choices.
- unknown_field (warning): an unknown key at top level or in a parameter.
"""

import re
import tomllib
from dataclasses import dataclass
from typing import Any, Literal

from query.params.types import is_list_type, matches


# The marker: `meta` as the first word of a comment, then whitespace or the
# end of the comment. `{#-` and `-#}` (whitespace control) are allowed.
_MARKER = r'\{#-?\s*meta(?=\s|-?#\})'
_BLOCK = re.compile(r'\A\s*' + _MARKER + r'(.*?)-?#\}', re.DOTALL)
_ANY_MARKER = re.compile(_MARKER)


@dataclass(frozen=True)
class Issue:
    """
    A problem found in a query's parameters or meta block.

    Fields:
    - level: 'error' stops execution; 'warning' and 'info' don't.
    - code: Stable identifier, e.g. 'invalid_default'.
    - param: The parameter concerned; None for the block or the query.
    - message: What is wrong.
    """
    level: Literal['error', 'warning', 'info']
    code: str
    param: str | None
    message: str


@dataclass(frozen=True)
class DeclaredParam:
    """
    A parameter as declared in the meta block. None means not declared
    (TOML has no null, so a declared value is never None).
    """
    name: str
    type: str | None = None
    optional: bool | None = None
    default: Any = None
    choices: tuple[Any, ...] | None = None
    description: str | None = None


@dataclass(frozen=True)
class QueryMeta:
    """
    The meta block of a query.

    Fields:
    - connection: The database the query is written for.
    - description: What the query is for.
    - info: Free-form table; never validated or read by code.
    - parameters: The declared parameters, by name.
    """
    connection: str | None
    description: str | None
    info: dict[str, Any]
    parameters: dict[str, DeclaredParam]


# Defined fields and the Python types TOML gives them.
_TOP_FIELDS: dict[str, type] = {
    'connection': str, 'description': str, 'info': dict, 'parameters': dict,
}
_PARAM_FIELDS: dict[str, type | None] = {
    'type': str, 'optional': bool, 'default': None, 'choices': list, 'description': str,
}
_TOML_TYPES = {str: 'a string', bool: 'true or false', list: 'an array', dict: 'a table'}


def meta_span(text: str) -> tuple[int, int] | None:
    """
    (start, end) of the block's TOML in `text`: between the `meta` marker
    and the closing `#}` (whitespace control excluded). None if the file
    doesn't start with a block.
    """
    match = _BLOCK.match(text)
    return match.span(1) if match else None


def read_meta(text: str) -> tuple[QueryMeta | None, list[Issue]]:
    """
    The meta block at the start of `text` and the issues found in it.
    (None, []) if there is no block. A field with the wrong type is left out;
    the rest of the block is still read.
    """
    match = _BLOCK.match(text)
    later = _ANY_MARKER.search(text, match.end() if match else 0)
    # An unterminated block at the start is a Jinja syntax error, reported at render.
    if later is not None and (match or text[:later.start()].strip()):
        issues = [_misplaced(text, later.start())]
    else:
        issues = []
    if match is None:
        return None, issues

    try:
        data = tomllib.loads(match.group(1))
    except tomllib.TOMLDecodeError as e:
        issues.append(Issue('error', 'invalid_toml', None, f"meta block is not valid TOML: {e}"))
        return None, issues

    fields = _fields(data, _TOP_FIELDS, None, 'meta block', issues)
    parameters = {}
    for name, entry in fields.get('parameters', {}).items():
        if not isinstance(entry, dict):
            issues.append(Issue(
                'error', 'invalid_field', name,
                f"parameter `{name}` must be a table, got {_kind(entry)}",
            ))
            continue
        parameters[name] = _param(name, entry, issues)

    meta = QueryMeta(
        connection=fields.get('connection'),
        description=fields.get('description'),
        info=fields.get('info', {}),
        parameters=parameters,
    )
    return meta, issues


def _fields(
    data: dict[str, Any],
    defined: dict[str, type | None],
    param: str | None,
    where: str,
    issues: list[Issue],
) -> dict[str, Any]:
    """The defined fields of `data` with the right type; issues for the rest."""
    fields = {}
    for key, value in data.items():
        if key not in defined:
            issues.append(Issue('warning', 'unknown_field', param, f"unknown field `{key}` in {where}"))
        elif (expected := defined[key]) is not None and not isinstance(value, expected):
            issues.append(Issue(
                'error', 'invalid_field', param,
                f"`{key}` in {where} must be {_TOML_TYPES[expected]}, got {_kind(value)}",
            ))
        else:
            fields[key] = value
    return fields


def _param(name: str, entry: dict[str, Any], issues: list[Issue]) -> DeclaredParam:
    fields = _fields(entry, _PARAM_FIELDS, name, f"parameter `{name}`", issues)
    choices = tuple(fields['choices']) if 'choices' in fields else None
    param = DeclaredParam(
        name=name,
        type=fields.get('type'),
        optional=fields.get('optional'),
        default=fields.get('default'),
        choices=choices,
        description=fields.get('description'),
    )
    if param.default is not None:
        if param.type is not None and matches(param.default, param.type) is False:
            issues.append(Issue(
                'error', 'invalid_default', name,
                f"default {param.default!r} of `{name}` doesn't match its type `{param.type}`",
            ))
        if choices is not None and not in_choices(param.default, choices, param.type):
            issues.append(Issue(
                'error', 'invalid_default', name,
                f"default {param.default!r} of `{name}` is not one of its choices {list(choices)!r}",
            ))
    return param


def in_choices(value: Any, choices: tuple[Any, ...], type_str: str | None) -> bool:
    """
    Whether `value` is one of `choices`; for a list[T] type, whether every
    element is.
    """
    if is_list_type(type_str) and isinstance(value, (list, tuple)):
        return all(v in choices for v in value)
    return value in choices


def _kind(value: Any) -> str:
    for t, name in _TOML_TYPES.items():
        if isinstance(value, t):
            return name
    return type(value).__name__


def _misplaced(text: str, pos: int) -> Issue:
    line = text.count('\n', 0, pos) + 1
    return Issue(
        'error', 'misplaced_meta', None,
        f"meta block on line {line} is not the first thing in the file; it is not read",
    )
