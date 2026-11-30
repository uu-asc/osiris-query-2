"""
The type vocabulary of the meta block: Python-style type strings.

- scalars: int, float, str, bool, date
- containers: list[T], dict[str, T]
- unions: T1|T2

`matches(value, type_str)` checks a value against a type string. Type
strings outside the vocabulary (unknown names, malformed strings) are
accepted but not validated: `matches` returns None for them.

Rules:
- int rejects bool (a subclass of int in Python).
- float accepts int, and rejects bool.
- date accepts a datetime.date (not a datetime) or an ISO 'YYYY-MM-DD'
  string.
- list[T] accepts a list or a tuple; str is not a list.
- dict[str, T] requires str keys and checks the values against T.
"""

import re
from dataclasses import dataclass
from datetime import date, datetime
from typing import Any, TypeAlias


@dataclass(frozen=True)
class _Name:
    name: str           # int, float, str, bool, date


@dataclass(frozen=True)
class _List:
    item: '_Type'


@dataclass(frozen=True)
class _Dict:
    value: '_Type'


@dataclass(frozen=True)
class _Union:
    options: tuple['_Type', ...]


_Type: TypeAlias = _Name | _List | _Dict | _Union

_SCALARS = frozenset({'int', 'float', 'str', 'bool', 'date'})
_ISO_DATE = re.compile(r'\d{4}-\d{2}-\d{2}')


class _Unknown(Exception):
    """The type string is outside the vocabulary."""


def parse_type(type_str: str) -> _Type | None:
    """Parsed `type_str`, or None if it is outside the vocabulary."""
    try:
        parsed, rest = _parse_union(type_str.replace(' ', ''))
    except _Unknown:
        return None
    return parsed if rest == '' else None


def _parse_union(s: str) -> tuple[_Type, str]:
    options = []
    while True:
        term, s = _parse_term(s)
        options.append(term)
        if not s.startswith('|'):
            break
        s = s[1:]
    return (options[0] if len(options) == 1 else _Union(tuple(options))), s


def _parse_term(s: str) -> tuple[_Type, str]:
    match = re.match(r'[A-Za-z_]\w*', s)
    if match is None:
        raise _Unknown
    name, s = match.group(), s[match.end():]
    if name in _SCALARS:
        return _Name(name), s
    if name == 'list' and s.startswith('['):
        item, s = _parse_union(s[1:])
        return _List(item), _close(s)
    if name == 'dict' and s.startswith('[str,'):
        value, s = _parse_union(s[len('[str,'):])
        return _Dict(value), _close(s)
    raise _Unknown


def _close(s: str) -> str:
    if not s.startswith(']'):
        raise _Unknown
    return s[1:]


def matches(value: Any, type_str: str) -> bool | None:
    """
    Whether `value` matches `type_str`; None if `type_str` is outside the
    vocabulary.
    """
    parsed = parse_type(type_str)
    return None if parsed is None else _matches(value, parsed)


def is_list_type(type_str: str | None) -> bool:
    """Whether `type_str` is a list[T] (for `choices`, which then apply per element)."""
    return type_str is not None and isinstance(parse_type(type_str), _List)


def _matches(value: Any, t: _Type) -> bool:
    match t:
        case _Union(options):
            return any(_matches(value, option) for option in options)
        case _List(item):
            return isinstance(value, (list, tuple)) and all(_matches(v, item) for v in value)
        case _Dict(item):
            return isinstance(value, dict) and all(
                isinstance(k, str) and _matches(v, item) for k, v in value.items()
            )
        case _Name('bool'):
            return isinstance(value, bool)
        case _Name('int'):
            return isinstance(value, int) and not isinstance(value, bool)
        case _Name('float'):
            return isinstance(value, (int, float)) and not isinstance(value, bool)
        case _Name('str'):
            return isinstance(value, str)
        case _Name('date'):
            return _is_date(value)
    raise AssertionError(t)


def _is_date(value: Any) -> bool:
    if isinstance(value, datetime):
        return False
    if isinstance(value, date):
        return True
    if isinstance(value, str) and _ISO_DATE.fullmatch(value):
        try:
            date.fromisoformat(value)
        except ValueError:
            return False
        return True
    return False
