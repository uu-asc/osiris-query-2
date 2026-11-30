"""
Grouping sets from a short spec (experimental).

`totals_spec` returns plain grouping sets, to pass as `grouping_sets`. Calls
using it keep working if the model below changes, because the query only sees
the sets. If the model holds up in practice it may become keywords of its own
(`totals=[...]`, `subtotal_by=`).

    cols = ['nateis', 'tarief_type', 'status_nominaal']
    osi.execute_query(..., columns=cols, aggfunc='count',
        grouping_sets=osi.totals_spec(cols, totals=['status_nominaal'], subtotal_by=['nateis']))

Model:
- The order of `columns` is the row hierarchy, highest level first.
- `totals` lists columns totalled independently of the rest: their total
  appears at every level of the hierarchy, including the grand total row.
  Rule of thumb: the column you unstack goes in `totals`.
- `subtotal_by` lists levels of the hierarchy that get subtotal rows: keep
  that column and the ones above it, total everything below. Each item adds
  one level; items don't combine with each other; their order doesn't matter.
- The hierarchy always gets detail rows and a grand total.

`totals` also takes the shorthands of the `totals` keyword (True, 'cube',
'grand'), so `explain_totals` can show those too.

Functions:
- totals_spec(columns, totals, subtotal_by): the grouping sets of a spec.
- explain_totals(columns, totals, subtotal_by): print those sets in words.
- explain_sets(columns, sets): print hand-written grouping sets in words.
"""
from collections.abc import Mapping
from itertools import combinations, product
from typing import Any, Literal

Totals = bool | Literal['cube', 'grand'] | list[str] | None


# region model
def totals_spec(
    columns: str | list[str],
    totals: Totals = None,
    subtotal_by: str | list[str] | None = None,
) -> list[tuple[str, ...]]:
    """
    Grouping sets for a spec, each in `columns` order, largest first.

    Raises:
    - ValueError: The spec is invalid (see the message).
    """
    columns = _names(columns)
    _check_unique(columns)
    if totals is False:
        totals = None
    if totals is None and subtotal_by is None:
        return [tuple(columns)]
    if totals is True or isinstance(totals, str):
        if subtotal_by is not None:
            raise ValueError(f"subtotal_by can't be combined with totals={totals!r}")
        if totals is True:
            sets = [columns[:i] for i in range(len(columns), -1, -1)]
        elif totals == 'cube':
            sets = [list(c) for r in range(len(columns), -1, -1) for c in combinations(columns, r)]
        elif totals == 'grand':
            sets = [columns, []]
        else:
            raise ValueError(
                f"totals: unknown shorthand {totals!r}; use True, 'cube', 'grand' "
                "or a list of columns")
        return _ordered(sets, columns)

    margins = [] if totals is None else _names(totals)
    subtotal_by = [] if subtotal_by is None else _names(subtotal_by)
    for col in margins:
        if col not in columns:
            raise ValueError(f"totals: {col!r} is not in columns")
    hierarchy = [c for c in columns if c not in margins]
    for col in subtotal_by:
        if col in margins:
            raise ValueError(f"subtotal_by: {col!r} is in totals, so not part of the hierarchy")
        if col not in hierarchy:
            raise ValueError(f"subtotal_by: {col!r} is not in columns")
        if col == hierarchy[-1]:
            raise ValueError(
                f"subtotal_by: {col!r} is the lowest level of the hierarchy "
                f"{hierarchy}; a subtotal there repeats the detail rows")

    levels = [hierarchy]
    levels += [hierarchy[:hierarchy.index(c) + 1] for c in subtotal_by]
    levels.append([])
    choices = [levels] + [[[m], []] for m in margins]
    sets = [sum(combo, []) for combo in product(*choices)]
    return _ordered(sets, columns)


def _names(value: Any) -> list[str]:
    """
    A string is one name (like `columns='a'`); a mapping (`columns` as
    expression -> name) gives its names; otherwise a list of names.
    """
    if isinstance(value, str):
        return [value]
    if isinstance(value, Mapping):
        return [str(expr) if name is None else str(name) for expr, name in value.items()]
    return list(value)


def _check_unique(columns: list[str]) -> None:
    if len(set(columns)) != len(columns):
        raise ValueError(f"columns contains duplicates: {columns}")


def _ordered(sets: list[list[str]], columns: list[str]) -> list[tuple[str, ...]]:
    """Deduplicate; columns in `columns` order; largest set first, then by position."""
    unique = {frozenset(s) for s in sets}
    pos = {c: i for i, c in enumerate(columns)}
    as_tuples = [tuple(sorted(s, key=pos.__getitem__)) for s in unique]
    return sorted(as_tuples, key=lambda t: (-len(t), [pos[c] for c in t]))


# region explain
def _describe(columns: list[str], gset: tuple[str, ...]) -> str:
    totalled = [c for c in columns if c not in gset]
    if not totalled:
        return 'detail'
    if len(totalled) == len(columns):
        return 'grand total'
    return 'total over ' + ', '.join(totalled)


def _table(columns: list[str], sets: list[tuple[str, ...]]) -> str:
    """One line per set: the kept columns by name, totalled ones as `·`."""
    widths = [max(len(c), 1) for c in columns]
    lines = [
        '  '.join(c.ljust(w) for c, w in zip(columns, widths)).rstrip(),
        '  '.join('-' * w for w in widths),
    ]
    for gset in sets:
        cells = [(c if c in gset else '·').ljust(w) for c, w in zip(columns, widths)]
        lines.append('  '.join(cells) + '   ' + _describe(columns, gset))
    return '\n'.join(lines)


def explain_totals(
    columns: str | list[str],
    totals: Totals = None,
    subtotal_by: str | list[str] | None = None,
) -> None:
    """Print the grouping sets of a spec in words."""
    print(_table(_names(columns), totals_spec(columns, totals, subtotal_by)))


def _normalise_sets(columns: list[str], sets: Any) -> list[tuple[str, ...]]:
    """Hand-written grouping sets: a string is one column, () the grand total."""
    if isinstance(sets, str):
        sets = [sets]
    result = []
    for s in sets:
        cols = _names(s)
        for c in cols:
            if c not in columns:
                raise ValueError(f"grouping set {s!r}: {c!r} is not in columns")
        result.append(cols)
    return _ordered(result, columns)


def explain_sets(columns: str | list[str], sets: Any) -> None:
    """Print hand-written grouping sets (as passed to `grouping_sets`) in words."""
    columns = _names(columns)
    print(_table(columns, _normalise_sets(columns, sets)))
