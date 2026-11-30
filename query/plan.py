"""
Normalisation of the wrap keywords (`query.keywords.WrapKeywords`): coercion,
validation and derived structures (not-null conditions, grouping sets). The
result is a `Plan`: finished data without SQL fragments of a dialect; those
come from `query.dialect` when the stages are rendered.

Known bugs are reproduced on purpose until their fix (numbers as in the design
spec "agg revisit"): 5, 11.
"""
from collections.abc import Mapping
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any

from query.errors import InvalidKeyword

if TYPE_CHECKING:
    from query.keywords import WrapKeywords


@dataclass(frozen=True)
class Measure:
    func: str | None
    expr: str | None        # column or case expression; None: '*'
    name: str | None
    distinct: bool = False


@dataclass(frozen=True)
class Agg:
    columns: tuple[str, ...]
    measures: tuple[Measure, ...]
    grouping_sets: tuple[tuple[str, ...], ...] | None   # None: plain group by or cube
    cube: bool
    order_by: tuple[str, ...]       # the default order of the result: columns of agg$
    having: tuple[str, ...]
    not_null: tuple[str, ...]       # conditions on `columns`; empty with keep_na
    labelled: bool                  # label NA and totals in the final select
    label_na: str
    label_totals: str


@dataclass(frozen=True)
class Plan:
    source: str                     # what the filter stage selects from
    where: tuple[str, ...]          # includes the agg's not-null conditions
    random: bool
    n: int | None
    select: tuple[str, ...]         # without agg only (bug 5)
    order_by: tuple[str, ...]       # without agg only (bug 5)
    agg: Agg | None


def build_plan(kw: 'WrapKeywords') -> Plan:
    source = 'cte$' if kw.cte is None else kw.cte
    if kw.aggfunc or kw.values:
        agg = _agg(kw)
        where = _where(kw.where, extra=agg.not_null)
        select = order_by = ()                  # ignored when aggregating (bug 5)
    else:
        agg = None
        where = _where(kw.where)
        select = _select(kw.select)
        order_by = _order_by(kw.order_by)
    return Plan(
        source=source,
        where=tuple(where),
        random=bool(kw.random),
        n=kw.n,
        select=select,
        order_by=order_by,
        agg=agg,
    )


# region cte keywords
def _where(where: Any, extra: tuple[str, ...] = ()) -> list[str]:
    """Conditions of `where` (str or list of str) followed by `extra`; a new list."""
    if not where:
        conditions: list[str] = []
    elif isinstance(where, str):
        conditions = [where]
    elif isinstance(where, (list, tuple)):
        conditions = list(where)
    else:
        raise InvalidKeyword(('where',), 'Cannot process the `where` clause. Supported types: str, list')
    return conditions + list(extra)


def _select(select: Any) -> tuple[str, ...]:
    """Items of `select` (str, list of str or mapping column -> alias)."""
    if not select:
        return ()
    if isinstance(select, str):
        return (select,)
    if isinstance(select, Mapping):
        return tuple(f'{column} {alias}' if alias else str(column) for column, alias in select.items())
    if isinstance(select, (list, tuple)):
        return tuple(str(item) for item in select)
    raise InvalidKeyword(('select',), 'Cannot process the `select` clause. Supported types: str, list, dict')


def _order_by(order_by: Any) -> tuple[str, ...]:
    """Items of `order_by` (str or list of str)."""
    if not order_by:
        return ()
    if isinstance(order_by, str):
        return (order_by,)
    if isinstance(order_by, (list, tuple)):
        return tuple(str(item) for item in order_by)
    raise InvalidKeyword(('order_by',), 'Cannot process the `order_by` clause. Supported types: str, list')


# region agg keywords
def _agg(kw: 'WrapKeywords') -> Agg:
    _check_aggfunc(kw.aggfunc, kw.values)
    if kw.cube_totals and kw.grouping_sets:
        raise InvalidKeyword(('cube_totals', 'grouping_sets'), 'Cannot use both cube_totals and grouping_sets parameters')

    columns = _items(kw.columns)
    totals = bool(kw.totals)
    cube = totals and bool(kw.cube_totals)
    return Agg(
        columns=columns,
        measures=_measures(
            kw.aggfunc, kw.values, kw.distinct,
            kw.label_val,
        ),
        grouping_sets=None if cube else _grouping_sets(columns, totals, kw.grouping_sets),
        cube=cube,
        order_by=_agg_order_by(columns, totals),
        having=_items(kw.having),
        not_null=() if kw.keep_na else tuple(f'{col} is not null' for col in columns),
        labelled=bool(totals or kw.keep_na),
        label_na=kw.label_na,
        label_totals=kw.label_totals,
    )


def _items(value: Any) -> tuple[str, ...]:
    if not value:
        return ()
    if isinstance(value, str):
        return (value,)
    return tuple(value)


def _check_aggfunc(aggfunc: str | None, values: Any) -> None:
    """
    Without `aggfunc`, `values` must carry it: a mapping its own `aggfunc`,
    a list in every item (builders arrive as mappings). Only called when
    `aggfunc` or `values` is set.
    """
    if aggfunc is not None:
        return
    if isinstance(values, str):
        message = 'If `values` is string, then `aggfunc` is required.'
    elif isinstance(values, Mapping):
        message = None if 'aggfunc' in values else (
            'If `values` is mapping, then mapping should contain `aggfunc` key '
            'or `aggfunc` should be set.')
    elif any(isinstance(item, str) for item in values):
        message = 'If any item in `values` is string, then `aggfunc` is required.'
    elif any(isinstance(item, Mapping) and 'aggfunc' not in item for item in values):
        message = (
            'If any item in `values` is a mapping, then mapping should contain '
            '`aggfunc` key or `aggfunc` should be set.')
    else:
        message = None
    if message:
        raise InvalidKeyword(('aggfunc', 'values'), message)


def _measures(
    aggfunc: str | None,
    values: Any,
    distinct: bool,
    label_val: str,
) -> tuple[Measure, ...]:
    """
    Every accepted form of `values` as measures. `distinct` (call level) only
    applies to strings; mappings have their own. Without `values` the only
    measure is `count(*)`, named `label_val`.
    """
    if not values:
        if aggfunc.lower() != 'count':
            raise InvalidKeyword(
                ('aggfunc', 'values'),
                f"Without `values`, `aggfunc` can only be 'count' (got {aggfunc!r}).")
        return (Measure(aggfunc, None, label_val),)
    if isinstance(values, str):
        return (Measure(aggfunc, values, values, distinct),)
    if isinstance(values, Mapping):
        return (_measure_from_mapping(aggfunc, values),)
    return tuple(
        _measure_from_mapping(aggfunc, item) if isinstance(item, Mapping)
        else Measure(aggfunc, item, item, distinct)
        for item in values
    )


def _measure_from_mapping(aggfunc: str | None, item: Mapping[str, Any]) -> Measure:
    if 'case' in item and not item.get('name'):
        raise InvalidKeyword(('values',), 'A mapping with `case` needs `name`.')
    expr = f"case {item['case']} end" if 'case' in item else item.get('column', '')
    name = item['name'] if 'name' in item else item.get('column')
    return Measure(item.get('aggfunc', aggfunc), expr, name, bool(item.get('distinct')))


def _grouping_sets(
    columns: tuple[str, ...],
    totals: bool,
    grouping_sets: Any,
) -> tuple[tuple[str, ...], ...] | None:
    """
    Grouping sets for totals; None for a plain group by. A string is one set
    of one column. Known flaw, kept until its fix: `grouping_sets` is ignored
    without `totals` (11).
    """
    if not totals:
        return None
    if isinstance(grouping_sets, str):
        grouping_sets = [grouping_sets]
    if grouping_sets:
        return tuple(
            (gs,) if isinstance(gs, str) else tuple(map(str, gs))
            for gs in grouping_sets
        )
    # hierarchical: all columns, then one fewer, ..., grand total
    return tuple(columns[:i] for i in range(len(columns), -1, -1))


def _agg_order_by(columns: tuple[str, ...], totals: bool) -> tuple[str, ...]:
    """
    Default order of the result, as columns of agg$: the typed group columns
    (not the labelled ones of the final select), with totals each preceded by
    its grouping flag (`col$group`, total rows last).
    """
    if not totals:
        return columns
    return tuple(item for col in columns for item in (f'{col}$group', col))
