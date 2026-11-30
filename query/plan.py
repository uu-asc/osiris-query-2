"""
Normalisation of the wrap keywords (`query.keywords.WrapKeywords`): coercion,
validation and derived structures (not-null conditions, grouping sets). The
result is a `Plan`: finished data without SQL fragments of a dialect; those
come from `query.dialect` when the stages are rendered.

Known bug reproduced on purpose until its fix (number as in the design spec
"agg revisit"): 11.
"""
import re
from collections.abc import Mapping
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any

from query.errors import InvalidKeyword
from query.keywords import AGG_ONLY

if TYPE_CHECKING:
    from query.keywords import WrapKeywords


# Name of the aggregation stage; the final select sorts on its columns.
AGG_STAGE = 'agg$'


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
    having: tuple[str, ...]
    not_null: tuple[str, ...]       # conditions on `columns`; empty with keep_na
    labelled: bool                  # label NA and totals in the final select
    label_na: str
    label_totals: str


@dataclass(frozen=True)
class Plan:
    source: str                     # what the filter stage selects from
    where: tuple[str, ...]          # includes the agg's not-null conditions
    random: bool                    # random order of the result
    n: int | None                   # row limit on the result
    select: tuple[str, ...]         # without agg only
    distinct: bool                  # without agg only: select distinct
    order_by: tuple[str, ...]       # order of the result; with agg incl. the default order
    agg: Agg | None


def build_plan(kw: 'WrapKeywords') -> Plan:
    """
    Raises:
    - InvalidKeyword: A keyword is invalid, or keywords that exclude each
      other are combined.
    """
    source = 'cte$' if kw.cte is None else kw.cte
    if kw.random and kw.order_by:
        raise InvalidKeyword(('random', 'order_by'), '`random` and `order_by` cannot be combined.')
    aggregating = bool(kw.aggfunc or kw.values)
    if not aggregating:
        _check_not_aggregating(kw)
    elif kw.distinct and not kw.values:
        raise InvalidKeyword(
            ('distinct', 'values'),
            '`distinct` when aggregating needs `values`: count(distinct *) is not valid.')
    if aggregating:
        if kw.select:
            raise InvalidKeyword(
                ('select',),
                '`select` cannot be used when aggregating: the result has the group '
                'columns and the measures.')
        agg = _agg(kw)
        where = _where(kw.where, extra=agg.not_null)
        select = ()
        order_by = () if kw.random else _agg_order_by(
            _order_by(kw.order_by), agg.columns, bool(kw.totals))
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
        distinct=not aggregating and bool(kw.distinct),
        order_by=order_by,
        agg=agg,
    )


def _check_not_aggregating(kw: 'WrapKeywords') -> None:
    passed = tuple(name for name in AGG_ONLY if getattr(kw, name))
    if passed:
        names = ', '.join(f'`{name}`' for name in passed)
        raise InvalidKeyword(
            (*passed, 'aggfunc', 'values'),
            f'{names} only work when aggregating: set `aggfunc` or `values`.')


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


# An order item that is a bare name, optionally with a direction.
_BARE_NAME = re.compile(r'(\w+)(\s+(?:asc|desc))?', re.I)


def _agg_order_by(
    order_by: tuple[str, ...],
    columns: tuple[str, ...],
    totals: bool,
) -> tuple[str, ...]:
    """
    Order of the aggregated result: the items of `order_by`, then the default
    order. Both sort on the columns of the agg stage, not on the labelled text
    columns of the final select (to which an unqualified name would refer):
    a bare group column (optionally asc/desc) becomes its grouping flag plus
    the typed column, so total rows come last. Other items (measures,
    expressions) are kept as given.
    """
    lookup = {col.lower(): col for col in columns}
    items: list[str] = []
    for item in order_by:
        m = _BARE_NAME.fullmatch(item.strip())
        if m and m[1].lower() in lookup:
            col = lookup[m[1].lower()]
            items += [f'{AGG_STAGE}.{col}$group', f'{AGG_STAGE}.{col}{m[2] or ""}']
        else:
            items.append(item)
    return (*items, *_default_order(columns, totals))


def _default_order(columns: tuple[str, ...], totals: bool) -> tuple[str, ...]:
    """
    The group columns of the agg stage, typed; with totals each preceded by
    its grouping flag (`col$group`, total rows last).
    """
    if not totals:
        return tuple(f'{AGG_STAGE}.{col}' for col in columns)
    return tuple(
        f'{AGG_STAGE}.{item}' for col in columns for item in (f'{col}$group', col))
