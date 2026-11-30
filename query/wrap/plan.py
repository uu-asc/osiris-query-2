"""
Normalisation of the wrap keywords (`query.wrap.keywords.WrapKeywords`): coercion,
validation and derived structures (not-null conditions, grouping sets). The
result is a `Plan`: finished data without SQL fragments of a dialect; those
come from `query.wrap.dialect` when the stages are rendered.

Known bug reproduced on purpose until its fix (number as in the design spec
"agg revisit"): 11.
"""
import re
from collections.abc import Mapping
from dataclasses import dataclass, replace
from typing import TYPE_CHECKING, Any, Literal

from query.errors import InvalidKeyword
from query.wrap.keywords import AGG_ONLY

if TYPE_CHECKING:
    from query.wrap.keywords import WrapKeywords


# Name of the aggregation stage; the final select sorts on its columns.
AGG_STAGE = 'agg$'


@dataclass(frozen=True)
class Measure:
    func: str | None
    expr: str | None        # column or case expression; None: '*'
    name: str | None
    distinct: bool = False
    # listagg only (None / empty for other functions)
    sep: str | None = None          # '' for none
    order_by: tuple[str, ...] = ()  # order within the list
    overflow: str | None = None     # 'error' | 'truncate'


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

    @property
    def totals(self) -> bool:
        """Whether the result has total rows (any form of totals)."""
        return self.cube or self.grouping_sets is not None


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
            _order_by(kw.order_by), agg.columns, agg.totals)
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
    columns = _items(kw.columns)
    form = _totals_form(kw.totals, kw.cube_totals, kw.grouping_sets)
    grouping_sets = _grouping_sets(columns, form, kw.grouping_sets)
    return Agg(
        columns=columns,
        measures=_measures(
            kw.aggfunc, kw.values, kw.distinct,
            kw.label_val, kw.listagg_sep, kw.listagg_overflow,
        ),
        grouping_sets=grouping_sets,
        cube=form == 'cube',
        having=_items(kw.having),
        not_null=() if kw.keep_na else tuple(f'{col} is not null' for col in columns),
        labelled=bool(form or kw.keep_na),
        label_na=kw.label_na,
        label_totals=kw.label_totals,
    )


TotalsForm = Literal['hierarchy', 'cube', 'grand', 'sets']


def _totals_form(totals: Any, cube_totals: Any, grouping_sets: Any) -> TotalsForm | None:
    """
    The form of totals named by `totals`, `cube_totals` and `grouping_sets`;
    None without totals. `grouping_sets` and `cube_totals` imply totals;
    naming two different forms raises, so does `totals=False` with either.
    """
    if isinstance(totals, (list, tuple)):
        raise InvalidKeyword(
            ('totals',),
            "`totals` takes True, False, 'cube' or 'grand'. For totals over "
            'some columns, pass `grouping_sets` (e.g. from `totals_spec`).')
    if not (totals is None or isinstance(totals, bool) or totals in ('cube', 'grand')):
        raise InvalidKeyword(
            ('totals',), f"`totals` takes True, False, 'cube' or 'grand', not {totals!r}.")
    if cube_totals and grouping_sets:
        raise InvalidKeyword(
            ('cube_totals', 'grouping_sets'), 'Cannot use both cube_totals and grouping_sets parameters')
    others = tuple(name for name, value in (
        ('cube_totals', cube_totals), ('grouping_sets', grouping_sets)) if value)
    if totals is False and others:
        names = ' or '.join(f'`{name}`' for name in others)
        raise InvalidKeyword(
            ('totals', *others), f'`totals=False` cannot be combined with {names}: they add totals.')
    if totals == 'grand' and cube_totals:
        raise InvalidKeyword(
            ('totals', 'cube_totals'), "`totals='grand'` cannot be combined with `cube_totals`.")
    if totals in ('cube', 'grand') and grouping_sets:
        raise InvalidKeyword(
            ('totals', 'grouping_sets'),
            f"`totals={totals!r}` cannot be combined with `grouping_sets`.")
    if grouping_sets:
        return 'sets'
    if cube_totals or totals == 'cube':
        return 'cube'
    if totals == 'grand':
        return 'grand'
    if totals:
        return 'hierarchy'
    return None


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
    listagg_sep: str,
    listagg_overflow: str,
) -> tuple[Measure, ...]:
    """
    Every accepted form of `values` as measures. `distinct` (call level)
    applies to strings and to mappings that don't set their own (a missing
    key or None); raises when it applies to none of them. Likewise
    `listagg_sep` and `listagg_overflow` for listagg measures. Without
    `values` the only measure is `count(*)`, named `label_val`.
    """
    if not values:
        if aggfunc.lower() != 'count':
            raise InvalidKeyword(
                ('aggfunc', 'values'),
                f"Without `values`, `aggfunc` can only be 'count' (got {aggfunc!r}).")
        return (Measure(aggfunc, None, label_val),)
    items = [values] if isinstance(values, (str, Mapping)) else list(values)
    measures: list[Measure] = []
    inherited = False       # some measure takes the call-level `distinct`
    for item in items:
        if isinstance(item, Mapping):
            own = item.get('distinct')
            inherited |= own is None
            measures.append(_listagg(_measure_from_mapping(
                aggfunc, item, distinct if own is None else bool(own)),
                item, listagg_sep, listagg_overflow))
        else:
            inherited = True
            measures.append(_listagg(
                Measure(aggfunc, item, item, distinct), {}, listagg_sep, listagg_overflow))
    if distinct and not inherited:
        raise InvalidKeyword(
            ('distinct', 'values'),
            '`distinct=True` has no effect: every measure in `values` sets its own `distinct`.')
    return tuple(measures)


def _measure_from_mapping(aggfunc: str | None, item: Mapping[str, Any], distinct: bool) -> Measure:
    if 'case' in item and not item.get('name'):
        raise InvalidKeyword(('values',), 'A mapping with `case` needs `name`.')
    expr = f"case {item['case']} end" if 'case' in item else item.get('column', '')
    name = item['name'] if 'name' in item else item.get('column')
    return Measure(item.get('aggfunc', aggfunc), expr, name, distinct)


LISTAGG_OPTIONS = ('sep', 'order_by', 'overflow')
OVERFLOW = ('error', 'truncate')


def _listagg(
    measure: Measure,
    item: Mapping[str, Any],
    listagg_sep: str,
    listagg_overflow: str,
) -> Measure:
    """
    `measure` with its listagg options: the item's own (a missing key or None:
    not set), else the call-level ones; the order defaults to the value
    itself. Raises when another function sets them.
    """
    own = {key: item[key] for key in LISTAGG_OPTIONS if item.get(key) is not None}
    if (measure.func or '').lower() != 'listagg':
        if own:
            names = ', '.join(f'`{key}`' for key in own)
            raise InvalidKeyword(
                ('values',),
                f'Measure {measure.name!r} uses {measure.func}; {names} only work with listagg.')
        return measure
    sep = own.get('sep', listagg_sep)
    if not isinstance(sep, str):
        keywords = ('values',) if 'sep' in own else ('listagg_sep',)
        raise InvalidKeyword(keywords, f'The listagg separator must be a string, not {sep!r}.')
    overflow = own.get('overflow', listagg_overflow)
    if overflow not in OVERFLOW:
        keywords = ('values',) if 'overflow' in own else ('listagg_overflow',)
        raise InvalidKeyword(
            keywords, f"listagg overflow takes 'error' or 'truncate', not {overflow!r}.")
    return replace(
        measure,
        sep=sep,
        order_by=_items(own.get('order_by')) or (measure.expr,),
        overflow=overflow,
    )


def _grouping_sets(
    columns: tuple[str, ...],
    form: TotalsForm | None,
    grouping_sets: Any,
) -> tuple[tuple[str, ...], ...] | None:
    """
    Grouping sets for totals; None for a plain group by or cube. A string in
    `grouping_sets` is one set of one column; every column of a set must be
    in `columns`.
    """
    if form == 'hierarchy':
        # all columns, then one fewer, ..., grand total
        return tuple(columns[:i] for i in range(len(columns), -1, -1))
    if form == 'grand':
        return (columns, ())
    if form != 'sets':
        return None
    if isinstance(grouping_sets, str):
        grouping_sets = [grouping_sets]
    sets = tuple(
        (gs,) if isinstance(gs, str) else tuple(map(str, gs))
        for gs in grouping_sets
    )
    known = {col.lower() for col in columns}
    for gs in sets:
        unknown = [col for col in gs if col.lower() not in known]
        if unknown:
            raise InvalidKeyword(
                ('grouping_sets', 'columns'),
                f'Grouping set ({", ".join(gs)}): {", ".join(unknown)} not in `columns`.')
    return sets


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
