"""
Composition of the wrapped query: the user's query becomes the first CTE
(`cte$`), the stages the keywords ask for follow (`query$`, `agg$`), and a final
select ends the statement.

    with <the query's own CTEs>,

    cte$ as (
        <the query>
    ),

    query$ as (
        select * from cte$ where ...
    ),

    agg$ as (
        select ... group by ...
    )
    select ... from agg$

Python decides what goes in (coercion, validation, derived structures such as
grouping sets), one small template per stage (`utils/stage/*.sql`) decides how
it is laid out, and `assemble` joins the stages. The templates hold no
whitespace handling and no logic beyond loops over finished items.
"""
from collections.abc import Mapping
from dataclasses import dataclass
from textwrap import indent
from typing import Any

from jinja2 import Environment

from query.errors import TemplateRaise


INDENT = '    '
STAGE_TEMPLATE = 'utils/stage/{}.sql'


# region composition
def compose(
    env: Environment,
    *,
    body: str,
    has_cte: bool,
    main_statement: str,
    select: Any = None,
    where: Any = None,
    order_by: Any = None,
    n: int | None = None,
    random: bool = False,
    cte: str | None = None,
    aggfunc: str | None = None,
    values: Any = None,
    distinct: bool = False,
    columns: Any = None,
    having: Any = None,
    label_val: str | None = None,
    keep_na: bool = False,
    label_na: str = '<NA>',
    totals: bool = False,
    grouping_sets: Any = None,
    cube_totals: bool = False,
    label_totals: str = 'Total',
    **_unused: Any,
) -> str:
    """
    The wrapped query. The keywords are those of `UTIL_KEYWORDS` and
    `AGG_KEYWORDS`; other keywords (template variables) are ignored.

    Raises:
    - TemplateRaise: A keyword is invalid.
    """
    source = 'cte$' if cte is None else cte
    stages = [('cte$', main_statement)]

    if aggfunc or values:
        agg = build_agg(
            aggfunc=aggfunc, values=values, distinct=distinct, columns=columns,
            having=having, label_val=label_val, keep_na=keep_na, label_na=label_na,
            totals=totals, grouping_sets=grouping_sets, cube_totals=cube_totals,
            label_totals=label_totals,
        )
        conditions = _where(where, extra=agg.not_null)
        stages.append(('query$', _render(env, 'filter', source=source, where=conditions, random=random, n=n)))
        stages.append(('agg$', _render(env, 'agg', source='query$', agg=agg)))
        final = _render(env, 'agg_select', source='agg$', agg=agg)
    else:
        stages.append(('query$', _render(env, 'filter', source=source, where=_where(where), random=random, n=n)))
        final = _render(
            env, 'select', source='query$',
            select=_select(select), order_by=_order_by(order_by),
        )
    return assemble(body, has_cte, stages, final)


def assemble(
    body: str,
    has_cte: bool,
    stages: list[tuple[str, str]],
    final: str,
) -> str:
    """
    `with` plus the stages as CTEs, then the final select. `body` is what
    precedes the query's main statement: its own CTEs when `has_cte` (the
    stages are added to them), else at most comments. One blank line between
    parts; stage texts are given at column 0 and indented here.
    """
    ctes = [f'{name} as (\n{indent(text.strip(), INDENT)}\n)' for name, text in stages]
    text = ',\n\n'.join(ctes)
    body = body.strip()
    if has_cte:
        text = f'{body},\n\n{text}'
    else:
        text = f'with {text}'
        if body:
            text = f'{body}\n\n{text}'
    return f'{text}\n\n{final.strip()}\n'


def _render(env: Environment, stage: str, **context: Any) -> str:
    return env.get_template(STAGE_TEMPLATE.format(stage)).render(**context)


# region cte keywords
def _where(where: Any, extra: tuple[str, ...] = ()) -> list[str]:
    """
    Conditions of `where` (str or list of str) followed by `extra`.

    Known bug (1), kept until its fix: with a list, `extra` is appended to the
    caller's list.
    """
    if not where:
        conditions: list[str] = []
    elif isinstance(where, str):
        conditions = [where]
    elif isinstance(where, list):
        conditions = where
    elif isinstance(where, tuple):
        conditions = list(where)
    else:
        raise TemplateRaise('CTE: Cannot process the `where` clause. Supported types: str, list')
    conditions.extend(extra)
    return conditions


def _select(select: Any) -> list[str]:
    """Items of `select` (str, list of str or mapping column -> alias)."""
    if not select:
        return []
    if isinstance(select, str):
        return [select]
    if isinstance(select, Mapping):
        return [f'{column} {alias}' if alias else str(column) for column, alias in select.items()]
    if isinstance(select, (list, tuple)):
        return [str(item) for item in select]
    raise TemplateRaise('CTE: Cannot process the `select` clause. Supported types: str, list, dict')


def _order_by(order_by: Any) -> list[str]:
    """Items of `order_by` (str or list of str)."""
    if not order_by:
        return []
    if isinstance(order_by, str):
        return [order_by]
    if isinstance(order_by, (list, tuple)):
        return [str(item) for item in order_by]
    raise TemplateRaise('CTE: Cannot process the `order_by` clause. Supported types: str, list')


# region agg keywords
@dataclass(frozen=True)
class Measure:
    func: str | None
    expr: str | None        # column or case expression; None: '*'
    name: str | None
    distinct: bool = False

    @property
    def sql(self) -> str:
        expr = '*' if self.expr is None else self.expr
        distinct = 'distinct ' if self.distinct else ''
        return f'{self.func}({distinct}{expr}) {self.name or ""}'.rstrip()


@dataclass(frozen=True)
class Agg:
    columns: tuple[str, ...]
    measures: tuple[Measure, ...]
    group_by: tuple[str, ...]       # items; one may span lines (grouping sets)
    order_by: tuple[str, ...]
    having: tuple[str, ...]
    not_null: tuple[str, ...]       # conditions on `columns`; empty with keep_na
    labelled: bool                  # label NA and totals in the final select
    label_na: str
    label_totals: str


def build_agg(
    *,
    aggfunc: str | None,
    values: Any,
    distinct: bool,
    columns: Any,
    having: Any,
    label_val: str | None,
    keep_na: bool,
    label_na: str,
    totals: bool,
    grouping_sets: Any,
    cube_totals: bool,
    label_totals: str,
) -> Agg:
    """
    Normalise the aggregation keywords.

    Raises:
    - TemplateRaise: A keyword is invalid.
    """
    _check_aggfunc(aggfunc, values)
    if cube_totals and grouping_sets:
        raise TemplateRaise('AGG: Cannot use both cube_totals and grouping_sets parameters')

    cols = _items(columns)
    measures = _measures(aggfunc, values, distinct, aggfunc if label_val is None else label_val)
    return Agg(
        columns=cols,
        measures=measures,
        group_by=_group_by(cols, totals, cube_totals, grouping_sets),
        order_by=_agg_order_by(cols, totals),
        having=_items(having),
        not_null=() if keep_na else tuple(f'{col} is not null' for col in cols),
        labelled=bool(totals or keep_na),
        label_na=label_na,
        label_totals=label_totals,
    )


def _items(value: Any) -> tuple[str, ...]:
    if not value:
        return ()
    if isinstance(value, str):
        return (value,)
    return tuple(value)


def _check_aggfunc(aggfunc: str | None, values: Any) -> None:
    """
    Without `aggfunc`, `values` must carry it. Port of the check that lived in
    block.assert.sql, including its flaw (bug 14): a mapping that has its own
    `aggfunc` falls through to the iterable branch, so its keys are checked
    as if they were items. The message of the last offending item wins.
    """
    if aggfunc is not None:
        return
    message = None
    if not values:
        message = 'Neither `aggfunc` or `values` was set.'
    elif isinstance(values, str):
        message = 'If `values` is string, then `aggfunc` is required.'
    elif isinstance(values, Mapping) and 'aggfunc' not in values:
        message = 'If `values` is mapping, then mapping should contain `aggfunc` key or `aggfunc` should be set.'
    else:
        for item in values:
            if isinstance(item, str):
                message = 'If any item in `values` is string, then `aggfunc` is required.'
            elif isinstance(item, Mapping) and 'aggfunc' not in item:
                message = 'If any item in `values` is a mapping, then mapping should contain `aggfunc` key or `aggfunc` should be set.'
    if message:
        raise TemplateRaise(f'AGG: {message}')


def _measures(
    aggfunc: str | None,
    values: Any,
    distinct: bool,
    label_val: str | None,
) -> tuple[Measure, ...]:
    """
    Every accepted form of `values` as measures. `distinct` (call level) only
    applies to strings; mappings have their own.
    """
    if not values:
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
    # A mapping with `case` and no `name` has no alias (bug 2).
    expr = f"case {item['case']} end" if 'case' in item else item.get('column', '')
    name = item['name'] if 'name' in item else item.get('column')
    return Measure(item.get('aggfunc', aggfunc), expr, name, bool(item.get('distinct')))


def _group_by(
    columns: tuple[str, ...],
    totals: bool,
    cube_totals: bool,
    grouping_sets: Any,
) -> tuple[str, ...]:
    """
    Items of the group by clause. Known flaws, kept until their fix: a
    `grouping_sets` string is iterated by character (7); `grouping_sets` and
    `cube_totals` are ignored without `totals` (11).
    """
    if not totals:
        return columns
    if cube_totals:
        return (f'cube({", ".join(columns)})',)
    if grouping_sets:
        sets = [
            f'({gs})' if isinstance(gs, str) else f'({", ".join(map(str, gs))})'
            for gs in grouping_sets
        ]
    else:   # hierarchical: all columns, then one fewer, ... , grand total
        sets = [f'({", ".join(columns[:i])})' for i in range(len(columns), -1, -1)]
    lines = ',\n'.join(f'{INDENT}{gs}' for gs in sets)
    return (f'grouping sets (\n{lines}\n)',)


def _agg_order_by(columns: tuple[str, ...], totals: bool) -> tuple[str, ...]:
    if not totals:
        return columns
    return tuple(item for col in columns for item in (f'grouping({col})', col))
