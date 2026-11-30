"""
Composition of the wrapped query: the user's query becomes the first CTE
(`cte$`), the stages the keywords ask for follow (`query$`, `agg$`), and a final
select ends the statement. `query$` is there only when there are conditions
(`where`, or the not-null conditions of agg); without it the next stage reads
from the source directly.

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

`WrapKeywords.normalise()` decides what goes in (coercion, validation, derived
structures such as grouping sets; `query.wrap.plan`), the dialect supplies the SQL
fragments (`query.wrap.dialect`), one small template per stage
(`utils/stage/*.sql`) decides how it is laid out, and `assemble` joins the
stages. The templates hold no whitespace handling and no logic beyond loops
over finished items.
"""
from textwrap import indent
from typing import Any

from jinja2 import Environment

from query.wrap.dialect import ORACLE, Oracle
from query.wrap.keywords import WrapKeywords
from query.wrap.plan import AGG_STAGE


INDENT = '    '
STAGE_TEMPLATE = 'utils/stage/{}.sql'


def compose(
    env: Environment,
    kw: WrapKeywords,
    *,
    body: str,
    has_cte: bool,
    main_statement: str,
    dialect: Oracle = ORACLE,
) -> str:
    """
    The wrapped query.

    Raises:
    - InvalidKeyword: A keyword is invalid.
    """
    plan = kw.normalise()
    stages = [('cte$', main_statement)]
    source = plan.source
    if plan.where:
        stages.append(('query$', _render(env, 'filter', source=source, where=plan.where)))
        source = 'query$'
    # order and limit apply to the result: in the final select
    order_by = [dialect.random_order()] if plan.random else list(plan.order_by)
    limit = dialect.limit(plan.n) if plan.n else None
    agg = plan.agg
    if agg is None:
        final = _render(
            env, 'select',
            source=source, select=plan.select, distinct=plan.distinct,
            order_by=order_by, limit=limit,
        )
    else:
        stages.append((AGG_STAGE, _render(
            env, 'agg',
            source=source,
            agg=agg,
            measures=[dialect.measure(m) for m in agg.measures],
        )))
        final = _render(
            env, 'agg_select',
            source=AGG_STAGE,
            agg=agg,
            columns=[(name, dialect.to_text(name)) for name in agg.names],
            names=[m.name or '' for m in agg.measures],
            order_by=order_by,
            limit=limit,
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
