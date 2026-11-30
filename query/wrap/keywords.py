"""
The keywords that modify a query (`select`, `where`, `aggfunc`, `columns`,
...), defined once: names, types, defaults and descriptions.

`WrapKeywords` is what the user passes; `normalise()` turns it into the frozen
structures the stages are rendered from (`query.wrap.plan`). `DOCSTRING` for
`get_sql` / `execute_query` and the lists below (`NAMES`, `TRIGGERS`,
`AGG_ONLY`) are derived from the fields.
"""
import types
from dataclasses import MISSING, dataclass, field, fields
from collections.abc import Mapping
from typing import TYPE_CHECKING, Any, Literal, Union, get_args, get_origin

from query.wrap.aggspec import AggregationBuilder

if TYPE_CHECKING:
    from query.wrap.plan import Plan


def _kw(section: str, doc: str, *, default: Any = None, shared: bool = False) -> Any:
    """
    Field of `WrapKeywords`.

    - section: 'CTE' (the query itself) or 'AGG' (aggregation).
    - doc: Description for the docstring. Line breaks are kept.
    - default: Default; shown in the docstring unless None.
    - shared: A setting, not a wrap keyword: its value comes from config
      (`[defaults.aggregation]`) on every call, so a passed value can't be
      told apart from config. Passing it doesn't wrap the query, isn't a
      collision with a template variable (the template may use it), and
      needs no aggregation.
    """
    return field(
        default=default,
        metadata={'section': section, 'doc': doc, 'shared': shared},
    )


Value = str | dict[str, Any] | AggregationBuilder


@dataclass(frozen=True)
class WrapKeywords:
    # region cte
    select: str | list[str] | dict[str, str | None] | None = _kw(
        'CTE', 'Select only specified columns. Not when aggregating.')
    where: str | list[str] | None = _kw(
        'CTE', 'Select only rows that meet where criteria.')
    order_by: str | list[str] | None = _kw(
        'CTE',
        'Order of the result.\n'
        'When aggregating: group columns (total rows sort last) or measure\n'
        'names, not aggregate expressions; followed by the default order.\n'
        'Cannot be combined with `random`.')
    n: int | None = _kw('CTE', 'Fetch only the first n rows of the result.')
    random: bool = _kw(
        'CTE', 'Random order of the result. Cannot be combined with `order_by`.',
        default=False)
    distinct: bool = _kw(
        'CTE',
        'Without aggregation: drop duplicate rows (`select distinct`).\n'
        'When aggregating: aggregate distinct values; applies to every\n'
        "measure in `values` that doesn't set its own `distinct`.\n"
        'Needs `values`.',
        default=False)
    cte: str | None = _kw(
        'CTE',
        'Select from this CTE of the query instead of from the query itself.')

    # region agg
    aggfunc: str | None = _kw('AGG', 'Aggregation function to use.')
    columns: str | list[str] | dict[str, str | None] | None = _kw(
        'AGG',
        'Group by on columns. Optional.\n'
        'A mapping groups on expressions and names them in the result:\n'
        "{'extract(year from datum)': 'jaar', 'faculteit': 'fac', 'opleiding': None}\n"
        '(None keeps the column name). Other keywords that refer to group\n'
        'columns after aggregating (`grouping_sets`, `order_by`) use the names;\n'
        '`where` and `having` use the expressions.')
    values: Value | list[Value] | None = _kw(
        'AGG',
        'Values to aggregate. Optional.\n'
        'Only works if group by is used within the aggregation.\n'
        '\n'
        'Can take:\n'
        '* string,\n'
        '* mapping,\n'
        '* aggregation builder (`aggspec`),\n'
        '* list of these\n'
        '\n'
        'Mapping can have the following attributes:\n'
        '* aggfunc: aggregation function to apply\n'
        '* column: column to aggregate\n'
        '* case: case statement to aggregate\n'
        '* name: name for resulting aggregated column\n'
        '* distinct: whether to aggregate only distinct values; when not\n'
        '  set, the call-level `distinct` applies\n'
        '* sep, order_by, overflow: listagg only; separator (when not set,\n'
        '  `listagg_sep`), order within the list (default: the value itself),\n'
        '  overflow (when not set, `listagg_overflow`)')
    having: str | list[str] | None = _kw(
        'AGG', 'Criteria on the aggregated result. Optional.')
    label_val: str = _kw(
        'AGG',
        'Name of the count column when aggregating without `values`.',
        default='count',
        shared=True)
    keep_na: bool = _kw(
        'AGG',
        'Whether to include null/NA values when aggregating.\n'
        'When True, group columns will be coalesced using `label_na`.',
        default=False)
    label_na: str = _kw(
        'AGG', 'Label for null/NA values.', default='<NA>', shared=True)
    totals: bool | Literal['cube', 'grand'] | None = _kw(
        'AGG',
        'Add total rows.\n'
        'True: subtotals at every level of `columns` and a grand total.\n'
        "'cube': totals for every combination of `columns`.\n"
        "'grand': a grand total only.\n"
        'False cannot be combined with `grouping_sets` or `cube_totals`.')
    grouping_sets: list[str | list[str]] | None = _kw(
        'AGG',
        'Explicit grouping sets, each a list of columns from `columns`;\n'
        'a string is a set of one column, () the grand total. Adds totals;\n'
        "cannot be combined with `totals='cube'` / `'grand'` or `cube_totals`.")
    cube_totals: bool = _kw(
        'AGG',
        "Same as `totals='cube'` (kept for existing calls).",
        default=False)
    label_totals: str = _kw(
        'AGG', 'What label to use for total rows.', default='Total', shared=True)
    listagg_sep: str = _kw(
        'AGG',
        "Separator of listagg measures that don't set their own `sep`;\n"
        "'' for none.",
        default=', ',
        shared=True)
    listagg_overflow: Literal['error', 'truncate'] = _kw(
        'AGG',
        "What listagg measures that don't set their own `overflow` do when\n"
        "the result exceeds 4000 bytes: 'error' (ORA-01489) or 'truncate'\n"
        "(cut off, ending in '...' and the number of omitted values).",
        default='error',
        shared=True)

    @classmethod
    def from_kwargs(cls, kwargs: Mapping[str, Any]) -> 'WrapKeywords':
        """The keywords in `kwargs`; other names (template variables) are ignored."""
        return cls(**{name: kwargs[name] for name in NAMES if name in kwargs})

    def normalise(self) -> 'Plan':
        """
        The keywords as the structures the stages are rendered from.

        Raises:
        - InvalidKeyword: A keyword is invalid.
        """
        from query.wrap.plan import build_plan   # plan.py reads these fields
        return build_plan(self)


# All keyword names.
NAMES: tuple[str, ...] = tuple(f.name for f in fields(WrapKeywords))
# The wrap keywords (not shared): passing one makes Query.render wrap the
# query, and it may not also be a variable of the query template.
TRIGGERS: tuple[str, ...] = tuple(
    f.name for f in fields(WrapKeywords) if not f.metadata['shared'])
# Wrap keywords that only have an effect when aggregating (with `aggfunc` or
# `values`, which start the aggregation).
AGG_ONLY: tuple[str, ...] = tuple(
    f.name for f in fields(WrapKeywords)
    if f.metadata['section'] == 'AGG' and not f.metadata['shared']
    and f.name not in ('aggfunc', 'values'))


# region docstring
def type_text(annotation: Any) -> str:
    """Annotation as text, without a top-level `None` (every keyword is optional)."""
    return _type_text(annotation, top=True)


def _type_text(annotation: Any, top: bool = False) -> str:
    if annotation is type(None):
        return 'None'
    origin = get_origin(annotation)
    if origin is None:
        return getattr(annotation, '__name__', str(annotation))
    args = get_args(annotation)
    if origin is Literal:
        return ' | '.join(repr(a) for a in args)
    if origin is types.UnionType or origin is Union:
        if top:
            args = tuple(a for a in args if a is not type(None))
        return ' | '.join(_type_text(a) for a in args)
    return f'{origin.__name__}[{", ".join(_type_text(a) for a in args)}]'


def docstring(defaults: Mapping[str, Any] | None = None) -> str:
    """
    Description of the keywords, grouped by section, for the docstrings of
    `get_sql` and `execute_query`. `defaults` (config) overrides the defaults
    of the fields.
    """
    defaults = {} if defaults is None else defaults
    lines = ['Optional keywords:']
    sections: dict[str, list[str]] = {}
    for f in fields(WrapKeywords):
        default = defaults.get(f.name, f.default)
        doc = f.metadata['doc']
        if default is not None and default is not MISSING:
            doc = f'{doc}{" " if "\n" not in doc else chr(10)}Default {default!r}.'
        head = f'- {f.name} ({type_text(f.type)}):'
        if '\n' not in doc and len(head) + len(doc) < 80:
            entry = [f'{head} {doc}']
        else:
            entry = [head, *(f'    {line}'.rstrip() for line in doc.split('\n'))]
        sections.setdefault(f.metadata['section'], []).extend(entry)
    for section, entries in sections.items():
        lines += ['', section, *entries]
    return '\n'.join(f'    {line}'.rstrip() for line in lines) + '\n'
