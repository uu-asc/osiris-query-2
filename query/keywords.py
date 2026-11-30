"""
The keywords that modify a query (`select`, `where`, `aggfunc`, `columns`,
...), defined once: names, types, defaults and descriptions.

`WrapKeywords` is what the user passes; `normalise()` turns it into the frozen
structures the stages are rendered from (`query.plan`). `DOCSTRING` for
`get_sql` / `execute_query`, `UTIL_KEYWORDS` and `AGG_KEYWORDS` are derived
from the fields.
"""
import types
from dataclasses import MISSING, dataclass, field, fields
from collections.abc import Mapping
from typing import TYPE_CHECKING, Any, Union, get_args, get_origin

from query.aggspec import AggregationBuilder

if TYPE_CHECKING:
    from query.plan import Plan


def _kw(section: str, doc: str, *, default: Any = None, trigger: bool = False) -> Any:
    """
    Field of `WrapKeywords`.

    - section: 'CTE' (the query itself) or 'AGG' (aggregation).
    - doc: Description for the docstring. Line breaks are kept.
    - default: Default; shown in the docstring unless None.
    - trigger: Passing it makes `Query.render` wrap the query. (Until the fix
      of bug 8, when every keyword triggers it.)
    """
    return field(
        default=default,
        metadata={'section': section, 'doc': doc, 'trigger': trigger},
    )


Value = str | dict[str, Any] | AggregationBuilder


@dataclass(frozen=True)
class WrapKeywords:
    # region cte
    select: str | list[str] | dict[str, str | None] | None = _kw(
        'CTE', 'Select only specified columns. Not when aggregating.', trigger=True)
    where: str | list[str] | None = _kw(
        'CTE', 'Select only rows that meet where criteria.', trigger=True)
    order_by: str | list[str] | None = _kw(
        'CTE',
        'Order of the result.\n'
        'When aggregating: group columns (total rows sort last) or measure\n'
        'names, not aggregate expressions; followed by the default order.\n'
        'Cannot be combined with `random`.',
        trigger=True)
    n: int | None = _kw('CTE', 'Fetch only the first n rows of the result.', trigger=True)
    random: bool = _kw(
        'CTE', 'Random order of the result. Cannot be combined with `order_by`.',
        default=False, trigger=True)
    cte: str | None = _kw(
        'CTE',
        'Select from this CTE of the query instead of from the query itself.',
        trigger=True)

    # region agg
    aggfunc: str | None = _kw('AGG', 'Aggregation function to use.', trigger=True)
    distinct: bool = _kw(
        'AGG', 'Whether to count only distinct rows/values.', default=False)
    columns: str | list[str] | None = _kw('AGG', 'Group by on columns. Optional.')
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
        '* distinct: whether to count only distinct values',
        trigger=True)
    having: str | list[str] | None = _kw(
        'AGG', 'Criteria on the aggregated result. Optional.')
    label_val: str = _kw(
        'AGG',
        'Name of the count column when aggregating without `values`.',
        default='count')
    keep_na: bool = _kw(
        'AGG',
        'Whether to include null/NA values when aggregating.\n'
        'When True, group columns will be coalesced using `label_na`.',
        default=False)
    label_na: str = _kw('AGG', 'Label for null/NA values.', default='<NA>')
    totals: bool = _kw(
        'AGG',
        'Add totals.\n'
        'When True, uses hierarchical totals by default.',
        default=False)
    grouping_sets: list[str | list[str]] | None = _kw(
        'AGG',
        'Custom grouping sets for totals. Overrides default hierarchical behavior.')
    cube_totals: bool = _kw(
        'AGG',
        'Use cube() for all possible combinations of totals.\n'
        'Cannot be used with grouping_sets.',
        default=False)
    label_totals: str = _kw('AGG', 'What label to use for total rows.', default='Total')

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
        from query.plan import build_plan   # plan.py reads these fields
        return build_plan(self)


NAMES: tuple[str, ...] = tuple(f.name for f in fields(WrapKeywords))
# Keywords that make Query.render wrap the query, and the others. Derived.
UTIL_KEYWORDS: list[str] = [f.name for f in fields(WrapKeywords) if f.metadata['trigger']]
AGG_KEYWORDS: list[str] = [f.name for f in fields(WrapKeywords) if not f.metadata['trigger']]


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
