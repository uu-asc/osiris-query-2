"""
Golden tests for the output of the wrap stages (`query.wrap.compose`).

Every case in CASES is rendered through `Query.from_text(...).render(**kwargs)`
and compared with `tests/golden/agg/<case>.sql`. Rendering at this level (and
not at template level) keeps the references valid when the templates change.
The references are the rendered SQL, byte for byte. A call that raises
KeywordError is pinned as two comment lines with keywords and message.

    python -m unittest tests.test_agg_golden                       compare
    OQ2_UPDATE_GOLDEN=1 python -m unittest tests.test_agg_golden   (re)write
                                       (PowerShell: $env:OQ2_UPDATE_GOLDEN=1)

After an update the change is reviewed in git. Needs the real sqlparse (the
wrapper splits the query with it).

Cases named `bug<nn>_...` belong to known bugs (numbers as in the design spec
"agg revisit"). Before the fix they pin the wrong behaviour; the fix shows up
as a diff of that reference, which from then on pins the fixed behaviour.
Bug 6 (the order lived in the CTE, the final select had none) is fixed in
every agg reference with columns.
"""
import copy
import difflib
import os
import unittest
from pathlib import Path
from typing import Any, NamedTuple
from unittest import mock

from query import definition
from query.wrap import aggspec
from query.definition import Query
from query.errors import KeywordError


GOLDEN_DIR = Path(__file__).parent / 'golden' / 'agg'
UPDATE = bool(os.environ.get('OQ2_UPDATE_GOLDEN'))

# Pinned, so that a local config/config.toml can't change the references.
# Same values as `[defaults.aggregation]` in config.default.toml.
DEFAULTS = {
    'label_totals': 'Total', 'label_na': '<NA>', 'label_val': 'count',
    'listagg_sep': ', ', 'listagg_overflow': 'error',
}


# region base queries
PLAIN = """\
select faculteit, opleiding, vt_dt, status, studentnummer, bedrag
from studenten
"""

WITH_CTE = """\
with s as (
    select faculteit, opleiding, vt_dt, status, studentnummer, bedrag
    from studenten
    where jaar = 2024
)
select *
from s
"""

# a comment between the query's own CTEs and its main select (bug 15)
WITH_CTE_COMMENTED = """\
with s as (
    select faculteit, opleiding, vt_dt, status, studentnummer, bedrag
    from studenten
)
-- studenten per opleiding
select *
from s
"""

COMMENTED = """\
-- studenten per opleiding
select faculteit, opleiding, vt_dt, status, studentnummer, bedrag
from studenten
"""

# a template that uses a library keyword (`n`) as its own variable (bug 13)
OWN_N = """\
select faculteit, opleiding, studentnummer
from studenten
{% if n %}
where rownum <= {{ n }}
{% endif %}
"""

# the two real calls (spec "agg revisit", Totals, examples). The columns and
# the grouping sets are theirs; the base queries and `aggfunc` are stand-ins.
REAL_1 = """\
select nateis, tarief_type, status_nominaal, studentnummer
from inschrijvingen
"""

REAL_2 = """\
select herkomst_nationaliteit, type_vooropleiding, school_naam, studentnummer
from vooropleidingen
"""


# region cases
class Case(NamedTuple):
    query: str
    kwargs: dict[str, Any]
    twice: bool = False     # render twice with the same kwargs; keep the second


CASES: dict[str, Case] = {}


def case(name: str, query: str, /, *, twice: bool = False, **kwargs: Any) -> None:
    assert name not in CASES, f'duplicate case: {name}'
    CASES[name] = Case(query, kwargs, twice)


# CTE path: no aggregation
case('cte_select_str', PLAIN, select='faculteit, opleiding')
case('cte_select_list', PLAIN, select=['faculteit', 'opleiding'])
case('cte_select_dict', PLAIN, select={'faculteit': 'fac', 'opleiding': None})
case('cte_where_str', PLAIN, where="status = 'actief'")
case('cte_where_list', PLAIN, where=["status = 'actief'", 'bedrag > 0'])
case('cte_order_by_str', PLAIN, order_by='faculteit')
case('cte_order_by_list', PLAIN, order_by=['faculteit', 'opleiding desc'])
case('cte_n', PLAIN, n=10)
case('cte_random', PLAIN, random=True)
case('cte_random_n', PLAIN, random=True, n=10)
case('cte_all', PLAIN,                         # bug 16 (fixed): n after the order
     select=['faculteit', 'opleiding'],
     where=["status = 'actief'", 'bedrag > 0'],
     order_by=['faculteit', 'opleiding desc'],
     n=5)
case('cte_base_cte', WITH_CTE, where="status = 'actief'", n=10)
case('cte_base_cte_select', WITH_CTE, select=['faculteit', 'opleiding'], order_by='faculteit')
case('cte_base_cte_keyword', WITH_CTE, cte='s', where="status = 'actief'")
case('cte_base_cte_keyword_no_where', WITH_CTE, cte='s', n=5)
case('cte_leading_comment', COMMENTED, where="status = 'actief'")

# agg: result shape (aggfunc, values, columns)
case('agg_count', PLAIN, aggfunc='count')                       # alias: label_val
case('agg_count_label_val', PLAIN, aggfunc='count', label_val='aantal')
case('agg_columns_str', PLAIN, aggfunc='count', columns='faculteit')
case('agg_columns_list1', PLAIN, aggfunc='count', columns=['faculteit'])
case('agg_columns_list2', PLAIN, aggfunc='count', columns=['faculteit', 'opleiding'])
case('agg_columns_list3', PLAIN, aggfunc='count', columns=['faculteit', 'opleiding', 'vt_dt'])

# agg: columns as mapping (expression -> name in the result)
COLUMNS_MAPPING = {'upper(faculteit)': 'faculteit', 'substr(opleiding, 1, 3)': 'niveau', 'vt_dt': None}
case('agg_columns_mapping', PLAIN, aggfunc='count', columns=COLUMNS_MAPPING)
case('agg_columns_mapping_rename', PLAIN,         # plain column renamed
     aggfunc='sum', values='bedrag', columns={'faculteit': 'fac', 'opleiding': None})
case('agg_columns_mapping_totals', PLAIN, aggfunc='count', columns=COLUMNS_MAPPING, totals=True)
case('agg_columns_mapping_cube', PLAIN, aggfunc='count', columns=COLUMNS_MAPPING, totals='cube')
case('agg_columns_mapping_sets', PLAIN,           # sets and order_by name the result columns
     aggfunc='count', columns=COLUMNS_MAPPING,
     grouping_sets=[('faculteit', 'niveau', 'vt_dt'), ('niveau',), ()], order_by='niveau desc')
case('agg_columns_mapping_keep_na', PLAIN,
     aggfunc='count', columns=COLUMNS_MAPPING, keep_na=True)
case('agg_columns_mapping_no_name', PLAIN,        # error: an expression needs a name
     aggfunc='count', columns={'upper(faculteit)': None})
case('agg_columns_mapping_duplicate', PLAIN,      # error
     aggfunc='count', columns={'faculteit': 'opleiding', 'opleiding': None})
case('agg_columns_mapping_set_by_expr', PLAIN,    # error: sets use names, not expressions
     aggfunc='count', columns=COLUMNS_MAPPING, grouping_sets=[('upper(faculteit)',), ()])

# agg: values forms
case('agg_values_str', PLAIN, aggfunc='sum', values='bedrag', columns=['faculteit'])
case('agg_values_str_no_columns', PLAIN, aggfunc='sum', values='bedrag')
case('agg_values_list', PLAIN, aggfunc='sum', values=['bedrag', 'studentnummer'], columns=['faculteit'])
case('agg_values_mapping_call_aggfunc', PLAIN,
     aggfunc='sum', values={'column': 'bedrag', 'name': 'totaal'}, columns=['faculteit'])
case('agg_values_mapping_call_aggfunc_no_name', PLAIN,
     aggfunc='sum', values={'column': 'bedrag'}, columns=['faculteit'])
case('agg_values_list_mappings', PLAIN,
     values=[
         {'aggfunc': 'sum', 'column': 'bedrag', 'name': 'totaal'},
         {'aggfunc': 'count', 'column': 'studentnummer', 'distinct': True, 'name': 'n_studenten'},
     ],
     columns=['faculteit'])
case('agg_values_mixed', PLAIN,
     aggfunc='sum',
     values=['bedrag', {'aggfunc': 'count', 'column': 'studentnummer', 'distinct': True, 'name': 'n'}],
     columns=['faculteit'])
case('agg_values_case', PLAIN,
     aggfunc='count', values={'case': "when status = 'actief' then 1", 'name': 'actief'},
     columns=['faculteit'])
case('agg_values_list_one_mapping', PLAIN,
     values=[{'aggfunc': 'sum', 'column': 'bedrag', 'name': 'totaal'}], columns=['faculteit'])
case('agg_values_builder_call_aggfunc', PLAIN,
     aggfunc='sum', values=aggspec.sum.column('bedrag').name('totaal'), columns=['faculteit'])
case('agg_values_list_one_builder', PLAIN,
     values=[aggspec.sum.column('bedrag').name('totaal')], columns=['faculteit'])
case('agg_values_builder_list', PLAIN,
     values=[
         aggspec.sum.column('bedrag').name('totaal'),
         aggspec.count.case("status = 'actief'").name('actief'),
     ],
     columns=['faculteit'])
case('agg_values_builder_and_string', PLAIN,
     aggfunc='sum',
     values=[aggspec.count.column('studentnummer').distinct(True), 'bedrag'],
     columns=['faculteit'])
case('agg_values_listagg', PLAIN,
     values=[aggspec.listagg.column('vt_dt')], columns=['faculteit', 'opleiding'])

# agg: listagg options (measure < call < config)
case('agg_listagg_builder_options', PLAIN,
     values=aggspec.listagg.column('vt_dt').sep('; ').order_by('vt_dt desc').distinct(True)
     .overflow('truncate'),
     columns=['faculteit', 'opleiding'])
case('agg_listagg_mapping_options', PLAIN,
     values={'aggfunc': 'listagg', 'column': 'vt_dt', 'sep': '; ',
             'order_by': ['opleiding', 'vt_dt'], 'overflow': 'truncate'},
     columns=['faculteit'])
case('agg_listagg_distinct_other_order', PLAIN,   # distinct, ordered by another column
     values=aggspec.listagg.column('vt_dt').distinct(True).order_by('opleiding'),
     columns=['faculteit'])
case('agg_listagg_call_level', PLAIN,
     aggfunc='listagg', values='vt_dt', listagg_sep=' | ', listagg_overflow='truncate',
     columns=['faculteit', 'opleiding'])
case('agg_listagg_no_sep', PLAIN,
     aggfunc='listagg', values='vt_dt', listagg_sep='', columns=['faculteit', 'opleiding'])
case('agg_listagg_sep_quote', PLAIN,
     values=aggspec.listagg.column('vt_dt').sep("', '"), columns=['faculteit'])
case('agg_listagg_option_on_count', PLAIN,      # error: listagg options on count
     values=aggspec.count.column('vt_dt').sep('; '), columns=['faculteit'])
case('agg_listagg_overflow_invalid', PLAIN,     # error
     aggfunc='listagg', values='vt_dt', listagg_overflow='cut', columns=['faculteit'])

# agg: distinct (call level vs per value)
case('agg_distinct_str', PLAIN, aggfunc='count', values='studentnummer', distinct=True, columns=['faculteit'])
case('agg_distinct_list', PLAIN,
     aggfunc='count', values=['studentnummer', 'status'], distinct=True, columns=['faculteit'])
case('agg_distinct_mapping_call', PLAIN,        # call level applies: mapping sets none
     aggfunc='count', values={'column': 'studentnummer'}, distinct=True, columns=['faculteit'])
case('agg_distinct_mapping_own', PLAIN,
     values=[{'aggfunc': 'count', 'column': 'studentnummer', 'distinct': True}], columns=['faculteit'])
case('agg_distinct_builder_own', PLAIN,
     values=[aggspec.count.column('studentnummer').distinct(True)], columns=['faculteit'])
case('agg_distinct_builder_call', PLAIN,        # call level applies: builder sets none
     values=[aggspec.count.column('studentnummer')], distinct=True, columns=['faculteit'])
case('agg_distinct_call_overridden', PLAIN,     # own False wins over call level
     values=[aggspec.count.column('studentnummer').distinct(False), 'bedrag'],
     aggfunc='sum', distinct=True, columns=['faculteit'])
case('agg_distinct_call_no_effect', PLAIN,      # error: every measure sets its own
     values=[aggspec.count.column('studentnummer').distinct(False)], distinct=True,
     columns=['faculteit'])

# agg: na, labels, where, having, cte keyword
case('agg_keep_na', PLAIN, aggfunc='count', columns=['faculteit', 'opleiding'], keep_na=True)
case('agg_keep_na_label', PLAIN,
     aggfunc='count', columns=['faculteit', 'opleiding'], keep_na=True, label_na='onbekend')
case('agg_where_str', PLAIN, aggfunc='count', columns=['faculteit'], where="status = 'actief'")
case('agg_where_list', PLAIN,
     aggfunc='count', columns=['faculteit'], where=["status = 'actief'", 'bedrag > 0'])
case('agg_where_keep_na', PLAIN,
     aggfunc='count', columns=['faculteit'], where="status = 'actief'", keep_na=True)
case('agg_where_no_columns', PLAIN, aggfunc='count', where="status = 'actief'")
case('agg_having_str', PLAIN, aggfunc='count', columns=['faculteit'], having='count(*) > 5')
case('agg_having_list', PLAIN,
     aggfunc='count', columns=['faculteit'], having=['count(*) > 5', 'count(*) < 100'])
case('agg_base_cte', WITH_CTE, aggfunc='count', columns=['faculteit'])
case('agg_base_cte_where', WITH_CTE, aggfunc='count', columns=['faculteit'], where="status = 'actief'")
case('agg_base_cte_keyword', WITH_CTE, aggfunc='count', columns=['faculteit'], cte='s')
case('agg_leading_comment', COMMENTED, aggfunc='count', columns=['faculteit'])

# agg: totals
case('agg_totals_1col', PLAIN, aggfunc='count', columns=['faculteit'], totals=True)
case('agg_totals_2col', PLAIN, aggfunc='count', columns=['faculteit', 'opleiding'], totals=True)
case('agg_totals_3col', PLAIN,
     aggfunc='count', columns=['faculteit', 'opleiding', 'vt_dt'], totals=True)
case('agg_totals_keep_na', PLAIN,
     aggfunc='count', columns=['faculteit', 'opleiding'], totals=True, keep_na=True)
case('agg_totals_labels', PLAIN,
     aggfunc='count', columns=['faculteit', 'opleiding'], totals=True, keep_na=True,
     label_na='onbekend', label_totals='Totaal')
case('agg_totals_values', PLAIN,
     aggfunc='sum', values=['bedrag', 'studentnummer'], columns=['faculteit', 'opleiding'], totals=True)
case('agg_cube_2col', PLAIN,
     aggfunc='count', columns=['faculteit', 'opleiding'], totals=True, cube_totals=True)
case('agg_cube_3col', PLAIN,
     aggfunc='count', columns=['faculteit', 'opleiding', 'vt_dt'], totals=True, cube_totals=True)
case('agg_grouping_sets', PLAIN,
     aggfunc='count', columns=['faculteit', 'opleiding', 'vt_dt'], totals=True,
     grouping_sets=[('faculteit', 'opleiding', 'vt_dt'), ('faculteit', 'vt_dt'), ('vt_dt',), ()])
case('agg_grouping_sets_strings', PLAIN,
     aggfunc='count', columns=['faculteit', 'opleiding'], totals=True,
     grouping_sets=[('faculteit', 'opleiding'), 'faculteit', ()])
case('agg_totals_cube', PLAIN,
     aggfunc='count', columns=['faculteit', 'opleiding'], totals='cube')
case('agg_totals_grand', PLAIN,
     aggfunc='count', columns=['faculteit', 'opleiding'], totals='grand')
case('agg_totals_invalid_string', PLAIN,             # error
     aggfunc='count', columns=['faculteit'], totals='rollup')
case('agg_totals_list', PLAIN,                       # error, points to totals_spec
     aggfunc='count', columns=['faculteit', 'opleiding'], totals=['opleiding'])
case('agg_totals_false_grouping_sets', PLAIN,        # error
     aggfunc='count', columns=['faculteit'], totals=False, grouping_sets=[('faculteit',), ()])
case('agg_totals_false_cube_totals', PLAIN,          # error
     aggfunc='count', columns=['faculteit'], totals=False, cube_totals=True)
case('agg_totals_grand_cube_totals', PLAIN,          # error
     aggfunc='count', columns=['faculteit'], totals='grand', cube_totals=True)
case('agg_totals_cube_grouping_sets', PLAIN,         # error
     aggfunc='count', columns=['faculteit'], totals='cube', grouping_sets=[('faculteit',), ()])
case('agg_grouping_sets_unknown_column', PLAIN,      # error: opleiding not in columns
     aggfunc='count', columns=['faculteit'], grouping_sets=[('faculteit', 'opleiding'), ()])

# agg: everything at once
case('agg_full', WITH_CTE,
     where=["status = 'actief'", 'bedrag > 0'],
     columns=['faculteit', 'opleiding'],
     values=[
         {'aggfunc': 'sum', 'column': 'bedrag', 'name': 'totaal'},
         {'aggfunc': 'count', 'case': "when vt_dt = 'VT' then 1", 'name': 'voltijd'},
     ],
     having=['sum(bedrag) > 0', 'count(*) > 1'],
     totals=True, keep_na=True, label_na='onbekend', label_totals='Totaal')

# the two real calls
case('real_1', REAL_1,
     aggfunc='count', values='studentnummer', distinct=True,
     columns=['nateis', 'tarief_type', 'status_nominaal'],
     totals=True,
     grouping_sets=[
         ('nateis', 'tarief_type', 'status_nominaal'),
         ('nateis', 'tarief_type'),
         ('nateis', 'status_nominaal'),
         ('nateis',),
         ('status_nominaal',),
         (),
     ])
case('real_2', REAL_2,
     aggfunc='count', values='studentnummer', distinct=True,
     columns=['herkomst_nationaliteit', 'type_vooropleiding', 'school_naam'],
     totals=True,
     grouping_sets=[
         ('herkomst_nationaliteit', 'type_vooropleiding', 'school_naam'),
         ('type_vooropleiding', 'school_naam'),
         ('herkomst_nationaliteit',),
         (),
     ])

# order, sample and limit of the aggregated result
case('agg_order_by_totals', PLAIN,               # bare group column: flag + typed column
     aggfunc='count', columns=['faculteit', 'opleiding'], totals=True,
     order_by=['opleiding desc', 'count desc'], n=20)

# known bugs: wrong output until fixed, fixed output after
case('bug01_where_mutated', PLAIN,             # fixed: second render equals the first
     twice=True, aggfunc='count', columns=['faculteit', 'opleiding'], where=["status = 'actief'"])
case('bug02_case_without_name', PLAIN,         # fixed: error
     values=[{'aggfunc': 'count', 'case': "when status = 'actief' then 1"}], columns=['faculteit'])
case('bug03_distinct_without_values', PLAIN,   # fixed: error
     aggfunc='count', distinct=True, columns=['faculteit'])
case('bug03_distinct_outside_agg', PLAIN,      # fixed: select distinct
     where="status = 'actief'", distinct=True)
case('bug04_n_before_aggregation', PLAIN,      # fixed: n result rows
     aggfunc='count', columns=['faculteit'], n=10)
case('bug04_random_before_aggregation', PLAIN, # fixed: n random result rows
     aggfunc='count', columns=['faculteit'], random=True, n=10)
case('bug05_select_ignored', PLAIN,            # fixed: error
     aggfunc='count', columns=['faculteit'], select=['faculteit'])
case('bug05_order_by_ignored', PLAIN,          # fixed: measure first, then the default
     aggfunc='count', columns=['faculteit'], order_by='count desc')
case('bug07_grouping_sets_string', PLAIN,      # fixed: one set (faculteit)
     aggfunc='count', columns=['faculteit', 'opleiding'], totals=True, grouping_sets='faculteit')
case('bug08_columns_only', PLAIN, columns=['faculteit'])                 # fixed: error
case('bug08_columns_with_where', PLAIN,        # fixed: error
     columns=['faculteit'], where="status = 'actief'")
case('bug09_aggfunc_without_values', PLAIN, aggfunc='sum', columns=['faculteit'])   # fixed: error
case('bug11_grouping_sets_without_totals', PLAIN,        # fixed: implies totals
     aggfunc='count', columns=['faculteit', 'opleiding'],
     grouping_sets=[('faculteit', 'opleiding'), ('faculteit',), ()])
case('bug11_cube_totals_without_totals', PLAIN,          # fixed: same for cube_totals
     aggfunc='count', columns=['faculteit', 'opleiding'], cube_totals=True)
case('bug12_random_and_order_by', PLAIN, random=True, order_by='faculteit')   # fixed: error
# fixed: a single mapping or builder as `values`, without call-level
# `aggfunc`, was rejected ("any item in `values` is string"); now rendered.
case('bug14_values_mapping', PLAIN,
     values={'aggfunc': 'sum', 'column': 'bedrag', 'name': 'totaal'}, columns=['faculteit'])
case('bug14_values_builder', PLAIN,
     values=aggspec.sum.column('bedrag').name('totaal'), columns=['faculteit'])
case('bug14_values_case', PLAIN,
     values={'aggfunc': 'count', 'case': "when status = 'actief' then 1", 'name': 'actief'},
     columns=['faculteit'])
case('bug13_template_variable_n', OWN_N, n=5)  # fixed: error
case('bug15_comment_before_select', WITH_CTE_COMMENTED,   # fixed: comment opens cte$
     aggfunc='count', columns=['faculteit'])


# region test
def render(case_: Case) -> str:
    # fresh copy per render: kwargs hold lists the wrapper may mutate (bug 1)
    kwargs = copy.deepcopy(case_.kwargs)
    query = Query.from_text(case_.query)
    try:
        with mock.patch.object(definition, 'AGG_DEFAULTS', DEFAULTS):
            sql = query.render(**kwargs)
            if case_.twice:
                sql = query.render(**kwargs)
    except KeywordError as e:
        # a call that fails is pinned too (without the timestamp of str(e))
        return f'-- KeywordError (keywords: {", ".join(e.keywords)})\n-- {e.message}\n'
    return sql.text


class GoldenAggTest(unittest.TestCase):
    def check(self, name: str) -> None:
        actual = render(CASES[name])
        path = GOLDEN_DIR / f'{name}.sql'
        if UPDATE:
            GOLDEN_DIR.mkdir(parents=True, exist_ok=True)
            if not path.exists() or path.read_text(encoding='utf-8') != actual:
                path.write_text(actual, encoding='utf-8', newline='\n')
            return
        if not path.exists():
            self.fail(f'no reference {path.name}; generate with OQ2_UPDATE_GOLDEN=1')
        expected = path.read_text(encoding='utf-8')
        if actual != expected:
            diff = ''.join(difflib.unified_diff(
                expected.splitlines(keepends=True),
                actual.splitlines(keepends=True),
                fromfile=f'golden/agg/{path.name}',
                tofile='rendered',
            ))
            self.fail(f'{name}: rendered SQL differs from reference\n{diff}')

    def test_no_unused_references(self) -> None:
        if not GOLDEN_DIR.exists():
            self.skipTest('no references yet')
        unused = sorted(p.name for p in GOLDEN_DIR.glob('*.sql') if p.stem not in CASES)
        self.assertEqual(unused, [], 'references without a case: remove them')


def _add_test(name: str) -> None:
    setattr(GoldenAggTest, f'test_{name}', lambda self: self.check(name))


for _name in CASES:
    _add_test(_name)


if __name__ == '__main__':
    unittest.main()
