import unittest
from dataclasses import fields
from typing import Literal

from query.wrap import keywords
from query.wrap.dialect import ORACLE
from query.errors import InvalidKeyword
from query.wrap.keywords import AGG_ONLY, NAMES, TRIGGERS, WrapKeywords, docstring, type_text
from query.wrap.plan import GroupColumn, Measure, group_names


class WrapKeywordsTest(unittest.TestCase):
    def test_from_kwargs_ignores_other_names(self) -> None:
        kw = WrapKeywords.from_kwargs({'where': 'a = 1', 'collegejaar': 2024, 'n': 5})
        self.assertEqual((kw.where, kw.n, kw.aggfunc), ('a = 1', 5, None))

    def test_every_field_has_section_and_doc(self) -> None:
        for f in fields(WrapKeywords):
            with self.subTest(keyword=f.name):
                self.assertIn(f.metadata['section'], {'CTE', 'AGG'})
                self.assertTrue(f.metadata['doc'])

    def test_shared_settings(self) -> None:
        self.assertEqual(
            set(NAMES) - set(TRIGGERS),
            {'label_na', 'label_totals', 'label_val', 'listagg_sep', 'listagg_overflow'})

    def test_agg_only(self) -> None:
        self.assertEqual(
            set(AGG_ONLY),
            {'columns', 'having', 'keep_na', 'totals', 'grouping_sets', 'cube_totals'})

    def test_docstring_lists_every_keyword(self) -> None:
        text = docstring()
        for name in NAMES:
            with self.subTest(keyword=name):
                self.assertIn(f'- {name} (', text)

    def test_docstring_uses_config_defaults(self) -> None:
        self.assertIn("Default 'x'.", docstring({'label_na': 'x'}))

    def test_type_text(self) -> None:
        self.assertEqual(type_text(str | list[str] | None), 'str | list[str]')
        self.assertEqual(type_text(dict[str, str | None] | None), 'dict[str, str | None]')
        self.assertEqual(type_text(bool), 'bool')
        self.assertEqual(type_text(bool | Literal['x', 'y'] | None), "bool | 'x' | 'y'")


class PlanTest(unittest.TestCase):
    def test_plain(self) -> None:
        plan = WrapKeywords(where='a = 1', select={'a': 'x', 'b': None}, n=3).normalise()
        self.assertEqual((plan.source, plan.where, plan.select, plan.n), ('cte$', ('a = 1',), ('a x', 'b'), 3))
        self.assertIsNone(plan.agg)

    def test_agg_not_null_and_sets(self) -> None:
        plan = WrapKeywords(aggfunc='count', columns='a', totals=True).normalise()
        self.assertEqual(plan.where, ('a is not null',))
        self.assertEqual(plan.agg.grouping_sets, (('a',), ()))
        self.assertEqual(plan.order_by, ('agg$.a$group', 'agg$.a'))

    def test_totals_forms(self) -> None:
        base = {'aggfunc': 'count', 'columns': ['a', 'b']}
        cases = [
            ({}, False, False, None),
            ({'totals': False}, False, False, None),
            ({'totals': True}, True, False, (('a', 'b'), ('a',), ())),
            ({'totals': 'cube'}, True, True, None),
            ({'cube_totals': True}, True, True, None),
            ({'totals': True, 'cube_totals': True}, True, True, None),
            ({'totals': 'cube', 'cube_totals': True}, True, True, None),
            ({'totals': 'grand'}, True, False, (('a', 'b'), ())),
            ({'grouping_sets': [('a',), ()]}, True, False, (('a',), ())),
            # names in sets match case-insensitively and render as the group expression
            ({'totals': True, 'grouping_sets': ['A', ()]}, True, False, (('a',), ())),
        ]
        for kwargs, totals, cube, sets in cases:
            with self.subTest(**kwargs):
                agg = WrapKeywords(**base, **kwargs).normalise().agg
                self.assertEqual(agg.totals, totals)
                self.assertEqual(agg.labelled, totals)
                self.assertEqual(agg.cube, cube)
                self.assertEqual(agg.grouping_sets, sets)

    def test_totals_order(self) -> None:
        # every form of totals sorts total rows last
        for kwargs in ({'totals': 'grand'}, {'grouping_sets': ['a', ()]}, {'cube_totals': True}):
            with self.subTest(**kwargs):
                plan = WrapKeywords(aggfunc='count', columns='a', **kwargs).normalise()
                self.assertEqual(plan.order_by, ('agg$.a$group', 'agg$.a'))

    def test_totals_errors(self) -> None:
        base = {'aggfunc': 'count', 'columns': 'a'}
        cases = [
            ({'totals': 'rollup'}, ('totals',)),
            ({'totals': ['a']}, ('totals',)),
            ({'totals': False, 'grouping_sets': ['a']}, ('totals', 'grouping_sets')),
            ({'totals': False, 'cube_totals': True}, ('totals', 'cube_totals')),
            ({'totals': 'grand', 'cube_totals': True}, ('totals', 'cube_totals')),
            ({'totals': 'cube', 'grouping_sets': ['a']}, ('totals', 'grouping_sets')),
            ({'totals': 'grand', 'grouping_sets': ['a']}, ('totals', 'grouping_sets')),
            ({'cube_totals': True, 'grouping_sets': ['a']}, ('cube_totals', 'grouping_sets')),
            ({'grouping_sets': [('a', 'b')]}, ('grouping_sets', 'columns')),
        ]
        for kwargs, keywords in cases:
            with self.subTest(**kwargs), self.assertRaises(InvalidKeyword) as cm:
                WrapKeywords(**base, **kwargs).normalise()
            self.assertEqual(cm.exception.keywords, keywords)

    def test_cube(self) -> None:
        agg = WrapKeywords(aggfunc='count', columns=['a', 'b'], totals=True, cube_totals=True).normalise().agg
        self.assertTrue(agg.cube)
        self.assertIsNone(agg.grouping_sets)


class DialectTest(unittest.TestCase):
    def test_measure(self) -> None:
        self.assertEqual(ORACLE.measure(Measure('count', None, 'count')), 'count(*) count')
        self.assertEqual(ORACLE.measure(Measure('count', 'x', 'n', True)), 'count(distinct x) n')
        self.assertEqual(ORACLE.measure(Measure('count', 'x', None)), 'count(x)')

    def test_listagg(self) -> None:
        m = Measure('listagg', 'x', 'x', sep=', ', order_by=('x',), overflow='error')
        self.assertEqual(ORACLE.measure(m), "listagg(x, ', ') within group (order by x) x")
        m = Measure('LISTAGG', 'x', 'x', True, sep="'", order_by=('y', 'z desc'), overflow='truncate')
        self.assertEqual(
            ORACLE.measure(m),
            "LISTAGG(distinct x, '''' on overflow truncate) within group (order by y, z desc) x")
        m = Measure('listagg', 'x', 'x', sep='', order_by=('x',), overflow='truncate')
        self.assertEqual(
            ORACLE.measure(m), 'listagg(x on overflow truncate) within group (order by x) x')

    def test_fragments(self) -> None:
        self.assertEqual(ORACLE.random_order(), 'dbms_random.value')
        self.assertEqual(ORACLE.limit(10), 'fetch first 10 rows only')
        self.assertEqual(ORACLE.to_text('a'), 'to_char(a)')



class ColumnsMappingTest(unittest.TestCase):
    COLUMNS = {'extract(year from datum)': 'jaar', 'faculteit': 'fac', 'opleiding': None}

    def test_expressions_and_names(self) -> None:
        plan = WrapKeywords(aggfunc='count', columns=self.COLUMNS).normalise()
        self.assertEqual(plan.agg.columns, (
            GroupColumn('extract(year from datum)', 'jaar'),
            GroupColumn('faculteit', 'fac'),
            GroupColumn('opleiding', 'opleiding'),
        ))
        self.assertEqual(
            [c.select for c in plan.agg.columns],
            ['extract(year from datum) jaar', 'faculteit fac', 'opleiding'])
        self.assertEqual(plan.where, (
            'extract(year from datum) is not null', 'faculteit is not null', 'opleiding is not null'))
        self.assertEqual(plan.order_by, ('agg$.jaar', 'agg$.fac', 'agg$.opleiding'))

    def test_later_keywords_use_names(self) -> None:
        plan = WrapKeywords(
            aggfunc='count', columns=self.COLUMNS,
            grouping_sets=[('JAAR', 'fac'), 'jaar', ()], order_by='fac desc',
        ).normalise()
        self.assertEqual(plan.agg.grouping_sets, (
            ('extract(year from datum)', 'faculteit'), ('extract(year from datum)',), ()))
        self.assertEqual(plan.order_by[:2], ('agg$.fac$group', 'agg$.fac desc'))
        plan = WrapKeywords(aggfunc='count', columns=self.COLUMNS, totals=True).normalise()
        self.assertEqual(plan.agg.grouping_sets[1], ('extract(year from datum)', 'faculteit'))

    def test_errors(self) -> None:
        for columns in (
            {'extract(year from datum)': None},     # an expression needs a name
            ['upper(faculteit)'],                   # same in a list
            {'faculteit': '"Fac"'},                 # not a plain name
            {'faculteit': 'opleiding', 'opleiding': None},
            ['a', 'A'],
        ):
            with self.subTest(columns=columns), self.assertRaises(InvalidKeyword) as cm:
                WrapKeywords(aggfunc='count', columns=columns).normalise()
            self.assertEqual(cm.exception.keywords, ('columns',))
        with self.assertRaises(InvalidKeyword) as cm:
            WrapKeywords(aggfunc='count', columns=self.COLUMNS, grouping_sets=['faculteit']).normalise()
        self.assertEqual(cm.exception.keywords, ('grouping_sets', 'columns'))

    def test_group_names(self) -> None:
        self.assertIsNone(group_names(None))
        self.assertEqual(group_names('a'), 'a')
        self.assertEqual(group_names(['a', 'b']), ['a', 'b'])
        self.assertEqual(group_names(self.COLUMNS), ['jaar', 'fac', 'opleiding'])


class ListaggTest(unittest.TestCase):
    def measures(self, values, **kwargs):
        return WrapKeywords(values=values, **kwargs).normalise().agg.measures

    def test_call_level_and_config(self) -> None:
        (m,) = self.measures('x', aggfunc='listagg', listagg_sep=';')
        self.assertEqual((m.sep, m.order_by, m.overflow), (';', ('x',), 'error'))
        (m,) = self.measures('x', aggfunc='listagg')       # field defaults
        self.assertEqual((m.sep, m.overflow), (', ', 'error'))

    def test_measure_overrides_call_level(self) -> None:
        item = {'aggfunc': 'listagg', 'column': 'x', 'sep': '', 'order_by': ['y', 'z'],
                'overflow': 'truncate'}
        (m,) = self.measures(item, listagg_sep=';', listagg_overflow='error')
        self.assertEqual((m.sep, m.order_by, m.overflow), ('', ('y', 'z'), 'truncate'))
        (m,) = self.measures({**item, 'sep': None, 'order_by': None}, listagg_sep=';')
        self.assertEqual((m.sep, m.order_by), (';', ('x',)))

    def test_other_functions_get_no_options(self) -> None:
        (m,) = self.measures('x', aggfunc='count', listagg_sep=';')
        self.assertEqual((m.sep, m.order_by, m.overflow), (None, (), None))

    def test_errors(self) -> None:
        for kwargs, keywords in (
            ({'values': {'aggfunc': 'count', 'column': 'x', 'sep': ';'}}, ('values',)),
            ({'values': {'aggfunc': 'listagg', 'column': 'x', 'overflow': 'cut'}}, ('values',)),
            ({'values': {'aggfunc': 'listagg', 'column': 'x', 'sep': 1}}, ('values',)),
            ({'values': 'x', 'aggfunc': 'listagg', 'listagg_overflow': 'cut'}, ('listagg_overflow',)),
            ({'values': 'x', 'aggfunc': 'listagg', 'listagg_sep': None}, ('listagg_sep',)),
        ):
            with self.subTest(**kwargs), self.assertRaises(InvalidKeyword) as cm:
                WrapKeywords(**kwargs).normalise()
            self.assertEqual(cm.exception.keywords, keywords)


class AggOrderByTest(unittest.TestCase):
    def order(self, **kwargs) -> tuple[str, ...]:
        return WrapKeywords(aggfunc='count', **kwargs).normalise().order_by

    def test_bare_group_column_becomes_flag_and_typed_column(self) -> None:
        self.assertEqual(
            self.order(columns=['a', 'b'], totals=True, order_by='B desc'),
            ('agg$.b$group', 'agg$.b desc', 'agg$.a$group', 'agg$.a', 'agg$.b$group', 'agg$.b'))

    def test_other_items_unchanged(self) -> None:
        self.assertEqual(
            self.order(columns='a', order_by=['count desc', 'a nulls first']),
            ('count desc', 'a nulls first', 'agg$.a'))

    def test_random_drops_the_order(self) -> None:
        self.assertEqual(self.order(columns='a', random=True), ())


class ExclusionTest(unittest.TestCase):
    def test_agg_keywords_without_aggregation(self) -> None:
        values = {'columns': 'a', 'totals': True, 'having': 'x > 1',
                  'grouping_sets': ['a'], 'cube_totals': True, 'keep_na': True}
        for kwargs in ({name: values[name]} for name in AGG_ONLY):
            with self.subTest(**kwargs), self.assertRaises(InvalidKeyword) as cm:
                WrapKeywords(**kwargs).normalise()
            self.assertEqual(cm.exception.keywords, (*kwargs, 'aggfunc', 'values'))

    def test_labels_without_aggregation_are_fine(self) -> None:
        plan = WrapKeywords(label_na='x', label_totals='y', label_val='z', n=1).normalise()
        self.assertIsNone(plan.agg)

    def test_distinct_when_aggregating_needs_values(self) -> None:
        with self.assertRaises(InvalidKeyword) as cm:
            WrapKeywords(aggfunc='count', distinct=True).normalise()
        self.assertEqual(cm.exception.keywords, ('distinct', 'values'))

    def test_distinct_without_aggregation(self) -> None:
        self.assertTrue(WrapKeywords(distinct=True).normalise().distinct)
        self.assertFalse(WrapKeywords(aggfunc='count', values='a', distinct=True).normalise().distinct)

    def test_call_distinct_applies_to_measures_without_own(self) -> None:
        values = [
            'a',
            {'aggfunc': 'count', 'column': 'b'},
            {'aggfunc': 'count', 'column': 'c', 'distinct': None},
            {'aggfunc': 'count', 'column': 'd', 'distinct': False},
            {'aggfunc': 'count', 'column': 'e', 'distinct': True},
        ]
        plan = WrapKeywords(aggfunc='count', values=values, distinct=True).normalise()
        self.assertEqual([m.distinct for m in plan.agg.measures], [True, True, True, False, True])
        plan = WrapKeywords(aggfunc='count', values=values).normalise()
        self.assertEqual([m.distinct for m in plan.agg.measures], [False, False, False, False, True])

    def test_call_distinct_without_effect(self) -> None:
        for values in (
            {'aggfunc': 'count', 'column': 'a', 'distinct': False},
            [{'aggfunc': 'count', 'column': 'a', 'distinct': True},
             {'aggfunc': 'sum', 'column': 'b', 'distinct': False}],
        ):
            with self.subTest(values=values), self.assertRaises(InvalidKeyword) as cm:
                WrapKeywords(values=values, distinct=True).normalise()
            self.assertEqual(cm.exception.keywords, ('distinct', 'values'))

    def test_random_and_order_by(self) -> None:
        for kwargs in ({}, {'aggfunc': 'count'}):
            with self.subTest(**kwargs), self.assertRaises(InvalidKeyword) as cm:
                WrapKeywords(random=True, order_by='a', **kwargs).normalise()
            self.assertEqual(cm.exception.keywords, ('random', 'order_by'))

    def test_select_when_aggregating(self) -> None:
        with self.assertRaises(InvalidKeyword) as cm:
            WrapKeywords(aggfunc='count', select='a').normalise()
        self.assertEqual(cm.exception.keywords, ('select',))


if __name__ == '__main__':
    unittest.main()
