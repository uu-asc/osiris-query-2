import unittest
from dataclasses import fields

from query import keywords
from query.dialect import ORACLE
from query.errors import InvalidKeyword
from query.keywords import AGG_KEYWORDS, NAMES, UTIL_KEYWORDS, WrapKeywords, docstring, type_text
from query.plan import Measure


class WrapKeywordsTest(unittest.TestCase):
    def test_from_kwargs_ignores_other_names(self) -> None:
        kw = WrapKeywords.from_kwargs({'where': 'a = 1', 'collegejaar': 2024, 'n': 5})
        self.assertEqual((kw.where, kw.n, kw.aggfunc), ('a = 1', 5, None))

    def test_every_field_has_section_and_doc(self) -> None:
        for f in fields(WrapKeywords):
            with self.subTest(keyword=f.name):
                self.assertIn(f.metadata['section'], {'CTE', 'AGG'})
                self.assertTrue(f.metadata['doc'])

    def test_lists_partition_the_fields(self) -> None:
        self.assertEqual(set(UTIL_KEYWORDS) | set(AGG_KEYWORDS), set(NAMES))
        self.assertEqual(set(UTIL_KEYWORDS) & set(AGG_KEYWORDS), set())

    def test_wrap_triggers_as_before_bug_8(self) -> None:
        # pinned until the fix of bug 8, which makes every keyword a trigger
        self.assertEqual(
            UTIL_KEYWORDS,
            ['select', 'where', 'order_by', 'n', 'random', 'cte', 'aggfunc', 'values'],
        )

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

    def test_cube(self) -> None:
        agg = WrapKeywords(aggfunc='count', columns=['a', 'b'], totals=True, cube_totals=True).normalise().agg
        self.assertTrue(agg.cube)
        self.assertIsNone(agg.grouping_sets)


class DialectTest(unittest.TestCase):
    def test_measure(self) -> None:
        self.assertEqual(ORACLE.measure(Measure('count', None, 'count')), 'count(*) count')
        self.assertEqual(ORACLE.measure(Measure('count', 'x', 'n', True)), 'count(distinct x) n')
        self.assertEqual(ORACLE.measure(Measure('count', 'x', None)), 'count(x)')

    def test_fragments(self) -> None:
        self.assertEqual(ORACLE.random_order(), 'dbms_random.value')
        self.assertEqual(ORACLE.limit(10), 'fetch first 10 rows only')
        self.assertEqual(ORACLE.to_text('a'), 'to_char(a)')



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
