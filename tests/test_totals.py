import io
import unittest
from contextlib import redirect_stdout

from query.wrap.totals import explain_sets, explain_totals, totals_spec
from tests.test_agg_golden import CASES

ABC = ['a', 'b', 'c']


class TotalsSpecTest(unittest.TestCase):
    def test_no_totals(self) -> None:
        for totals in (None, False):
            with self.subTest(totals=totals):
                self.assertEqual(totals_spec(ABC, totals), [('a', 'b', 'c')])

    def test_shorthands(self) -> None:
        self.assertEqual(totals_spec(ABC, True), [('a', 'b', 'c'), ('a', 'b'), ('a',), ()])
        self.assertEqual(totals_spec(ABC, 'grand'), [('a', 'b', 'c'), ()])
        self.assertEqual(
            totals_spec(ABC, 'cube'),
            [('a', 'b', 'c'), ('a', 'b'), ('a', 'c'), ('b', 'c'), ('a',), ('b',), ('c',), ()])

    def test_real_calls(self) -> None:
        # the sets pinned in the golden cases, written out by hand
        real_1 = CASES['real_1'].kwargs
        self.assertEqual(
            totals_spec(real_1['columns'], totals=['status_nominaal'], subtotal_by=['nateis']),
            real_1['grouping_sets'])
        real_2 = CASES['real_2'].kwargs
        self.assertEqual(
            totals_spec(real_2['columns'], totals=['herkomst_nationaliteit']),
            real_2['grouping_sets'])

    def test_columns_mapping_gives_names(self) -> None:
        columns = {'extract(year from datum)': 'jaar', 'faculteit': None}
        self.assertEqual(totals_spec(columns, True), [('jaar', 'faculteit'), ('jaar',), ()])

    def test_strings_are_one_name(self) -> None:
        self.assertEqual(totals_spec('a', True), [('a',), ()])
        self.assertEqual(totals_spec(ABC, subtotal_by='a'), totals_spec(ABC, subtotal_by=['a']))

    def test_subtotal_level_only_adds_sets(self) -> None:
        without = set(totals_spec(ABC, totals=['c']))
        with_level = set(totals_spec(ABC, totals=['c'], subtotal_by=['a']))
        self.assertEqual(with_level - without, {('a', 'c'), ('a',)})
        self.assertLess(without, with_level)

    def test_errors(self) -> None:
        cases = [
            ({'totals': ['x']}, "totals: 'x' is not in columns"),
            ({'subtotal_by': ['x']}, "subtotal_by: 'x' is not in columns"),
            ({'totals': ['a'], 'subtotal_by': ['a']}, "subtotal_by: 'a' is in totals"),
            ({'subtotal_by': ['c']}, "subtotal_by: 'c' is the lowest level"),
            ({'totals': ['c'], 'subtotal_by': ['b']}, "subtotal_by: 'b' is the lowest level"),
            ({'totals': True, 'subtotal_by': ['a']}, "subtotal_by can't be combined with totals=True"),
            ({'totals': 'c'}, "totals: unknown shorthand 'c'"),
        ]
        for kwargs, message in cases:
            with self.subTest(**kwargs), self.assertRaises(ValueError) as cm:
                totals_spec(ABC, **kwargs)
            self.assertTrue(str(cm.exception).startswith(message), str(cm.exception))

    def test_duplicate_columns(self) -> None:
        with self.assertRaisesRegex(ValueError, 'duplicates'):
            totals_spec(['a', 'a'], True)


class ExplainTest(unittest.TestCase):
    def output(self, func, *args, **kwargs) -> str:
        buffer = io.StringIO()
        with redirect_stdout(buffer):
            func(*args, **kwargs)
        return buffer.getvalue()

    def test_explain_totals(self) -> None:
        text = self.output(
            explain_totals, ['nateis', 'tarief_type', 'status_nominaal'],
            totals=['status_nominaal'], subtotal_by=['nateis'])
        self.assertEqual(text, (
            'nateis  tarief_type  status_nominaal\n'
            '------  -----------  ---------------\n'
            'nateis  tarief_type  status_nominaal   detail\n'
            'nateis  tarief_type  ·                 total over status_nominaal\n'
            'nateis  ·            status_nominaal   total over tarief_type\n'
            'nateis  ·            ·                 total over tarief_type, status_nominaal\n'
            '·       ·            status_nominaal   total over nateis, tarief_type\n'
            '·       ·            ·                 grand total\n'))

    def test_explain_sets_orders_like_the_spec(self) -> None:
        sets = [(), 'a', ('a', 'b')]
        self.assertEqual(self.output(explain_sets, ['a', 'b'], sets),
                         self.output(explain_totals, ['a', 'b'], True))

    def test_explain_sets_unknown_column(self) -> None:
        with self.assertRaisesRegex(ValueError, "'x' is not in columns"):
            explain_sets(['a', 'b'], [('a', 'x')])


if __name__ == '__main__':
    unittest.main()
