import unittest
from datetime import date, datetime

from query.params.types import is_list_type, matches


class MatchesTest(unittest.TestCase):
    def check(self, type_str: str, good: list, bad: list) -> None:
        for value in good:
            with self.subTest(type=type_str, value=value):
                self.assertIs(matches(value, type_str), True)
        for value in bad:
            with self.subTest(type=type_str, value=value):
                self.assertIs(matches(value, type_str), False)

    def test_scalars(self) -> None:
        self.check('int', [0, 2024], [True, 1.0, '1'])
        self.check('float', [1.5, 1], [True, '1.5'])
        self.check('str', ['', 'B'], [1, None])
        self.check('bool', [True, False], [0, 'true'])

    def test_date(self) -> None:
        self.check('date', [date(2024, 10, 1), '2024-10-01'],
                   [datetime(2024, 10, 1), '2024-13-01', '20241001', '2024-10-01T00:00', 2024])

    def test_list(self) -> None:
        self.check('list[str]', [[], ['B', 'M'], ('B',)], ['B', ['B', 1], {'B': 1}])
        self.check('list[list[int]]', [[[1], []]], [[1]])

    def test_dict(self) -> None:
        self.check('dict[str, int]', [{}, {'a': 1}], [{'a': '1'}, {1: 1}, [('a', 1)]])

    def test_union(self) -> None:
        self.check('int|str', [1, 'a'], [1.5, True])
        self.check('list[int|str]', [[1, 'a']], [[1.5]])
        self.check('list[int] | int', [[1], 1], ['1'])

    def test_outside_vocabulary_not_validated(self) -> None:
        for type_str in ['Decimal', 'int|Decimal', 'list[', 'list[int', 'dict[int, str]',
                         'list', 'tuple[int]', '', 'int]']:
            with self.subTest(type=type_str):
                self.assertIsNone(matches(1, type_str))

    def test_is_list_type(self) -> None:
        self.assertTrue(is_list_type('list[str]'))
        for type_str in ['str', 'list[str]|str', 'Decimal', None]:
            with self.subTest(type=type_str):
                self.assertFalse(is_list_type(type_str))


if __name__ == '__main__':
    unittest.main()
