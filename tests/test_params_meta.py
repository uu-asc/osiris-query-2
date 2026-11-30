import unittest
from datetime import date

from query.definition import Query, get_environment
from query.params.meta import DeclaredParam, Issue, QueryMeta, in_choices, read_meta


BLOCK = '''{# meta
connection = "osiris"
description = """
Instroom per collegejaar.
Draai na 1 oktober."""

[info]
category = "instroom"
anything = [1, 2]

[parameters.collegejaar]
type = "int"
description = "Collegejaar, e.g. 2024"

[parameters.fase]
type = "list[str]"
choices = ["B", "M", "PM"]
optional = true

[parameters.modus]
type = "str"
choices = ["instroom", "doorstroom"]
default = "instroom"

[parameters.peildatum]
type = "date"
default = 2024-10-01

[parameters.bare]
#}
select a
from t
'''


def codes(issues: list[Issue]) -> list[tuple[str, str | None]]:
    return [(i.code, i.param) for i in issues]


class ReadMetaTest(unittest.TestCase):
    def test_full_block(self) -> None:
        meta, issues = read_meta(BLOCK)
        self.assertEqual(issues, [])
        self.assertEqual(meta.connection, 'osiris')
        self.assertEqual(meta.description, 'Instroom per collegejaar.\nDraai na 1 oktober.')
        self.assertEqual(meta.info, {'category': 'instroom', 'anything': [1, 2]})
        self.assertEqual(list(meta.parameters), ['collegejaar', 'fase', 'modus', 'peildatum', 'bare'])
        self.assertEqual(meta.parameters['fase'], DeclaredParam(
            'fase', type='list[str]', optional=True, choices=('B', 'M', 'PM'),
        ))
        self.assertEqual(meta.parameters['modus'].default, 'instroom')
        self.assertEqual(meta.parameters['peildatum'].default, date(2024, 10, 1))
        self.assertEqual(meta.parameters['bare'], DeclaredParam('bare'))

    def test_inline_tables(self) -> None:
        meta, issues = read_meta('{# meta\n[parameters]\nx = { type = "int" }\n#}')
        self.assertEqual((issues, meta.parameters), ([], {'x': DeclaredParam('x', type='int')}))

    def test_no_block(self) -> None:
        for text in ['select 1', '{# Instroom, zie dashboard X #}\nselect 1',
                     '{# metadata = 1 #}', '{# meta-data #}', '']:
            with self.subTest(text=text):
                self.assertEqual(read_meta(text), (None, []))

    def test_empty_block(self) -> None:
        self.assertEqual(read_meta('{# meta #}select 1'), (QueryMeta(None, None, {}, {}), []))

    def test_whitespace_and_whitespace_control(self) -> None:
        for text in ['\n  {# meta\nconnection = "osiris"\n#}', '{#- meta\nconnection = "osiris"\n-#}',
                     '{#meta connection = "osiris"#}']:
            with self.subTest(text=text):
                meta, issues = read_meta(text)
                self.assertEqual((meta.connection, issues), ('osiris', []))

    def test_misplaced(self) -> None:
        meta, issues = read_meta('{# Instroom #}\n{# meta\nconnection = "osiris"\n#}')
        self.assertIsNone(meta)
        self.assertEqual(codes(issues), [('misplaced_meta', None)])
        self.assertEqual(issues[0].level, 'error')
        self.assertIn('line 2', issues[0].message)

    def test_second_block(self) -> None:
        meta, issues = read_meta('{# meta #}\nselect 1\n{# meta #}')
        self.assertIsNotNone(meta)
        self.assertEqual(codes(issues), [('misplaced_meta', None)])

    def test_unterminated_block_left_to_jinja(self) -> None:
        self.assertEqual(read_meta('{# meta\nconnection = "osiris"\nselect 1'), (None, []))

    def test_invalid_toml(self) -> None:
        meta, issues = read_meta('{# meta\nconnection = osiris\n#}')
        self.assertIsNone(meta)
        self.assertEqual(codes(issues), [('invalid_toml', None)])
        self.assertEqual(issues[0].level, 'error')
        self.assertIn('line 2', issues[0].message)

    def test_unknown_fields(self) -> None:
        meta, issues = read_meta('{# meta\nauthor = "x"\n[parameters.a]\noptinal = true\n#}')
        self.assertEqual(codes(issues), [('unknown_field', None), ('unknown_field', 'a')])
        self.assertEqual({i.level for i in issues}, {'warning'})
        self.assertEqual(meta.parameters['a'], DeclaredParam('a'))

    def test_invalid_fields_left_out(self) -> None:
        text = '''{# meta
connection = 1
info = "x"
[parameters.a]
optional = "yes"
choices = "B"
type = "str"
[parameters]
b = 5
#}'''
        meta, issues = read_meta(text)
        self.assertEqual(codes(issues), [
            ('invalid_field', None), ('invalid_field', None),
            ('invalid_field', 'a'), ('invalid_field', 'a'), ('invalid_field', 'b'),
        ])
        self.assertEqual({i.level for i in issues}, {'error'})
        self.assertIn('must be true or false, got a string', issues[2].message)
        self.assertEqual((meta.connection, meta.info), (None, {}))
        self.assertEqual(meta.parameters, {'a': DeclaredParam('a', type='str')})

    def test_parameters_not_a_table(self) -> None:
        meta, issues = read_meta('{# meta\nparameters = 1\n#}')
        self.assertEqual((codes(issues), meta.parameters), ([('invalid_field', None)], {}))

    def test_invalid_default(self) -> None:
        cases = {
            'type = "int"\ndefault = "2024"': 1,
            'type = "int"\ndefault = true': 1,
            'choices = ["a", "b"]\ndefault = "c"': 1,
            'type = "int"\nchoices = [1, 2]\ndefault = "c"': 2,
            'type = "list[str]"\nchoices = ["B", "M"]\ndefault = ["B", "X"]': 1,
            'type = "date"\ndefault = "2024-13-01"': 1,
        }
        for body, n in cases.items():
            with self.subTest(body=body):
                meta, issues = read_meta(f'{{# meta\n[parameters.a]\n{body}\n#}}')
                self.assertEqual(codes(issues), [('invalid_default', 'a')] * n)
                self.assertEqual(issues[0].level, 'error')

    def test_valid_defaults(self) -> None:
        for body in ['type = "float"\ndefault = 1',
                     'type = "list[str]"\nchoices = ["B", "M"]\ndefault = ["B", "M"]',
                     'type = "date"\ndefault = "2024-10-01"',
                     'type = "Decimal"\ndefault = "x"',
                     'default = ""']:
            with self.subTest(body=body):
                self.assertEqual(read_meta(f'{{# meta\n[parameters.a]\n{body}\n#}}')[1], [])

    def test_in_choices(self) -> None:
        self.assertTrue(in_choices(['B'], ('B', 'M'), 'list[str]'))
        self.assertFalse(in_choices(['B'], ('B', 'M'), None))
        self.assertTrue(in_choices('B', ('B', 'M'), 'list[str]'))


class QueryMetaTest(unittest.TestCase):
    def setUp(self) -> None:
        self.env = get_environment(paths=[])

    def test_meta(self) -> None:
        query = Query.from_text(BLOCK, env=self.env)
        self.assertEqual(query.meta.connection, 'osiris')
        self.assertIs(query.meta, query.meta)       # read once
        self.assertIsNone(Query.from_text('select 1', env=self.env).meta)
        self.assertIsNone(Query.from_text('{# meta\nconnection = osiris\n#}', env=self.env).meta)

    def test_meta_doesnt_affect_equality_or_repr(self) -> None:
        query = Query.from_text(BLOCK, env=self.env)
        query.meta
        self.assertEqual(query, Query.from_text(BLOCK, env=self.env))
        self.assertNotIn('meta=', repr(query))

    def test_block_not_rendered(self) -> None:
        sql = Query.from_text(BLOCK, env=self.env).render(collegejaar=2024, bare=1)
        self.assertEqual(sql.text, 'select a\nfrom t')   # Jinja drops the final newline

    def test_block_variables_not_params(self) -> None:
        self.assertEqual(Query.from_text(BLOCK, env=self.env).params(), set())


if __name__ == '__main__':
    unittest.main()
