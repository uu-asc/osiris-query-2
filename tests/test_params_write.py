import tempfile
import unittest
import warnings
from pathlib import Path

from query.definition import Query, get_environment
from query.errors import ParamError, ParamWarning, TemplateError
from query.params.meta import DeclaredParam, meta_span, read_meta
from query.params.write import _is_owned, add_meta, update_meta


TEMPLATE = """select {{ collegejaar }}
{% if fase %}{{ fase | join(',') }}{% endif %}
{% if modus == 'a' %}{% elif modus == 'b' %}{% endif %}{{ modus | default('a') }}
{% if enrollment_only %}{% endif %}
"""

GENERATED = """{# meta
connection = "osiris"

[parameters.collegejaar]
# optional = false

[parameters.fase]
# inferred: list
# optional = true

[parameters.modus]
# choices = ["a", "b"]
# default = "a"

[parameters.enrollment_only]
# type = "bool"
# optional = true
#}
""" + TEMPLATE


def block(text: str) -> str:
    start, end = meta_span(text)
    return text[start:end]


class NewBlockTest(unittest.TestCase):
    def test_generated(self) -> None:
        self.assertEqual(update_meta(TEMPLATE, connection='osiris'), GENERATED)

    def test_declares_nothing(self) -> None:
        meta, issues = read_meta(update_meta(TEMPLATE, connection='osiris'))
        self.assertEqual(issues, [])
        self.assertEqual(meta.connection, 'osiris')
        self.assertTrue(all(p == DeclaredParam(p.name) for p in meta.parameters.values()))

    def test_effective_values_unchanged(self) -> None:
        # The commented values are the effective ones: a generated block changes no effective value.
        before = Query.from_text(TEMPLATE)
        after = Query.from_text(update_meta(TEMPLATE, connection='osiris'))
        self.assertEqual([i.code for i in after.check({'collegejaar': 1}) if i.level == 'error'], [])
        # A required variable not passed is now caught before render (ParamError), not at render.
        self.assertEqual(
            [(i.code, i.param) for i in after.check({}) if i.level == 'error'],
            [('missing_required', 'collegejaar')],
        )
        resolved = {n: (p.kind, p.optional, p.default, p.choices) for n, p in after.resolve().items()}
        self.assertEqual(resolved, {n: (p.kind, p.optional, p.default, p.choices) for n, p in before.resolve().items()})

    def test_idempotent(self) -> None:
        once = update_meta(TEMPLATE, connection='osiris')
        self.assertEqual(update_meta(once, connection='osiris'), once)

    def test_without_connection(self) -> None:
        self.assertNotIn('connection', update_meta('select {{ x }}\n'))

    def test_no_variables(self) -> None:
        self.assertEqual(update_meta('select 1\n', connection='osiris'), '{# meta\nconnection = "osiris"\n#}\nselect 1\n')

    def test_leading_whitespace_kept(self) -> None:
        self.assertTrue(update_meta('\n\nselect {{ x }}\n').endswith('#}\n\n\nselect {{ x }}\n'))

    def test_renders(self) -> None:
        sql = Query.from_text(update_meta(TEMPLATE, connection='osiris')).render(collegejaar=1)
        self.assertTrue(sql.text.startswith('select 1'))


class UncommentTest(unittest.TestCase):
    def test_uncommented_line_declares_the_value(self) -> None:
        text = update_meta(TEMPLATE).replace('# choices = ["a", "b"]', 'choices = ["a", "b"]')
        meta = Query.from_text(text).meta
        self.assertEqual(meta.parameters['modus'].choices, ('a', 'b'))
        self.assertNotIn('# choices', update_meta(text))      # no commented twin
        self.assertIn('\nchoices = ["a", "b"]\n# default = "a"\n', update_meta(text))

    def test_declared_default_suppresses_optional(self) -> None:
        text = '{# meta\n[parameters.x]\ndefault = 1\n#}\n{% if x %}{{ x }}{% endif %}\n'
        self.assertEqual(block(update_meta(text)), '\n[parameters.x]\ndefault = 1\n')

    def test_declared_optional_suppresses_optional(self) -> None:
        text = '{# meta\n[parameters.x]\noptional = true\n#}\n{{ x }}\n'
        self.assertEqual(block(update_meta(text)), '\n[parameters.x]\noptional = true\n')

    def test_declared_type_suppresses_bool(self) -> None:
        text = '{# meta\n[parameters.x]\ntype = "int"\n#}\n{% if x %}{% endif %}\n'
        self.assertEqual(block(update_meta(text)), '\n[parameters.x]\ntype = "int"\n# optional = true\n')


class ExistingBlockTest(unittest.TestCase):
    def test_user_content_kept(self) -> None:
        text = '''{#- meta
description = """
Eerste regel.



Na drie lege regels."""
weird = 1

[info]
category = "instroom"   # note

[parameters.x]
type = "str"   # mine
# my own note
# default = 3 was too slow
# optional = true
-#}
select {{ x }}
'''
        result = update_meta(text, connection='osiris')
        self.assertTrue(result.startswith('{#- meta\n'))
        self.assertIn('-#}\nselect {{ x }}\n', result)
        self.assertIn('Eerste regel.\n\n\n\nNa drie lege regels."""', result)
        self.assertIn('weird = 1', result)
        self.assertIn('category = "instroom"   # note', result)
        self.assertIn(
            '[parameters.x]\ntype = "str"   # mine\n# my own note\n# default = 3 was too slow\n# optional = false\n',
            result,
        )
        self.assertEqual(Query.from_text(result).meta.connection, 'osiris')

    def test_connection_not_overwritten(self) -> None:
        text = '{# meta\nconnection = "isis"\n#}\nselect 1\n'
        self.assertEqual(update_meta(text, connection='osiris'), text)

    def test_empty_block(self) -> None:
        self.assertEqual(
            update_meta('{# meta #}\nselect {{ x }}\n'),
            '{# meta\n[parameters.x]\n# optional = false\n#}\nselect {{ x }}\n',
        )

    def test_new_variables_appended(self) -> None:
        text = '{# meta\n[parameters.b]\ntype = "int"\n#}\n{{ a }}{{ b }}{{ c }}\n'
        self.assertEqual(
            block(update_meta(text)),
            '\n[parameters.b]\ntype = "int"\n# optional = false\n\n'
            '[parameters.a]\n# optional = false\n\n'
            '[parameters.c]\n# optional = false\n',
        )

    def test_unused(self) -> None:
        text = (
            '{# meta\n'
            '[parameters.declared]\ntype = "int"\n# optional = false\n\n'
            '[parameters.noted]\n# keep this\n# optional = false\n\n'
            '[parameters.bare]\n# optional = false\n\n'
            '[parameters.x]\n'
            '#}\nselect {{ x }}\n'
        )
        self.assertEqual(
            block(update_meta(text)),
            '\n[parameters.declared]\ntype = "int"\n# unused\n\n'
            '[parameters.noted]\n# keep this\n# unused\n\n'
            '[parameters.x]\n# optional = false\n',
        )

    def test_unused_comes_back(self) -> None:
        text = '{# meta\n[parameters.x]\ntype = "int"\n# unused\n#}\nselect {{ x }}\n'
        self.assertEqual(block(update_meta(text)), '\n[parameters.x]\ntype = "int"\n# optional = false\n')

    def test_inline_table_left_alone(self) -> None:
        text = '{# meta\n[parameters]\nx = { type = "int" }\n#}\nselect {{ x }}{{ y }}\n'
        result = update_meta(text)
        self.assertIn('x = { type = "int" }', result)
        self.assertEqual(Query.from_text(result).meta.parameters['x'], DeclaredParam('x', type='int'))
        self.assertIn('[parameters.y]\n# optional = false', result)

    def test_invalid_toml(self) -> None:
        with self.assertRaises(ParamError) as cm:
            update_meta('{# meta\nconnection = \n#}\nselect 1\n')
        self.assertEqual([i.code for i in cm.exception.issues], ['invalid_toml'])

    def test_misplaced(self) -> None:
        with self.assertRaises(ParamError) as cm:
            update_meta('select 1\n{# meta #}\n')
        self.assertEqual([i.code for i in cm.exception.issues], ['misplaced_meta'])

    def test_syntax_error(self) -> None:
        with self.assertRaises(TemplateError):
            update_meta('select\n{% if %}\n')

    def test_other_block_issues_dont_block(self) -> None:
        text = '{# meta\nconection = "x"\n[parameters.x]\noptional = "yes"\n#}\nselect {{ x }}\n'
        result = update_meta(text)
        self.assertIn('conection = "x"', result)
        self.assertIn('optional = "yes"\n# optional = false', result)


class NotesTest(unittest.TestCase):
    def setUp(self) -> None:
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        root = Path(tmp.name)
        (root / 'inc').mkdir()
        (root / 'inc' / 'f.sql').write_text('and a = {{ x }}\n', encoding='utf-8')
        self.env = get_environment(paths=root)

    def test_from_included_template(self) -> None:
        result = update_meta("select 1 {% include 'inc/f.sql' %}\n", env=self.env)
        self.assertIn('[parameters.x]\n# inferred: from inc/f.sql\n# optional = false\n', result)

    def test_reserved(self) -> None:
        self.assertIn(
            '[parameters.where]\n# reserved name (library keyword)\n# type = "bool"\n# optional = true\n',
            update_meta('{% if where %}{% endif %}\n'),
        )
        self.assertIn(
            '[parameters.dtype]\n# inferred: list; reserved name (keyword of execute_query)\n# optional = true\n',
            update_meta('{% for d in dtype %}{% endfor %}\n'),
        )

    def test_kinds(self) -> None:
        self.assertIn('# inferred: object\n# optional = false', update_meta('{{ x.y }}\n'))
        self.assertIn('# inferred: unknown\n# optional = true', update_meta('{% set y = x %}\n'))

    def test_not_analysed_refreshed(self) -> None:
        text = update_meta("{% include 'inc/nope.sql' %}\n", env=self.env)
        self.assertTrue(text.startswith(
            '{# meta\n# not analysed: include of `inc/nope.sql` is not followed: template not found\n'
        ))
        fixed = text.replace("'inc/nope.sql'", "'inc/f.sql'")
        result = update_meta(fixed, env=self.env)
        self.assertNotIn('not analysed', result)
        self.assertTrue(result.startswith('{# meta\n[parameters.x]\n'))

    def test_value_not_writable_in_comment(self) -> None:
        result = update_meta("{{ x | default('#}') }}\n")
        self.assertIn('[parameters.x]\n#}', result)          # no default line
        self.assertEqual(read_meta(result)[1], [])

    def test_owned(self) -> None:
        for line in ['# optional = true', '#optional=false', '# default = "a"', '# choices = [1, 2]',
                     '# type = "bool"', '# inferred: list', '# unused', '# reserved name (x)']:
            with self.subTest(line):
                self.assertTrue(_is_owned(line))
        for line in ['# default = 3 was too slow', '# my note', '# description = "x"', '# optional']:
            with self.subTest(line):
                self.assertFalse(_is_owned(line))


class AddMetaTest(unittest.TestCase):
    def setUp(self) -> None:
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        files = {
            'a.sql': 'select {{ x }}\n',
            'sub/b.sql': 'select 1\n',
            'inc/c.sql': 'and {{ y }}\n',
            'broken.sql': 'select\n{% if %}\n',
            'notes.txt': '{{ z }}',
        }
        for name, text in files.items():
            (self.root / name).parent.mkdir(parents=True, exist_ok=True)
            (self.root / name).write_text(text, encoding='utf-8')

    def read(self, name: str) -> str:
        return (self.root / name).read_text(encoding='utf-8')

    def test_file(self) -> None:
        self.assertEqual(add_meta(self.root / 'a.sql', connection='osiris'), [self.root / 'a.sql'])
        self.assertTrue(self.read('a.sql').startswith('{# meta\nconnection = "osiris"\n'))
        self.assertEqual(add_meta(self.root / 'a.sql', connection='osiris'), [])

    def test_file_error_raises(self) -> None:
        with self.assertRaises(TemplateError):
            add_meta(self.root / 'broken.sql', connection='osiris')

    def test_folder(self) -> None:
        with warnings.catch_warnings(record=True) as caught:
            warnings.simplefilter('always')
            changed = add_meta(self.root, connection='osiris', exclude=['inc/*'])
        self.assertEqual(changed, [self.root / 'a.sql', self.root / 'sub' / 'b.sql'])
        self.assertEqual(self.read('inc/c.sql'), 'and {{ y }}\n')
        self.assertEqual(self.read('broken.sql'), 'select\n{% if %}\n')
        self.assertEqual(self.read('notes.txt'), '{{ z }}')
        messages = [str(w.message) for w in caught if w.category is ParamWarning]
        self.assertEqual(len(messages), 1)
        self.assertIn('broken.sql: not updated: TemplateError', messages[0])


class MetaSpanTest(unittest.TestCase):
    def test_span(self) -> None:
        text = '  {#- meta\nx = 1\n-#}\nselect 1'
        start, end = meta_span(text)
        self.assertEqual(text[start:end], '\nx = 1\n')
        self.assertIsNone(meta_span('select 1'))


if __name__ == '__main__':
    unittest.main()
