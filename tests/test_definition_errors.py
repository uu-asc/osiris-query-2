import tempfile
import unittest
from pathlib import Path
from unittest import mock

from query.wrap import aggspec
from query.definition import (
    ENV,
    NotPassed,
    OutputUndefined,
    Query,
    TemplateRaise,
    get_environment,
    get_params,
    get_sql,
)
from query.errors import InvalidKeyword, KeywordError, QueryNotFound, TemplateError


FILES = {
    'plain.sql': 'select a\nfrom t\n',
    'undefined.sql': 'select\n  a\nfrom {{ x.y }}\n',
    'syntax.sql': 'select\n{% if %}\n',
    'filter.sql': "select\n{{ 'a' + 1 }}\n",
    'raises.sql': "select\n{{ raise('pass either a or b') }}\n",
    'includes_undefined.sql': "select\n{% include 'sub/inc_undefined.sql' %}\n",
    'includes_syntax.sql': "select\n{% include 'sub/inc_syntax.sql' %}\n",
    'includes_missing.sql': "select\n\n{% include 'sub/nope.sql' %}\n",
    'sub/inc_undefined.sql': 'a,\n{{ z.w }}\n',
    'sub/inc_syntax.sql': 'a,\nb,\n{% for %}\n',
    'not_passed.sql': 'select a\nfrom t\nwhere b = {{ b }}\n',
    'includes_not_passed.sql': "select\n{% include 'sub/inc_not_passed.sql' %}\n",
    'sub/inc_not_passed.sql': 'a,\n{{ z }}\n',
    'matching/eindstatus.sql': 'select 1 from dual\n',
}


class DefinitionErrorTest(unittest.TestCase):
    def setUp(self) -> None:
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name).resolve()
        for name, text in FILES.items():
            path = self.root / name
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text(text, encoding='utf-8')
        self.env = get_environment(paths=self.root)

    def template_error(self, source: str, **kwargs) -> TemplateError:
        with self.assertRaises(TemplateError) as cm:
            get_sql(source, env=self.env, **kwargs)
        return cm.exception


class QueryNotFoundTest(DefinitionErrorTest):
    def test_raised_with_search_paths_and_suggestions(self) -> None:
        with self.assertRaises(QueryNotFound) as cm:
            Query.from_name('matching/eindstatus_niew', env=self.env)
        err = cm.exception
        self.assertEqual(err.query_name, 'matching/eindstatus_niew')
        self.assertEqual(err.searched[0], str(self.root))
        self.assertIn('matching/eindstatus', err.suggestions)
        self.assertIsNone(err.__cause__)
        self.assertIn('did you mean  matching/eindstatus', str(err))

    def test_from_get_sql_and_get_params(self) -> None:
        with self.assertRaises(QueryNotFound):
            get_sql('does/not/exist', env=self.env)
        with self.assertRaises(QueryNotFound):
            get_params('does/not/exist', env=self.env)

    def test_html(self) -> None:
        with self.assertRaises(QueryNotFound) as cm:
            Query.from_name('matching/eindstatus_niew', env=self.env)
        html = cm.exception._repr_html_()
        self.assertIn('QueryNotFound', html)
        self.assertIn('matching/eindstatus', html)


class TemplateErrorTest(DefinitionErrorTest):
    def test_render_error_in_query(self) -> None:
        err = self.template_error('undefined')
        self.assertEqual((err.query_name, err.template), ('undefined', 'undefined'))
        self.assertEqual(err.lineno, 3)
        self.assertEqual(err.source, FILES['undefined.sql'])
        self.assertEqual(err.path, str(self.root / 'undefined.sql'))
        self.assertIn("'x' is undefined", err.message)

    def test_syntax_error_in_query(self) -> None:
        err = self.template_error('syntax')
        self.assertEqual(err.template, 'syntax')
        self.assertEqual(err.lineno, 2)
        self.assertEqual(err.source, FILES['syntax.sql'])

    def test_python_error_from_template_code(self) -> None:
        err = self.template_error('filter')
        self.assertEqual(err.lineno, 2)
        self.assertTrue(err.message.startswith('TypeError: '))

    def test_render_error_in_include(self) -> None:
        err = self.template_error('includes_undefined')
        self.assertEqual(err.query_name, 'includes_undefined')
        self.assertEqual(err.template, 'sub/inc_undefined.sql')
        self.assertEqual(err.lineno, 2)
        self.assertEqual(err.source, FILES['sub/inc_undefined.sql'])
        self.assertEqual(err.path, str(self.root / 'sub' / 'inc_undefined.sql'))
        self.assertIn('in sub/inc_undefined.sql', str(err))

    def test_syntax_error_in_include(self) -> None:
        err = self.template_error('includes_syntax')
        self.assertEqual(err.template, 'sub/inc_syntax.sql')
        self.assertEqual(err.lineno, 3)
        self.assertEqual(err.source, FILES['sub/inc_syntax.sql'])

    def test_missing_include(self) -> None:
        err = self.template_error('includes_missing')
        self.assertEqual(err.template, 'includes_missing')
        self.assertEqual(err.lineno, 3)
        self.assertEqual(err.message, 'included template not found: sub/nope.sql')

    def test_raise_in_own_template_shows_message_only(self) -> None:
        err = self.template_error('raises')
        self.assertEqual(err.message, 'pass either a or b')
        self.assertIsNone(err.source)
        self.assertIsNone(err.lineno)
        self.assertIsInstance(err.__cause__, TemplateRaise)

    def test_inline(self) -> None:
        err = self.template_error('select\n{{ x.y }}')
        self.assertEqual((err.query_name, err.template), ('<inline>', '<inline>'))
        self.assertEqual(err.lineno, 2)
        self.assertIsNone(err.path)

    def test_chained(self) -> None:
        err = self.template_error('undefined')
        self.assertIsNotNone(err.__cause__)


class NotPassedTest(DefinitionErrorTest):
    def test_environment(self) -> None:
        self.assertIs(ENV.undefined, OutputUndefined)
        self.assertIs(self.env.undefined, OutputUndefined)

    def test_in_query(self) -> None:
        err = self.template_error('not_passed', c=1, d='x')
        self.assertEqual((err.template, err.lineno), ('not_passed', 3))
        self.assertEqual(err.message, 'variable `b` is not passed and has no default\npassed: c, d')
        self.assertIsInstance(err.__cause__, NotPassed)

    def test_nothing_passed(self) -> None:
        # the aggregation defaults are in the context, but not passed
        err = self.template_error('not_passed')
        self.assertTrue(err.message.endswith('\npassed: (none)'))

    def test_in_include(self) -> None:
        err = self.template_error('includes_not_passed')
        self.assertEqual((err.template, err.lineno), ('sub/inc_not_passed.sql', 2))
        self.assertTrue(err.message.startswith('variable `z` is not passed'))

    def test_output_forms_raise(self) -> None:
        for text in ["where a like '%{{ x }}%'", '{{ x | upper }}', "{{ x ~ 'a' }}",
                     '{% set y = x %}{{ y }}']:
            with self.subTest(text=text):
                with self.assertRaises(TemplateError) as cm:
                    Query.from_text(text, env=self.env).render()
                self.assertTrue(cm.exception.message.startswith('variable `x` is not passed'))

    def test_missing_attribute_of_passed_value(self) -> None:
        # was '' before OutputUndefined; Jinja's own message
        err = self.template_error('select {{ d.y }}', d={})
        self.assertEqual(err.message, "'dict object' has no attribute 'y'")
        self.assertNotIsInstance(err.__cause__, NotPassed)

    def test_unused_or_guarded_forms_render_empty(self) -> None:
        for text in [
            '{% if x %}and a = {{ x }}{% endif %}',
            '{% if x is defined %}and a = {{ x }}{% endif %}',
            "{{ x | default('') }}",
            '{% for i in x %}{{ i }}{% endfor %}',
            "{{ x | join(', ') }}",
            "{% if x == 'a' %}and a = 1{% endif %}",
            "{{ 'distinct' if x }}",        # inline if without else
        ]:
            with self.subTest(text=text):
                self.assertEqual(Query.from_text(text, env=self.env).render().text, '')


class KeywordErrorTest(DefinitionErrorTest):
    def keyword_error(self, **kwargs) -> KeywordError:
        with self.assertRaises(KeywordError) as cm:
            get_sql('plain', env=self.env, **kwargs)
        return cm.exception

    def test_aggspec_validation(self) -> None:
        err = self.keyword_error(values=aggspec.count)
        self.assertEqual(err.query_name, 'plain')
        self.assertEqual(err.keywords, ('values',))
        self.assertIsInstance(err.__cause__, aggspec.ValidationError)

    def test_library_validation(self) -> None:
        err = self.keyword_error(values='a')
        self.assertEqual(err.keywords, ('aggfunc', 'values'))
        self.assertEqual(err.message, 'If `values` is string, then `aggfunc` is required.')
        self.assertIsInstance(err.__cause__, InvalidKeyword)

    def test_wrong_type_for_where(self) -> None:
        err = self.keyword_error(where=5)
        self.assertEqual(err.keywords, ('where',))
        self.assertTrue(err.message.startswith('Cannot process the `where` clause.'))

    def test_unexpected_error_has_no_keywords(self) -> None:
        with mock.patch('query.wrap.compose.compose', side_effect=RuntimeError('boom')):
            err = self.keyword_error(n=5)
        self.assertEqual(err.keywords, ())
        self.assertEqual(err.message, 'RuntimeError: boom')
        self.assertNotIn('keyword', str(err).split('\n', 1)[1])

    def test_passed_keyword_that_is_a_template_variable(self) -> None:
        with self.assertRaises(KeywordError) as cm:
            Query.from_text('select a from t {% if n %}where rownum <= {{ n }}{% endif %}').render(n=5)
        self.assertEqual(cm.exception.keywords, ('n',))

    def test_template_variable_with_keyword_name_not_passed(self) -> None:
        sql = Query.from_text('select a from t {% if n %}where rownum <= {{ n }}{% endif %}').render()
        self.assertEqual(sql.text, 'select a from t ')

    def test_str_names_the_keywords(self) -> None:
        one = self.keyword_error(where=5)
        two = self.keyword_error(aggfunc='count', columns='a', totals=True,
                                 cube_totals=True, grouping_sets=['a'])
        self.assertIn('\nkeyword: where\n', str(one))
        self.assertIn('\nkeywords: cube_totals, grouping_sets\n', str(two))

    def test_render_traceback_hint_without_connection(self) -> None:
        err = self.keyword_error(values='a')
        self.assertEqual(err._render_traceback_()[-1], '(HTML view: sys.last_value)')


class WrapSqlEnvTest(DefinitionErrorTest):
    def test_wrap_sql_uses_passed_env(self) -> None:
        (self.root / 'utils' / 'stage').mkdir(parents=True)
        (self.root / 'utils' / 'stage' / 'filter.sql').write_text('-- own filter', encoding='utf-8')
        sql = get_sql('plain', env=self.env, where='a > 1')
        self.assertIn('-- own filter', sql.text)


if __name__ == '__main__':
    unittest.main()
