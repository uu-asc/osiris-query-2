import tempfile
import unittest
import warnings
from datetime import datetime
from pathlib import Path
from unittest import mock

from query import errors, execution, utils
from query.definition import SQL, Query, get_environment
from query.errors import ParamError, ParamWarning, QueryError, TemplateError
from query.params.checks import check_connection, check_declared, declared_defaults
from query.params.meta import Issue, read_meta
from tests.fake_sqlite import FakeSettings


BLOCK = '''{# meta
connection = "fake"

[parameters.collegejaar]
type = "int"

[parameters.fase]
type = "list[str]"
choices = ["B", "M", "PM"]
optional = true

[parameters.modus]
type = "str"
choices = ["instroom", "doorstroom"]
default = "instroom"

[parameters.vrij]
type = "int|Decimal"
optional = true
#}
'''
TEMPLATE = BLOCK + '''select {{ collegejaar }} as cj, '{{ modus }}' as modus
{% if fase %}, '{{ fase | join(',') }}' as fase{% endif %}
{% if vrij %}, {{ vrij }} as vrij{% endif %}
'''
AT = datetime(2024, 10, 1, 12, 0, 0)


def codes(issues: list[Issue]) -> list[tuple[str, str | None]]:
    return [(i.code, i.param) for i in issues]


def meta(text: str = BLOCK):
    return read_meta(text)[0]


INFERRED = Query.from_text(TEMPLATE).analyze()


class CheckDeclaredTest(unittest.TestCase):
    def test_valid(self) -> None:
        self.assertEqual(check_declared(meta(), {'collegejaar': 2024, 'fase': ['B', 'M']}, INFERRED), [])

    def test_missing_required(self) -> None:
        issues = check_declared(meta(), {}, INFERRED)
        self.assertEqual(codes(issues), [('missing_required', 'collegejaar')])
        self.assertEqual(issues[0].level, 'error')
        self.assertEqual(issues[0].message, 'required parameter `collegejaar` is not passed')

    def test_none_counts_as_not_passed(self) -> None:
        issues = check_declared(meta(), {'collegejaar': None, 'fase': None, 'modus': None}, INFERRED)
        self.assertEqual(codes(issues), [('missing_required', 'collegejaar')])
        self.assertIn('(None counts as not passed)', issues[0].message)

    def test_type_mismatch(self) -> None:
        issues = check_declared(meta(), {'collegejaar': '2024'})
        self.assertEqual(codes(issues), [('type_mismatch', 'collegejaar')])
        self.assertEqual(issues[0].message, "`collegejaar`: '2024' doesn't match type `int`")

    def test_type_mismatch_skips_choices(self) -> None:
        issues = check_declared(meta(), {'collegejaar': 2024, 'fase': 'X'})
        self.assertEqual(codes(issues), [('type_mismatch', 'fase')])

    def test_invalid_choice_per_element(self) -> None:
        issues = check_declared(meta(), {'collegejaar': 2024, 'fase': ('B', 'X')})
        self.assertEqual(codes(issues), [('invalid_choice', 'fase')])
        self.assertEqual(issues[0].message, "`fase`: ('B', 'X') is not one of ['B', 'M', 'PM']")

    def test_invalid_choice_scalar(self) -> None:
        issues = check_declared(meta(), {'collegejaar': 2024, 'modus': 'uitstroom'})
        self.assertEqual(codes(issues), [('invalid_choice', 'modus')])

    def test_type_outside_vocabulary_not_checked(self) -> None:
        self.assertEqual(check_declared(meta(), {'collegejaar': 2024, 'vrij': 'x'}), [])

    def test_choices_without_type_list_value(self) -> None:
        m = meta('{# meta\n[parameters.f]\nchoices = ["B", "M"]\n#}')
        self.assertEqual(codes(check_declared(m, {'f': ['B']})), [('invalid_choice', 'f')])

    def test_bare_entry_follows_inference(self) -> None:
        m = meta('{# meta\n[parameters.x]\n#}')
        required = {'x': Query.from_text('{{ x }}\n').analyze()['x']}
        optional = {'x': Query.from_text('{% if x %}{% endif %}\n').analyze()['x']}
        self.assertEqual(codes(check_declared(m, {}, required)), [('missing_required', 'x')])
        self.assertEqual(check_declared(m, {}, optional), [])
        self.assertEqual(check_declared(m, {}), [])               # no analysis: not required
        self.assertEqual(check_declared(m, {'x': object()}, required), [])

    def test_optional_false_forces_required(self) -> None:
        m = meta('{# meta\n[parameters.x]\noptional = false\n#}')
        optional = {'x': Query.from_text('{% if x %}{% endif %}\n').analyze()['x']}
        self.assertEqual(codes(check_declared(m, {}, optional)), [('missing_required', 'x')])
        self.assertEqual(codes(check_declared(m, {})), [('missing_required', 'x')])


class DeclaredDefaultsTest(unittest.TestCase):
    def test_not_passed_gets_default(self) -> None:
        self.assertEqual(declared_defaults(meta(), {}), {'modus': 'instroom'})

    def test_passed_keeps_value(self) -> None:
        self.assertEqual(declared_defaults(meta(), {'modus': 'doorstroom'}), {})

    def test_none_gets_default(self) -> None:
        self.assertEqual(declared_defaults(meta(), {'modus': None}), {'modus': 'instroom'})


class CheckConnectionTest(unittest.TestCase):
    def test_mismatch_is_warning(self) -> None:
        issues = check_connection(meta(), 'isis')
        self.assertEqual(codes(issues), [('connection_mismatch', None)])
        self.assertEqual(issues[0].level, 'warning')
        self.assertEqual(issues[0].message, 'query is written for connection `fake`, executed through `isis`')

    def test_match_or_undeclared(self) -> None:
        self.assertEqual(check_connection(meta(), 'fake'), [])
        self.assertEqual(check_connection(meta('{# meta #}'), 'isis'), [])


class QueryCheckTest(unittest.TestCase):
    def test_no_block(self) -> None:
        query = Query.from_text('select {{ x }}\nfrom t')
        self.assertEqual(codes(query.check({}, connection='x')), [('missing_inferred', 'x')])
        self.assertEqual(query.check({'x': 1}, connection='x'), [])

    def test_declared_and_connection(self) -> None:
        issues = Query.from_text(TEMPLATE).check({'fase': ['X']}, connection='isis')
        self.assertEqual(codes(issues), [
            ('missing_required', 'collegejaar'),
            ('invalid_choice', 'fase'),
            ('connection_mismatch', None),
        ])

    def test_parameter_named_connection(self) -> None:
        query = Query.from_text('{# meta\n[parameters.connection]\ntype = "str"\n#}\nselect {{ connection }}')
        self.assertEqual(codes(query.check({'connection': 1})), [('type_mismatch', 'connection')])

    def test_block_issues_included(self) -> None:
        query = Query.from_text('{# meta\nconection = "osiris"\n[parameters.x]\ndefault = 1\nchoices = [2]\n#}\nselect {{ x }}')
        self.assertEqual(codes(query.check()), [('unknown_field', None), ('invalid_default', 'x')])

    def test_meta_read_once(self) -> None:
        query = Query.from_text(TEMPLATE)
        with mock.patch('query.definition.read_meta', wraps=read_meta) as spy:
            query.check({'collegejaar': 1})
            query.meta
            query.render(collegejaar=1)
        self.assertEqual(spy.call_count, 1)


class RenderTest(unittest.TestCase):
    def test_param_error_stops_render(self) -> None:
        query = Query.from_text(TEMPLATE)
        with mock.patch.object(query.env, 'from_string') as from_string:
            with self.assertRaises(ParamError) as cm:
                query.render(fase=['X'])
        from_string.assert_not_called()
        err = cm.exception
        self.assertEqual(codes(err.issues), [('missing_required', 'collegejaar'), ('invalid_choice', 'fase')])
        self.assertEqual(err.passed, {'fase': ['X']})
        self.assertEqual(err.query_name, '<inline>')

    def test_block_error_raises(self) -> None:
        with self.assertRaises(ParamError) as cm:
            Query.from_text('{# meta\nconnection = \n#}\nselect 1').render()
        self.assertEqual(codes(cm.exception.issues), [('invalid_toml', None)])

    def test_misplaced_block_raises(self) -> None:
        with self.assertRaises(ParamError) as cm:
            Query.from_text('select 1\n{# meta #}').render()
        self.assertEqual(codes(cm.exception.issues), [('misplaced_meta', None)])

    def test_warning_emitted(self) -> None:
        query = Query.from_text('{# meta\nconection = "osiris"\n#}\nselect 1')
        with warnings.catch_warnings(record=True) as caught:
            warnings.simplefilter('always')
            query.render()
        self.assertEqual([w.category for w in caught], [ParamWarning])
        self.assertEqual(str(caught[0].message), '<inline>: unknown field `conection` in meta block')

    def test_defaults_injected_and_recorded(self) -> None:
        sql = Query.from_text(TEMPLATE).render(collegejaar=2024)
        self.assertEqual(sql.text, "select 2024 as cj, 'instroom' as modus\n")
        self.assertEqual(sql.params, {'collegejaar': 2024})
        self.assertEqual(sql.defaults, {'modus': 'instroom'})

    def test_passed_value_wins(self) -> None:
        sql = Query.from_text(TEMPLATE).render(collegejaar=2024, modus='doorstroom', fase=['B'])
        self.assertEqual(sql.text, "select 2024 as cj, 'doorstroom' as modus\n, 'B' as fase")
        self.assertEqual(sql.defaults, {})

    def test_none_gets_default(self) -> None:
        sql = Query.from_text(TEMPLATE).render(collegejaar=2024, modus=None, fase=None)
        self.assertEqual(sql.text, "select 2024 as cj, 'instroom' as modus\n")
        self.assertEqual(sql.params, {'collegejaar': 2024, 'modus': None, 'fase': None})
        self.assertEqual(sql.defaults, {'modus': 'instroom'})

    def test_none_without_default_is_undefined(self) -> None:
        text = '{# meta\n[parameters.x]\noptional = true\n#}\nselect {{ 1 if x is defined else 0 }}'
        self.assertEqual(Query.from_text(text).render(x=None).text, 'select 0')

    def test_none_without_block_unchanged(self) -> None:
        self.assertEqual(Query.from_text('select {{ x }}\nfrom t').render(x=None).text, 'select None\nfrom t')

    def test_declared_default_wins_over_template_default(self) -> None:
        text = "{# meta\n[parameters.x]\ndefault = 'a'\n#}\nselect '{{ x | default('b') }}'"
        self.assertEqual(Query.from_text(text).render().text, "select 'a'")

    def test_not_passed_message_lists_defaults(self) -> None:
        text = "{# meta\n[parameters.m]\ndefault = 'a'\n[parameters.y]\noptional = true\n#}\nselect '{{ m }}', {{ y }}"
        with self.assertRaises(TemplateError) as cm:
            Query.from_text(text).render(z=1)
        self.assertEqual(
            cm.exception.message,
            'variable `y` is not passed and has no default\npassed: z, m (default)',
        )

    def test_sql_defaults_default_empty(self) -> None:
        self.assertEqual(SQL('select 1', query=Query.from_text('select 1'), params={}).defaults, {})


class ParamErrorDisplayTest(unittest.TestCase):
    def error(self) -> ParamError:
        return ParamError(
            'instroom',
            issues=(
                Issue('error', 'missing_required', 'collegejaar', 'required parameter `collegejaar` is not passed'),
                Issue('error', 'invalid_choice', 'fase', "`fase`: ['X'] is not one of ['B', 'M', 'PM']"),
            ),
            passed={'fase': ['X']},
            path='/srv/queries/instroom.sql',
            raised_at=AT,
        )

    def test_str(self) -> None:
        self.assertEqual(str(self.error()), '\n'.join([
            'ParamError instroom  (2024-10-01 12:00:00)',
            '/srv/queries/instroom.sql',
            'missing_required  required parameter `collegejaar` is not passed',
            "invalid_choice    `fase`: ['X'] is not one of ['B', 'M', 'PM']",
            '',
            "passed      fase=['X']",
        ]))

    def test_repr(self) -> None:
        self.assertEqual(repr(self.error()), "ParamError(query='instroom', codes=('missing_required', 'invalid_choice'))")

    def test_html(self) -> None:
        html = self.error()._repr_html_()
        self.assertIn('<b>ParamError</b> · instroom', html)
        self.assertIn('missing_required  required parameter `collegejaar` is not passed', html)
        self.assertIn('fase=[&#39;X&#39;]', html)
        self.assertIn('<code>/srv/queries/instroom.sql</code>', html)

    def test_args(self) -> None:
        self.assertEqual(self.error().args, (self.error().message,))


class QueryErrorDefaultsTest(unittest.TestCase):
    def error(self, **kwargs) -> QueryError:
        return QueryError(
            query_name='q', connection='osiris', sql='select x from t', code='ORA-00904',
            db_message='boom', raised_at=AT, **kwargs,
        )

    def test_text(self) -> None:
        text = str(self.error(passed={'a': 1}, defaults={'m': 'x'}))
        self.assertIn("passed      a=1, m='x' (default)", text)

    def test_only_defaults(self) -> None:
        self.assertIn("passed      m='x' (default)", str(self.error(defaults={'m': 'x'})))

    def test_html(self) -> None:
        html = self.error(passed={'a': 1}, defaults={'m': 'x'})._repr_html_()
        self.assertIn('a=1, m=&#39;x&#39; (default)', html)


class ParamReportTest(unittest.TestCase):
    def test_defaults_not_reported_as_not_passed(self) -> None:
        sql = Query.from_text(TEMPLATE).render(collegejaar=2024)
        self.assertEqual(execution._param_report(sql), (['fase', 'vrij'], []))


class ExecuteQueryTest(unittest.TestCase):
    def setUp(self) -> None:
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        root = Path(tmp.name).resolve()
        (root / 'q.sql').write_text(TEMPLATE, encoding='utf-8')
        self.env = get_environment(paths=root)
        errors._last_errors.clear()
        self.addCleanup(errors._last_errors.clear)

    def run_query(self, settings, **kwargs):
        return execution.execute_query('q', settings=settings, env=self.env, progress=False, **kwargs)

    def test_param_error_raised_and_remembered(self) -> None:
        settings = FakeSettings()
        with self.assertRaises(ParamError) as cm:
            self.run_query(settings, raise_errors=False)
        self.assertIs(errors.last_error('fake'), cm.exception)

    def test_connection_mismatch_warns(self) -> None:
        settings = FakeSettings()
        settings.name = 'isis'
        with warnings.catch_warnings(record=True) as caught:
            warnings.simplefilter('always')
            result = self.run_query(settings, collegejaar=2024)
        self.assertEqual(result['cj'], 2024)
        self.assertEqual([str(w.message) for w in caught if w.category is ParamWarning], [
            'q: query is written for connection `fake`, executed through `isis`',
        ])

    def test_matching_connection_no_warning(self) -> None:
        with warnings.catch_warnings(record=True) as caught:
            warnings.simplefilter('always')
            self.run_query(FakeSettings(), collegejaar=2024)
        self.assertEqual([w for w in caught if w.category is ParamWarning], [])


class QuickFilterTest(unittest.TestCase):
    def setUp(self) -> None:
        @utils.add_quick_filter('studentnummer')
        def run(query, **kwargs):
            return kwargs
        self.run = run

    def test_appends_where(self) -> None:
        kwargs = self.run('select a\nfrom t', studentnummer=['1', '2'])
        self.assertEqual(kwargs, {'where': ["studentnummer in ('1', '2')"]})

    def test_defers_to_template_variable(self) -> None:
        text = 'select a\nfrom t\nwhere s = {{ studentnummer }}'
        self.assertEqual(self.run(text, studentnummer='1'), {'studentnummer': '1'})
        self.assertEqual(self.run(query=text, studentnummer='1'), {'studentnummer': '1'})

    def test_rendered_sql_gets_filter(self) -> None:
        sql = Query.from_text('select {{ studentnummer }}').render(studentnummer='1')
        self.assertEqual(self.run(sql, studentnummer='1'), {'where': ["studentnummer in ('1')"]})

    def test_query_not_found_gets_filter(self) -> None:
        kwargs = self.run('does/not/exist', studentnummer='1')
        self.assertEqual(kwargs, {'where': ["studentnummer in ('1')"]})

    def test_none_is_dropped(self) -> None:
        text = 'select a\nfrom t\n{% if studentnummer %}where 1{% endif %}'
        self.assertEqual(self.run(text, studentnummer=None), {})

    def test_uses_passed_env(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            Path(tmp, 'q.sql').write_text('select {{ studentnummer }}', encoding='utf-8')
            env = get_environment(paths=tmp)
            self.assertEqual(self.run('q', env=env, studentnummer='1'), {'env': env, 'studentnummer': '1'})


if __name__ == '__main__':
    unittest.main()
