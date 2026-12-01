import tempfile
import unittest
import warnings
from pathlib import Path

from query import definition, execution, utils
from query.definition import AGG_DEFAULTS, EXECUTION_KEYWORDS, RESERVED_NAMES, SQL, Query, get_environment
from query.errors import KeywordError, ParamWarning
from query.params.analysis import InferredParam, ParamKind, analyze
from query.params.checks import check_inferred
from query.wrap.keywords import TRIGGERS


K = ParamKind

FILES = {
    'inc/value.sql': 'and a = {{ x }}\n',
    'inc/flag.sql': '{% if f %}and f = 1{% endif %}\n',
    'inc/nested.sql': "{% include 'inc/value.sql' %}\n{{ n }}\n",
    'inc/loopvar.sql': 'and b = {{ item }}{{ s }}{{ y }}\n',
    'inc/self.sql': "{{ c }}{% include 'inc/self.sql' %}\n",
    'inc/syntax.sql': '{% if %}\n',
    'inc/dynamic.sql': '{% include name %}\n',
    'inc/macros.sql': '{% macro m(a) %}{{ a }}{{ z }}{% endmacro %}\n',
    'inc/agg.sql': '{{ label_totals }}{{ x }}\n',
}


class IncludeTest(unittest.TestCase):
    def setUp(self) -> None:
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        root = Path(tmp.name)
        for name, text in FILES.items():
            (root / name).parent.mkdir(parents=True, exist_ok=True)
            (root / name).write_text(text, encoding='utf-8')
        self.env = get_environment(paths=root)

    def query(self, text: str) -> Query:
        return Query.from_text(text + '\n', env=self.env)

    def analyze(self, text: str) -> dict[str, InferredParam]:
        return self.query(text).analyze()

    def summary(self, text: str) -> dict[str, tuple[ParamKind, bool, str | None]]:
        return {n: (p.kind, p.optional, p.template) for n, p in self.analyze(text).items()}

    def not_analysed(self, text: str) -> list[str]:
        return [i.message for i in self.query(text).check() if i.code == 'not_analysed']


class FollowTest(IncludeTest):
    def test_include_is_followed(self) -> None:
        self.assertEqual(self.summary("select 1 {% include 'inc/value.sql' %}"), {
            'x': (K.VALUE, False, 'inc/value.sql'),
        })

    def test_guards_at_the_include(self) -> None:
        self.assertEqual(self.summary("{% if x %}{% include 'inc/value.sql' %}{% endif %}"), {
            'x': (K.VALUE, True, None),
        })
        self.assertEqual(self.summary("{% macro m() %}{% include 'inc/value.sql' %}{% endmacro %}"), {
            'x': (K.VALUE, True, 'inc/value.sql'),
        })

    def test_uses_combine_across_templates(self) -> None:
        self.assertEqual(self.summary("{% if f == 'a' %}{% endif %}{% include 'inc/flag.sql' %}"), {
            'f': (K.CHOICE, True, None),
        })

    def test_template_is_first_include_unless_query_uses_it(self) -> None:
        self.assertEqual(self.summary("{% include 'inc/nested.sql' %}"), {
            'x': (K.VALUE, False, 'inc/value.sql'),
            'n': (K.VALUE, False, 'inc/nested.sql'),
        })
        self.assertEqual(self.summary("{% include 'inc/value.sql' %}{{ x }}"), {
            'x': (K.VALUE, False, None),
        })

    def test_list_of_names_first_existing(self) -> None:
        self.assertEqual(self.summary("{% include ['inc/nope.sql', 'inc/value.sql'] %}"), {
            'x': (K.VALUE, False, 'inc/value.sql'),
        })

    def test_without_context_is_skipped(self) -> None:
        self.assertEqual(self.analyze("{% include 'inc/value.sql' without context %}"), {})

    def test_stored_names_are_not_parameters(self) -> None:
        text = (
            "{% set s = 1 %}"
            "{% for item in items %}{% include 'inc/loopvar.sql' %}{% endfor %}"
        )
        self.assertEqual(self.summary(text), {
            'items': (K.LIST, True, None),
            'y': (K.VALUE, False, 'inc/loopvar.sql'),
        })

    def test_cycle_is_skipped(self) -> None:
        self.assertEqual(self.summary("{% include 'inc/self.sql' %}"), {
            'c': (K.VALUE, False, 'inc/self.sql'),
        })
        self.assertEqual(self.not_analysed("{% include 'inc/self.sql' %}"), [])

    def test_agg_defaults_left_out_in_includes(self) -> None:
        self.assertEqual(list(self.analyze("{% include 'inc/agg.sql' %}")), ['x'])

    def test_render_matches(self) -> None:
        # The analysis agrees with render: x reaches the output through the include.
        sql = self.query("select 1 {% include 'inc/value.sql' %}").render(x=2)
        self.assertEqual(sql.text, 'select 1 and a = 2')


class ImportTest(IncludeTest):
    def test_import_without_context_skipped(self) -> None:
        self.assertEqual(self.analyze("{% import 'inc/macros.sql' as m %}{{ m.m(1) }}"), {})
        self.assertEqual(self.analyze("{% from 'inc/macros.sql' import m %}{{ m(1) }}"), {})

    def test_import_with_context_is_soft(self) -> None:
        self.assertEqual(self.summary("{% from 'inc/macros.sql' import m with context %}{{ m(1) }}"), {
            'z': (K.VALUE, True, 'inc/macros.sql'),
        })
        self.assertEqual(self.summary("{% import 'inc/value.sql' as v with context %}"), {
            'x': (K.VALUE, True, 'inc/value.sql'),
        })

    def test_dynamic_import(self) -> None:
        self.assertEqual(self.summary("{% import name as m with context %}"), {'name': (K.UNKNOWN, True, None)})
        self.assertEqual(self.not_analysed("{% import name as m with context %}"), [
            'import with a dynamic name is not followed',
        ])
        self.assertEqual(self.not_analysed("{% import name as m %}"), [])


class NotAnalysedTest(IncludeTest):
    def test_dynamic_include(self) -> None:
        self.assertEqual(self.summary('{% include name %}'), {'name': (K.UNKNOWN, True, None)})
        self.assertEqual(self.not_analysed('{% include name %}'), ['include with a dynamic name is not followed'])

    def test_dynamic_include_in_included_template(self) -> None:
        self.assertEqual(self.not_analysed("{% include 'inc/dynamic.sql' %}"), [
            'in `inc/dynamic.sql`: include with a dynamic name is not followed',
        ])
        self.assertEqual(self.summary("{% include 'inc/dynamic.sql' %}"), {
            'name': (K.UNKNOWN, True, 'inc/dynamic.sql'),
        })

    def test_missing(self) -> None:
        for text in ["{% include 'inc/nope.sql' %}", "{% include 'inc/nope.sql' ignore missing %}"]:
            with self.subTest(text):
                self.assertEqual(self.not_analysed(text), [
                    'include of `inc/nope.sql` is not followed: template not found',
                ])
        self.assertEqual(self.not_analysed("{% include ['a.sql', 'b.sql'] %}"), [
            'include of `a.sql or b.sql` is not followed: template not found',
        ])

    def test_syntax_error(self) -> None:
        self.assertEqual(self.not_analysed("{% include 'inc/syntax.sql' %}"), [
            'include of `inc/syntax.sql` is not followed: syntax error on line 1',
        ])

    def test_extends(self) -> None:
        text = "{% extends 'inc/value.sql' %}{% block b %}{{ q }}{% endblock %}"
        self.assertEqual(self.not_analysed(text), ['extends is not followed'])
        self.assertEqual(self.summary(text), {'q': (K.VALUE, False, None)})

    def test_no_loader(self) -> None:
        found, issues = analyze(self.env.parse("{% include 'inc/value.sql' %}"))
        self.assertEqual(found, {})
        self.assertEqual([i.message for i in issues], [
            'include of `inc/value.sql` is not followed: no template loader',
        ])

    def test_info_not_emitted(self) -> None:
        with warnings.catch_warnings(record=True) as caught:
            warnings.simplefilter('always')
            self.query("select 1 {% include 'inc/value.sql' ignore missing %}").render(x=1)
        self.assertEqual([w for w in caught if w.category is ParamWarning], [])

    def test_issue_fields(self) -> None:
        issue = next(i for i in self.query('{% include name %}').check() if i.code == 'not_analysed')
        self.assertEqual((issue.level, issue.param), ('info', None))


class ReservedNameTest(IncludeTest):
    def test_names(self) -> None:
        self.assertEqual(set(RESERVED_NAMES), set(TRIGGERS) | EXECUTION_KEYWORDS)
        self.assertFalse(set(RESERVED_NAMES) & set(AGG_DEFAULTS))

    def test_check(self) -> None:
        issues = [i for i in self.query('{% if where %}{% endif %}{{ dtype | default(1) }}').check() if i.code == 'reserved_name']
        self.assertEqual([(i.level, i.param) for i in issues], [('warning', 'where'), ('warning', 'dtype')])
        self.assertEqual(issues[0].message, '`where` is a library keyword: passing it raises KeywordError. Rename the variable.')
        self.assertEqual(
            issues[1].message,
            '`dtype` is a keyword of execute_query: it never reaches the template, '
            'and execute_query raises KeywordError. Rename the variable.',
        )

    def test_declared_still_reserved(self) -> None:
        issues = self.query('{# meta\n[parameters.n]\noptional = true\n#}\n{% if n %}{% endif %}').check()
        self.assertIn(('reserved_name', 'n'), [(i.code, i.param) for i in issues])

    def test_render_warns(self) -> None:
        with warnings.catch_warnings(record=True) as caught:
            warnings.simplefilter('always')
            self.query('{% if n %}{% endif %}').render()
        self.assertEqual([str(w.message) for w in caught if w.category is ParamWarning], [
            '<inline>: `n` is a library keyword: passing it raises KeywordError. Rename the variable.',
        ])

    def test_module_function_without_reserved(self) -> None:
        self.assertEqual(check_inferred(None, {'n': InferredParam('n', K.FLAG, True)}, {}), [])


class SwitchedChecksTest(IncludeTest):
    def test_keyword_clash_in_include(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            Path(tmp, 'w.sql').write_text('and {{ where }}\n', encoding='utf-8')
            env = get_environment(paths=tmp)
            query = Query.from_text("select 1 from t {% include 'w.sql' %}\n", env=env)
            with self.assertRaises(KeywordError) as cm:
                query.render(where='a = 1')
        self.assertEqual(cm.exception.keywords, ('where',))

    def test_keyword_clash_syntax_error_left_to_render(self) -> None:
        from query.errors import TemplateError
        with self.assertRaises(TemplateError):
            Query.from_text('select\n{% if %}\n').render(where='a = 1')

    def test_execution_keyword_in_include(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            Path(tmp, 'd.sql').write_text('{% if dtype %}{% endif %}\n', encoding='utf-8')
            env = get_environment(paths=tmp)
            sql = Query.from_text("select 1 {% include 'd.sql' %}\n", env=env).render()
        with self.assertRaises(KeywordError) as cm:
            execution._check_clash(sql)
        self.assertEqual(cm.exception.keywords, ('dtype',))

    def test_param_report_follows_includes(self) -> None:
        name = next(iter(AGG_DEFAULTS))
        text = f"select {{{{ {name} }}}} {{% include 'inc/value.sql' %}}{{% include 'inc/flag.sql' %}}"
        sql = self.query(text).render(x=1)
        self.assertEqual(execution._param_report(sql), (['f'], []))

    def test_param_report_syntax_error(self) -> None:
        sql = SQL('select 1', query=Query.from_text('select\n{% if %}\n'), params={})
        self.assertEqual(execution._param_report(sql), (None, None))

    def test_quick_filter_follows_includes(self) -> None:
        @utils.add_quick_filter('x')
        def run(query, **kwargs):
            return kwargs
        text = "select 1 {% include 'inc/value.sql' %}\n"
        self.assertEqual(run(text, env=self.env, x='1'), {'env': self.env, 'x': '1'})

    def test_quick_filter_syntax_error_applies_filter(self) -> None:
        @utils.add_quick_filter('x')
        def run(query, **kwargs):
            return kwargs
        self.assertEqual(run('select\n{% if %}\n', x='1'), {'where': ["x in ('1')"]})


if __name__ == '__main__':
    unittest.main()
