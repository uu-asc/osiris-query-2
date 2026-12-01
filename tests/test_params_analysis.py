import unittest
import warnings
from pathlib import Path

from query.definition import AGG_DEFAULTS, Query
from query.errors import ParamWarning, TemplateError
from query.params.analysis import EffectiveParam, InferredParam, ParamKind, resolve
from query.params.checks import check_inferred
from query.params.meta import DeclaredParam, read_meta


K = ParamKind


def analyze(text: str) -> dict[str, InferredParam]:
    return Query.from_text(text + '\n').analyze()


def kinds(text: str) -> dict[str, tuple[ParamKind, bool]]:
    """name -> (kind, optional)"""
    return {n: (p.kind, p.optional) for n, p in analyze(text).items()}


class InferenceTableTest(unittest.TestCase):
    def test_value_required(self) -> None:
        for text in ['{{ x }}', '{{ x | upper }}', "{{ x ~ 'a' }}", '{{ x + 1 }}', "like '%{{ x }}%'"]:
            with self.subTest(text):
                self.assertEqual(kinds(text), {'x': (K.VALUE, False)})

    def test_default_literal(self) -> None:
        p = analyze("{{ x | default('a') }}")['x']
        self.assertEqual((p.kind, p.optional, p.default), (K.VALUE, True, 'a'))
        self.assertEqual(analyze('{{ x|d(1) }}')['x'].default, 1)
        self.assertEqual(analyze("{{ x | default([1, 2]) }}")['x'].default, [1, 2])

    def test_default_not_literal(self) -> None:
        p = analyze('{{ x | default(y) }}')['x']
        self.assertEqual((p.kind, p.optional, p.default), (K.VALUE, True, None))
        self.assertEqual(analyze('{{ x | default(y) }}')['y'].kind, K.UNKNOWN)

    def test_defaults_disagree(self) -> None:
        self.assertIsNone(analyze("{{ x | default('a') }}{{ x | default('b') }}")['x'].default)
        self.assertIsNone(analyze("{{ x | default(1) }}{{ x | default(True) }}")['x'].default)
        self.assertEqual(analyze("{{ x | default('a') }}{{ x | default('a') }}")['x'].default, 'a')

    def test_guarded_value(self) -> None:
        for text in [
            '{% if x %}a = {{ x }}{% endif %}',
            '{% if x is defined %}{{ x }}{% endif %}',
            "{% if x == 'a' %}{{ x }}{% endif %}",
            '{% if x and y %}{{ x }}{% endif %}',
            '{% if not x %}{% else %}{{ x }}{% endif %}',
            '{% if x is undefined %}{% else %}{{ x }}{% endif %}',
            "{{ x if x }}",
            "{{ 'a' if not x else x }}",
        ]:
            with self.subTest(text):
                self.assertEqual(analyze(text)['x'].optional, True)

    def test_not_guarded(self) -> None:
        for text in [
            '{% if x or y %}{{ x }}{% endif %}',
            '{% if x %}{% else %}{{ x }}{% endif %}',
            '{% if y %}{{ x }}{% endif %}',
            '{% if x %}{% endif %}{{ x }}',
            "{% if x != 'a' %}{{ x }}{% endif %}",
        ]:
            with self.subTest(text):
                self.assertEqual(analyze(text)['x'].optional, False)

    def test_elif(self) -> None:
        text = '{% if a %}{% elif not b %}{% elif c %}{{ b }}{{ c }}{% else %}{{ b }}{{ a }}{% endif %}'
        self.assertEqual(kinds(text), {
            'a': (K.VALUE, False),       # else of `if a`: a may be undefined
            'b': (K.VALUE, True),        # past `elif not b`: b is defined
            'c': (K.VALUE, True),
        })

    def test_flag(self) -> None:
        for text in ['{% if x %}a{% endif %}', '{% if not x %}a{% endif %}', '{% if x is defined %}a{% endif %}', "{{ 'a' if x }}"]:
            with self.subTest(text):
                self.assertEqual(kinds(text), {'x': (K.FLAG, True)})

    def test_list(self) -> None:
        self.assertEqual(kinds('{% for i in x %}{{ i }}{% endfor %}'), {'x': (K.LIST, True)})
        self.assertEqual(kinds("{{ x | join(', ') }}"), {'x': (K.LIST, True)})
        self.assertEqual(kinds("{% for i in x | sort %}{% endfor %}"), {'x': (K.LIST, True)})

    def test_list_output_elsewhere_is_required(self) -> None:
        self.assertEqual(kinds('{% for i in x %}{% endfor %}{{ x }}'), {'x': (K.LIST, False)})

    def test_choice(self) -> None:
        p = analyze("{% if x == 'a' %}1{% elif x in ('b', 'c') %}2{% elif x == 'a' %}{% endif %}")['x']
        self.assertEqual((p.kind, p.optional, p.choices), (K.CHOICE, True, ('a', 'b', 'c')))

    def test_choice_output_required(self) -> None:
        p = analyze("{% if x == 'a' %}1{% endif %}'{{ x }}'")['x']
        self.assertEqual((p.kind, p.optional, p.choices), (K.CHOICE, False, ('a',)))

    def test_compare_with_non_literal_is_unknown(self) -> None:
        self.assertEqual(kinds('{% if x == y %}a{% endif %}'), {'x': (K.UNKNOWN, True), 'y': (K.UNKNOWN, True)})
        self.assertEqual(kinds('{% if x > 1 %}a{% endif %}'), {'x': (K.UNKNOWN, True)})

    def test_object(self) -> None:
        self.assertEqual(kinds('{{ x.y }}'), {'x': (K.OBJECT, False)})
        self.assertEqual(kinds("{{ x['k'] }}"), {'x': (K.OBJECT, False)})
        self.assertEqual(kinds('{% if x %}{{ x.y }}{% endif %}'), {'x': (K.OBJECT, True)})
        self.assertEqual(kinds('{% for i in x.items %}{% endfor %}'), {'x': (K.OBJECT, False)})

    def test_set_indirection_is_unknown_optional(self) -> None:
        self.assertEqual(kinds('{% set y = x %}{{ y }}'), {'x': (K.UNKNOWN, True)})

    def test_set_block_output_is_required(self) -> None:
        self.assertEqual(kinds('{% set s %}{{ x }}{% endset %}'), {'x': (K.VALUE, False)})

    def test_macro_body_is_guarded(self) -> None:
        self.assertEqual(kinds('{% macro m(a) %}{{ a }}{{ x }}{% endmacro %}'), {'x': (K.VALUE, True)})
        self.assertEqual(kinds('{% macro m() %}{{ caller() }}{% endmacro %}{% call m() %}{{ x }}{% endcall %}'), {'x': (K.VALUE, True)})

    def test_call_arguments_are_unknown(self) -> None:
        self.assertEqual(kinds("{{ raise(x) }}"), {'x': (K.UNKNOWN, True)})

    def test_filter_arguments_are_unknown(self) -> None:
        self.assertEqual(kinds("{{ 'a' | format_string(x) }}"), {'x': (K.UNKNOWN, True)})

    def test_for_test_and_loop_variables(self) -> None:
        self.assertEqual(kinds('{% for i in x if i == y %}{{ i }}{{ loop.index }}{% endfor %}'), {
            'x': (K.LIST, True), 'y': (K.UNKNOWN, True),
        })


class AnalyzeTest(unittest.TestCase):
    def test_order_of_appearance(self) -> None:
        self.assertEqual(list(analyze('{{ b }}{{ a }}{% if c %}{% endif %}{{ b }}')), ['b', 'a', 'c'])

    def test_agg_defaults_and_globals_left_out(self) -> None:
        name = next(iter(AGG_DEFAULTS))
        self.assertEqual(list(analyze(f"{{{{ {name} }}}}{{{{ raise('a') }}}}{{{{ range(2) }}}}{{{{ x }}}}")), ['x'])

    def test_meta_block_not_analysed(self) -> None:
        self.assertEqual(analyze('{# meta\n[parameters.x]\n#}\nselect 1'), {})

    def test_inferred_param(self) -> None:
        self.assertEqual(analyze("{{ x | default('a') }}")['x'], InferredParam('x', K.VALUE, True, default='a'))

    def test_syntax_error(self) -> None:
        query = Query.from_text('select\n{% if %}\n')
        with self.assertRaises(TemplateError) as cm:
            query.analyze()
        self.assertEqual(cm.exception.lineno, 2)
        with self.assertRaises(TemplateError):
            query.resolve()
        self.assertEqual(query.check(), [])

    def test_cached(self) -> None:
        query = Query.from_text('select {{ x }}\n')
        self.assertIs(query._analysis, query._analysis)
        result = query.analyze()
        result.clear()
        self.assertIn('x', query.analyze())

    def test_definitions(self) -> None:
        # The query files in definitions/ (spec: all variables output unguarded).
        root = Path(__file__).resolve().parents[1] / 'definitions'
        files = [f for f in root.rglob('*.sql') if 'utils' not in f.relative_to(root).parts]
        for file in files:
            with self.subTest(file.name):
                for p in Query.from_path(file).analyze().values():
                    self.assertEqual((p.kind, p.optional), (K.VALUE, False), p)


class ResolveTest(unittest.TestCase):
    TEXT = '''{# meta
[parameters.fase]
type = "list[str]"
optional = true
[parameters.flag]
type = "bool"
[parameters.modus]
choices = ["a", "b"]
[parameters.jaar]
type = "int"
[parameters.weg]
default = 1
#}
select {{ jaar }}, {{ x | default('q') }}
{% if fase %}{{ fase | join(',') }}{% endif %}
{% if modus == 'a' %}{% endif %}
{% if enabled %}{% endif %}
{% if flag %}{% endif %}
'''

    def resolved(self) -> dict[str, EffectiveParam]:
        return Query.from_text(self.TEXT).resolve()

    def test_order(self) -> None:
        self.assertEqual(list(self.resolved()), ['fase', 'flag', 'modus', 'jaar', 'weg', 'x', 'enabled'])

    def test_fields(self) -> None:
        r = self.resolved()
        summary = {n: (p.kind, p.type, p.optional, p.default, p.choices) for n, p in r.items()}
        self.assertEqual(summary, {
            'fase': (K.LIST, 'list[str]', True, None, None),
            'flag': (K.FLAG, 'bool', True, None, None),       # optional not declared: inferred
            'modus': (K.CHOICE, None, True, None, ('a', 'b')),
            'jaar': (K.VALUE, 'int', False, None, None),
            'weg': (K.VALUE, None, True, 1, None),
            'x': (K.VALUE, None, True, 'q', None),
            'enabled': (K.FLAG, 'bool', True, None, None),
        })

    def test_sources(self) -> None:
        r = self.resolved()
        self.assertIsNone(r['weg'].inferred)
        self.assertIsNone(r['x'].declared)
        self.assertEqual(r['jaar'].declared, DeclaredParam('jaar', type='int'))
        self.assertEqual(r['jaar'].inferred, InferredParam('jaar', K.VALUE, False))

    def test_declared_kind_from_choices_over_inferred(self) -> None:
        r = Query.from_text("{# meta\n[parameters.x]\nchoices = [1]\n#}\n{% for i in x %}{% endfor %}").resolve()
        self.assertEqual(r['x'].kind, K.CHOICE)

    def test_inferred_choices_when_not_declared(self) -> None:
        r = Query.from_text("{# meta\n[parameters.x]\ntype = 'str'\n#}\n{% if x == 'a' %}{% endif %}").resolve()
        self.assertEqual((r['x'].kind, r['x'].choices, r['x'].optional), (K.CHOICE, ('a',), True))

    def test_no_block(self) -> None:
        r = Query.from_text('select {{ x }}\n').resolve()
        self.assertEqual(r['x'], EffectiveParam(
            'x', inferred=InferredParam('x', K.VALUE, False), declared=None,
            kind=K.VALUE, type=None, optional=False, default=None, choices=None,
        ))

    def test_module_function(self) -> None:
        self.assertEqual(resolve(None, {}), {})

    def test_optional(self) -> None:
        text = '''{# meta
[parameters.a]
[parameters.b]
optional = false
[parameters.c]
optional = true
[parameters.d]
optional = false
default = 1
[parameters.e]
#}
{{ a }}{% if b %}{% endif %}{{ c }}{{ d }}
'''
        r = Query.from_text(text).resolve()
        self.assertEqual({n: p.optional for n, p in r.items()}, {
            'a': False,     # inferred required
            'b': False,     # declared required, inferred optional
            'c': True,      # declared optional, inferred required
            'd': True,      # a default makes it optional
            'e': True,      # not used in the template
        })


class CheckInferredTest(unittest.TestCase):
    def codes(self, text: str, params: dict) -> list[tuple[str, str, str | None]]:
        return [(i.level, i.code, i.param) for i in Query.from_text(text).check(params)]

    def test_missing_inferred(self) -> None:
        self.assertEqual(self.codes('select {{ x }}, {{ y | default(1) }}\n', {}), [('warning', 'missing_inferred', 'x')])
        self.assertEqual(self.codes('select {{ x }}\n', {'x': None}), [('warning', 'missing_inferred', 'x')])
        self.assertEqual(self.codes('select {{ x }}\n', {'x': 1}), [])

    def test_declared_not_inferred_checks(self) -> None:
        text = '{# meta\n[parameters.x]\noptional = true\n#}\nselect {{ x }}\n'
        self.assertEqual(self.codes(text, {}), [])

    def test_undeclared_and_unused(self) -> None:
        text = '{# meta\n[parameters.weg]\noptional = true\n#}\nselect {{ x }}\n'
        self.assertEqual(self.codes(text, {'x': 1}), [
            ('info', 'undeclared', 'x'),
            ('warning', 'unused_declared', 'weg'),
        ])

    def test_no_undeclared_without_block(self) -> None:
        self.assertEqual(self.codes('select {{ x }}\n', {'x': 1}), [])

    def test_messages(self) -> None:
        meta = read_meta('{# meta\n[parameters.weg]\n#}')[0]
        inferred = {'x': InferredParam('x', K.VALUE, False)}
        self.assertEqual([i.message for i in check_inferred(meta, inferred, {})], [
            '`x` is output by the template but not passed',
            '`x` is used in the template but not declared',
            '`weg` is declared but not used in the template',
        ])


class RenderWarningsTest(unittest.TestCase):
    def render(self, text: str, **params) -> list[str]:
        with warnings.catch_warnings(record=True) as caught:
            warnings.simplefilter('always')
            try:
                Query.from_text(text).render(**params)
            except TemplateError:
                pass
        return [str(w.message) for w in caught if w.category is ParamWarning]

    def test_unused_declared_warns(self) -> None:
        text = '{# meta\n[parameters.weg]\noptional = true\n#}\nselect 1\n'
        self.assertEqual(self.render(text), ['<inline>: `weg` is declared but not used in the template'])

    def test_missing_inferred_and_undeclared_not_emitted(self) -> None:
        self.assertEqual(self.render('{# meta #}\nselect {{ x }}\n'), [])


if __name__ == '__main__':
    unittest.main()
