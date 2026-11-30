"""
SQL that differs per database. Only Oracle for now; another dialect (duckdb)
is a second class with the same methods, selected where `compose` is called.
"""
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from query.wrap.plan import Measure


class Oracle:
    def measure(self, m: 'Measure') -> str:
        """Aggregate expression with its alias; no alias when `m.name` is empty."""
        expr = '*' if m.expr is None else m.expr
        distinct = 'distinct ' if m.distinct else ''
        if m.func.lower() == 'listagg':
            # an empty separator is left out (Oracle's default: none)
            sep = f", {self.literal(m.sep)}" if m.sep else ''
            overflow = ' on overflow truncate' if m.overflow == 'truncate' else ''
            within = f' within group (order by {", ".join(m.order_by)})'
            return f'{m.func}({distinct}{expr}{sep}{overflow}){within} {m.name or ""}'.rstrip()
        return f'{m.func}({distinct}{expr}) {m.name or ""}'.rstrip()

    def literal(self, text: str) -> str:
        """`text` as a string literal."""
        return "'" + text.replace("'", "''") + "'"

    def random_order(self) -> str:
        return 'dbms_random.value'

    def limit(self, n: int) -> str:
        return f'fetch first {n} rows only'

    def to_text(self, expr: str) -> str:
        """`expr` as text; mixed types in one `case` raise ORA-00932."""
        return f'to_char({expr})'


ORACLE = Oracle()
