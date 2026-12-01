"""
Parameters of query templates: what a query declares about its parameters
and, later, what can be inferred from the template.

- meta: the meta block (`{# meta ... #}`) at the start of a query file:
  `read_meta`, `QueryMeta`, `DeclaredParam`, `Issue`
- types: the type vocabulary of the meta block (`matches`)
- checks: passed parameters against the declared ones (`check_declared`,
  `declared_defaults`, `check_connection`) and the inferred ones
  (`check_inferred`)
- analysis: inference from the template (`analyze`, `resolve`,
  `InferredParam`, `EffectiveParam`, `ParamKind`)
"""
