"""
The wrap layer: the keywords that modify a query (`select`, `where`,
`aggfunc`, `columns`, `totals`, ...) and the stages built from them around
the query (`wrap_sql` in `query.definition`).

- keywords: `WrapKeywords`, the keyword definitions and derived lists
- plan: normalisation of the keywords into a `Plan`
- compose: rendering the stages from a `Plan`
- dialect: database-specific SQL fragments
- aggspec: builders for `values` (`count.column(...)`, ...)
- totals: `totals_spec`, grouping sets from a short spec (experimental)
"""
