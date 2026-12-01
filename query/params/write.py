"""
Adding and updating the meta block of query files from the analysis.

The helper writes what it infers as commented-out declarations, in the same
syntax as declared fields: remove the `# ` to declare one.

    {# meta
    connection = "osiris"

    [parameters.collegejaar]
    # optional = false

    [parameters.fase]
    # inferred: list
    # optional = true

    [parameters.modus]
    type = "str"
    # choices = ["a", "b"]
    # default = "a"
    #}

Lines the helper owns, rewritten on every run:
- in a `[parameters.<name>]` table: a comment that parses as one of the
  fields `type`, `optional`, `default`, `choices` (`# optional = true`), and
  the note lines `# inferred: ...`, `# reserved name ...`, `# unused`;
- at the top of the block: `# not analysed: ...`.
Everything else (declared fields, `description`, `[info]`, unknown fields,
other comments) is left as written.

Commented fields:
- type: "bool" for an inferred flag (inference can't tell int from str);
- choices, default: as inferred;
- optional: as inferred, unless there is a default (declared or inferred).
A declared field gets no commented twin. The note line (only when there is
something to say) gives a kind the fields don't show (list, object,
unknown), the included template a variable comes from, and a reserved name.

Updating:
- an entry of a variable the template no longer uses gets `# unused`; an
  entry with only owned comments is removed;
- new variables (also from included templates) are appended in order of
  appearance;
- `connection` is set only when the block has none;
- without a block, one is inserted at the top of the file.

Entries written as inline tables (`x = { type = "int" }`) can't hold comments
and are left as they are.

Writing uses tomlkit, imported when needed.
"""

import fnmatch
import re
import tomllib
import warnings
from collections.abc import Iterable
from pathlib import Path
from typing import Any

from jinja2 import Environment

from query.definition import EXECUTION_KEYWORDS, Query
from query.errors import ParamError, ParamWarning
from query.params.analysis import InferredParam, ParamKind
from query.params.meta import DeclaredParam, QueryMeta, meta_span
from query.wrap.keywords import TRIGGERS


_FIELDS = ('type', 'choices', 'default', 'optional')
_NOTE = re.compile(r'(inferred:|reserved name\b|unused\b)')
_NOT_ANALYSED = 'not analysed: '
# Owned comment lines at the top of the block content.
_TOP = re.compile(r'\A(\s*?\n)((?:[ \t]*#[ \t]*' + _NOT_ANALYSED + r'[^\n]*\n)*)')
_BLANK_LINES = re.compile(r'\n{3,}')


def update_meta(
    text: str,
    *,
    connection: str | None = None,
    env: Environment | None = None,
) -> str:
    """
    `text` (a query file's contents) with its meta block added or updated
    from the analysis. See the module docstring.

    Raises:
    - ParamError: The existing block is not valid TOML or is misplaced.
    - TemplateError: The template has a syntax error.
    """
    import tomlkit

    query = Query.from_text(text, env)
    inferred = query.analyze()
    issues = query.check()
    blocking = [i for i in issues if i.code in ('invalid_toml', 'misplaced_meta')]
    if blocking:
        raise ParamError(query.name, issues=tuple(blocking))
    not_analysed = [i.message for i in issues if i.code == 'not_analysed']
    meta = query.meta

    span = meta_span(text)
    if span is None:
        lead, body = '\n', ''
    else:
        content = text[span[0]:span[1]]
        top = _TOP.match(content)
        lead = top.group(1) if top else ''
        body = content[top.end():] if top else content
        if not content.strip():
            lead, body = '\n', ''

    doc = tomlkit.parse(body)
    if connection is not None and 'connection' not in doc:
        doc.add('connection', connection)
    _update_parameters(doc, meta, inferred)

    new = tomlkit.dumps(doc)
    collapsed = _BLANK_LINES.sub('\n\n', new)
    if tomllib.loads(collapsed) == tomllib.loads(new):
        new = collapsed
    new = new.lstrip('\n') if lead.endswith('\n') else new
    top = ''.join(f"# {_NOT_ANALYSED}{message}\n" for message in not_analysed)
    content = lead + top + new
    if not content.endswith('\n'):
        content += '\n'

    if span is None:
        return '{# meta' + content + '#}\n' + text
    return text[:span[0]] + content + text[span[1]:]


def add_meta(
    path: Path | str,
    *,
    connection: str,
    exclude: Iterable[str] = (),
    env: Environment | None = None,
) -> list[Path]:
    """
    `update_meta` on a query file, or on every .sql file in a folder
    (recursively), written in place. `exclude`: glob patterns on the path
    relative to the folder (e.g. 'inc/*'). A file that can't be updated is
    skipped with a ParamWarning.

    Returns:
    - list[Path]: The files that changed.
    """
    path = Path(path)
    if path.is_dir():
        patterns = list(exclude)
        files = sorted(
            f for f in path.rglob('*.sql')
            if not any(fnmatch.fnmatch(f.relative_to(path).as_posix(), p) for p in patterns)
        )
    else:
        files = [path]
    changed = []
    for file in files:
        text = file.read_text(encoding='utf-8')
        try:
            new = update_meta(text, connection=connection, env=env)
        except Exception as e:
            if not path.is_dir():
                raise
            first = str(e).splitlines()[0] if str(e) else type(e).__name__
            warnings.warn(ParamWarning(f"{file}: not updated: {first}"), stacklevel=2)
            continue
        if new != text:
            file.write_text(new, encoding='utf-8')
            changed.append(file)
    return changed


# region parameters
def _update_parameters(doc: Any, meta: QueryMeta | None, inferred: dict[str, InferredParam]) -> None:
    import tomlkit
    from tomlkit.items import Table

    declared = meta.parameters if meta is not None else {}
    if 'parameters' not in doc:
        if not inferred:
            return
        doc.add('parameters', tomlkit.table(is_super_table=True))
    params = doc['parameters']
    if not isinstance(params, Table):
        return

    for name in list(params.keys()):
        entry = params[name]
        if not isinstance(entry, Table):
            continue
        lines = _lines(declared.get(name), inferred.get(name))
        _set_owned(entry, lines)
        if name not in inferred and _only_owned(entry):
            params.remove(name)

    for name, i in inferred.items():
        if name in params:
            continue
        entry = tomlkit.table()
        for line in _lines(None, i):
            entry.add(tomlkit.comment(line))
        params.add(name, entry)


def _lines(p: DeclaredParam | None, i: InferredParam | None) -> list[str]:
    """The owned comment lines (without '# ') for an entry."""
    if i is None:
        return ['unused']
    lines = []
    parts = []
    if i.kind in (ParamKind.LIST, ParamKind.OBJECT, ParamKind.UNKNOWN):
        parts.append(str(i.kind))
    if i.template is not None:
        parts.append(f"from {i.template}")
    note = f"inferred: {', '.join(parts)}" if parts else ''
    reserved = _reserved(i.name)
    if reserved:
        note = f"{note}; {reserved}" if note else reserved
    if note:
        lines.append(note)

    declared = p if p is not None else DeclaredParam(i.name)
    values: dict[str, Any] = {}
    if i.kind is ParamKind.FLAG and declared.type is None:
        values['type'] = 'bool'
    if i.choices is not None and declared.choices is None:
        values['choices'] = list(i.choices)
    if i.default is not None and declared.default is None:
        values['default'] = i.default
    if declared.optional is None and declared.default is None and i.default is None:
        values['optional'] = i.optional
    for field in _FIELDS:
        if field in values and (value := _toml(values[field])) is not None:
            lines.append(f"{field} = {value}")
    return lines


def _reserved(name: str) -> str:
    if name in TRIGGERS:
        return 'reserved name (library keyword)'
    if name in EXECUTION_KEYWORDS:
        return 'reserved name (keyword of execute_query)'
    return ''


def _toml(value: Any) -> str | None:
    """`value` as a one-line TOML value; None if it can't be written in a comment."""
    import tomlkit
    try:
        text = tomlkit.item(value).as_string()
    except Exception:
        return None
    if '\n' in text or '#}' in text:
        return None
    return text


# region comments
def _is_owned(comment: str) -> bool:
    """Whether a comment line (with its '#') is written by the helper."""
    text = comment.strip().removeprefix('#').strip()
    if _NOTE.match(text):
        return True
    key = text.split('=', 1)[0].strip()
    if key not in _FIELDS:
        return False
    try:
        return set(tomllib.loads(text)) == {key}
    except tomllib.TOMLDecodeError:
        return False


def _set_owned(entry: Any, lines: list[str]) -> None:
    """
    Replace the owned comments of `entry` (a tomlkit Table) with `lines`,
    after its last item. Removed items become Null placeholders, as
    tomlkit's own `remove` does, so the key index stays valid; new comments
    go before the trailing whitespace only, after every key.
    """
    import tomlkit
    from tomlkit.items import Comment, Null, Whitespace

    body = entry.value.body
    for index, (key, item) in enumerate(body):
        if key is None and isinstance(item, Comment) and _is_owned(item.as_string()):
            body[index] = (None, Null())
    at = len(body)
    while at > 0 and body[at - 1][0] is None and isinstance(body[at - 1][1], (Whitespace, Null)):
        at -= 1
    for offset, line in enumerate(lines):
        body.insert(at + offset, (None, tomlkit.comment(line)))


def _only_owned(entry: Any) -> bool:
    """Whether `entry` holds nothing but owned comments and whitespace."""
    from tomlkit.items import Comment, Null, Whitespace

    for key, item in entry.value.body:
        if key is not None:
            return False
        if isinstance(item, Comment) and not _is_owned(item.as_string()):
            return False
        if not isinstance(item, (Comment, Null, Whitespace)):
            return False
    return True
