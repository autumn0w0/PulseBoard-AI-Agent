"""
Static safety check for SQL written by the analyst bot.

run_readonly_query() already gives us a read-only transaction, a read-only role,
search_path locked to the project schema and a timeout. That stops writes and
runaway queries, but the reader role can SELECT from EVERY project schema, so a
query like `SELECT * FROM p_0123456789ab.data` would read someone else's data.

This module closes that gap before the query is run:
  - exactly one statement, and it must be a SELECT (WITH … SELECT / UNION are fine)
  - every table referenced is `data` or a CTE defined in the query — no schema
    qualifiers, no system catalogs
  - no functions that run SQL by name, read server files or change settings
"""
import re
from typing import Set

import sqlglot
from sqlglot import exp


class UnsafeSQL(ValueError):
    """Query rejected before it reached the database."""


# Functions that can execute arbitrary SQL, read files / settings, or talk to other DBs
_BLOCKED_FUNC = re.compile(
    r"^(pg_|lo_|dblink|query_to_xml|table_to_xml|cursor_to_xml|schema_to_xml|database_to_xml|"
    r"query_to_json|set_config|current_setting|txid_|has_.*_privilege|copy$)",
    re.IGNORECASE,
)
# Belt and braces: same names anywhere in the raw text (covers anything the parser treats oddly)
_BLOCKED_TEXT = re.compile(
    r"\b(pg_[a-z_]*|information_schema|dblink\w*|\w+_to_xml\w*|set_config|current_setting|lo_\w+)\b"
    r"|\bp_[0-9a-f]{12}\b",
    re.IGNORECASE,
)
_ALLOWED_TABLES = {"data"}


def _cte_names(tree: exp.Expression) -> Set[str]:
    return {cte.alias_or_name.lower() for cte in tree.find_all(exp.CTE)}


def check_sql(sql: str) -> str:
    """Return the cleaned SQL (no trailing semicolon) or raise UnsafeSQL."""
    cleaned = (sql or "").strip().rstrip(";").strip()
    if not cleaned:
        raise UnsafeSQL("Empty query")
    if ";" in re.sub(r"'(?:[^']|'')*'", "''", cleaned):  # semicolons outside string literals
        raise UnsafeSQL("Only one statement is allowed")
    if m := _BLOCKED_TEXT.search(re.sub(r"'(?:[^']|'')*'", "''", cleaned)):
        raise UnsafeSQL(f"Not allowed in queries: {m.group(0)}")

    try:
        statements = [s for s in sqlglot.parse(cleaned, read="postgres") if s is not None]
    except sqlglot.errors.ParseError as e:
        raise UnsafeSQL(f"Could not parse SQL: {str(e).splitlines()[0]}")
    if len(statements) != 1:
        raise UnsafeSQL("Only one statement is allowed")
    tree = statements[0]
    if not isinstance(tree, exp.Query):
        raise UnsafeSQL("Only SELECT queries are allowed")
    for bad in (exp.Insert, exp.Update, exp.Delete, exp.Create, exp.Drop, exp.Alter, exp.Command, exp.Lock):
        if tree.find(bad):
            raise UnsafeSQL("Only SELECT queries are allowed")
    if tree.find(exp.Into):
        raise UnsafeSQL("SELECT INTO is not allowed")

    allowed = _ALLOWED_TABLES | _cte_names(tree)
    for table in tree.find_all(exp.Table):
        if table.args.get("db") or table.args.get("catalog"):
            raise UnsafeSQL("Use the table `data` without a schema name")
        name = table.name.lower()
        if not name:  # table-valued function, e.g. generate_series(...)
            continue
        if name not in allowed:
            raise UnsafeSQL(f"Unknown table {table.name!r} — the only table is `data`")

    for func in tree.find_all(exp.Func):
        name = func.name if isinstance(func, exp.Anonymous) else func.sql_name()
        if name and _BLOCKED_FUNC.match(name):
            raise UnsafeSQL(f"Function not allowed: {name}")

    return cleaned
