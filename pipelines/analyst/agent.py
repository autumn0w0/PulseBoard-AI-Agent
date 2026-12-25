"""
Analyst chat bot: question → SQL → result → answer (+ chart / table / KPI),
or a dashboard edit ("make the type chart a pie", "move it to the top", "use green").

    question ─► plan (LLM, JSON: sql + visual) ─► sql_guard ─► run_readonly_query
                    ▲                                              │
                    └──────── error fed back, up to 2 retries ◄────┘
                                                                   ▼
                                    widget from the result (same shape as dashboard widgets)
                                                                   ▼
                                       answer (LLM, JSON: text + follow-up questions)

The planner returns kind = query | edit | reply. "edit" carries editor ops
(pipelines/dashboard/editor.py) that are applied to the saved dashboard; a rejected
edit is fed back like a failed query.

Every assistant message is stored in chat_messages with a payload:
    {"sql", "widget", "follow_ups", "error", "edit": {"changes", "ops"}}
`widget` is a dashboard widget (type, title, sql, encoding, data), so the UI draws it
with the same components and "Add to dashboard" just appends it to the spec.
"""
import copy
import re
import time
import uuid
from datetime import date, datetime
from typing import Any, Dict, List, Optional, Tuple

import sqlglot
from sqlalchemy import delete, select
from sqlglot import exp

from helpers.database.pg_models import ChatMessage, Dashboard, Project
from helpers.database.postgres import get_session, run_readonly_query
from helpers.llm.call_llm import call_llm_json
from helpers.logger import get_logger
from pipelines.analyst.sql_guard import UnsafeSQL, check_sql
from pipelines.dashboard.editor import PALETTES, UNDO_LIMIT, EditError, apply_ops, arrange, describe_for_llm
from pipelines.dashboard.generator import _column_stats
from pipelines.dashboard.widgets import DEFAULT_LAYOUT, to_json_value, unit_scale

logger = get_logger(__name__)

MAX_SQL_ATTEMPTS = 3          # first try + 2 fixes
HISTORY_TURNS = 6             # previous messages sent to the LLM
MAX_RESULT_ROWS = 500         # rows kept for display / storage
ANSWER_ROWS = 40              # rows shown to the LLM when writing the answer
QUESTION_MAX_CHARS = 1000

VISUALS = {"kpi", "bar", "horizontal_bar", "pie", "line", "area", "scatter", "heatmap", "table", "none"}
# result columns each visual needs (see analyst_sql.jinja)
REQUIRED = {
    "kpi": {"value"}, "bar": {"label", "value"}, "horizontal_bar": {"label", "value"},
    "pie": {"label", "value"}, "line": {"period", "value"}, "area": {"period", "value"},
    "scatter": {"x", "y"}, "heatmap": {"x", "y", "value"},
}
FORMATS = {"number", "currency", "percent"}


class ChatError(Exception):
    """Problem the user should see (no data, bad project...)."""


# ---------------------------------------------------------------------------
# Context
# ---------------------------------------------------------------------------
def _load_project(project_id: uuid.UUID) -> Dict[str, Any]:
    with get_session() as s:
        project = s.get(Project, project_id)
        if not project:
            raise ChatError("Project not found")
        if not project.dataset:
            raise ChatError("Upload data before asking questions")
        return {
            "id": project.id, "name": project.name, "domain": project.domain,
            "schema": project.schema_name, "row_count": project.dataset.row_count,
            "columns": project.dataset.columns,
            "dashboard": project.dashboard.spec if project.dashboard else None,
        }


def _sample_rows(schema: str, columns: List[Dict[str, Any]], n: int = 3) -> str:
    try:
        res = run_readonly_query(schema, f"SELECT * FROM data LIMIT {n}", max_rows=n)
    except Exception as e:  # never block a question on the preview
        logger.warning(f"Sample rows failed: {e}")
        return "(unavailable)"
    return _format_rows(res["columns"], res["rows"], max_rows=n)


def _cell(v: Any) -> str:
    v = to_json_value(v)
    if isinstance(v, float):
        return f"{v:.4g}" if abs(v) < 1 else f"{v:,.2f}".rstrip("0").rstrip(".")
    s = "" if v is None else str(v)
    return s if len(s) <= 60 else s[:57] + "…"


def _format_rows(columns: List[str], rows: List[List[Any]], max_rows: int) -> str:
    lines = [" | ".join(columns)]
    lines += [" | ".join(_cell(v) for v in r) for r in rows[:max_rows]]
    return "\n".join(lines)


def _history(project_id: uuid.UUID) -> List[Dict[str, str]]:
    """Last few turns as plain text for the LLM (assistant turns include the SQL they ran)."""
    with get_session() as s:
        msgs = s.scalars(
            select(ChatMessage).where(ChatMessage.project_id == project_id)
            .order_by(ChatMessage.created_at.desc()).limit(HISTORY_TURNS)
        ).all()
    out = []
    for m in reversed(msgs):
        content = m.content
        if m.role == "assistant" and m.payload and m.payload.get("sql"):
            content += f"\n(SQL used: {m.payload['sql']})"
        if m.role == "assistant" and m.payload and m.payload.get("added_widget_id"):
            content += f"\n(This answer was added to the dashboard as widget {m.payload['added_widget_id']})"
        if m.role == "assistant" and m.payload and (m.payload.get("edit") or {}).get("ops"):
            content += f"\n(Dashboard edit applied: {m.payload['edit']['ops']})"
        out.append({"role": m.role, "content": content})
    # history must start with a user turn for some providers
    while out and out[0]["role"] != "user":
        out.pop(0)
    return out


# ---------------------------------------------------------------------------
# LLM steps
# ---------------------------------------------------------------------------
def _plan(ctx: Dict[str, Any], question: str, history: List[Dict[str, str]],
          sample: str, error: Optional[str] = None, previous_sql: Optional[str] = None,
          previous_ops: Optional[Any] = None) -> Dict[str, Any]:
    dashboard = None
    if ctx.get("dashboard"):
        try:
            dashboard = describe_for_llm(ctx["dashboard"], ctx["columns"])
        except Exception as e:  # never block a question on the dashboard summary
            logger.warning(f"Dashboard summary failed: {e}")
    plan = call_llm_json(
        "analyst_sql.jinja",
        message_history=history,
        context_variables={
            "project_name": ctx["name"], "domain": ctx["domain"], "row_count": ctx["row_count"],
            "columns": [{**c, "stats": _column_stats(c)} for c in ctx["columns"]],
            "sample": sample, "question": question,
            "error": error, "previous_sql": previous_sql, "previous_ops": previous_ops,
            "dashboard": dashboard,
            "theme": ((ctx.get("dashboard") or {}).get("theme") or {}).get("palette") or "default",
            "palettes": list(PALETTES),
            "can_undo": bool((ctx.get("dashboard") or {}).get("undo")),
        },
    )
    if isinstance(plan, list) and plan and isinstance(plan[0], dict):
        plan = plan[0]
    if not isinstance(plan, dict):
        raise ValueError("Planner did not return a JSON object")
    return plan


def _answer(ctx: Dict[str, Any], question: str, sql: str, result: Dict[str, Any]) -> Dict[str, Any]:
    units = ", ".join(c["original_name"] for c in ctx["columns"]
                      if re.search(r"[(\[]|million|thousand|billion|usd|eur|\$|%", c["original_name"], re.I))
    rows = result["rows"]
    try:
        out = call_llm_json(
            "analyst_answer.jinja",
            context_variables={
                "project_name": ctx["name"], "domain": ctx["domain"], "row_count": ctx["row_count"],
                "units": units, "question": question, "sql": sql,
                "result": _format_rows(result["columns"], rows, ANSWER_ROWS) if rows else "(no rows)",
                "total_rows": len(rows), "truncated": len(rows) > ANSWER_ROWS,
                "shown_rows": min(len(rows), ANSWER_ROWS),
                "limited_to": _hit_limit(sql, len(rows)),
            },
        )
        if isinstance(out, dict) and isinstance(out.get("answer"), str) and out["answer"].strip():
            follow = [f for f in out.get("follow_ups") or [] if isinstance(f, str) and f.strip()][:3]
            return {"answer": out["answer"].strip(), "follow_ups": follow}
    except Exception as e:
        logger.warning(f"Answer step failed, using plain summary: {e}")
    return {"answer": _plain_summary(result), "follow_ups": []}


def _limit_of(tree: exp.Expression) -> Optional[int]:
    limit = tree.args.get("limit")
    n = limit.expression if limit is not None else None
    return int(n.name) if isinstance(n, exp.Literal) and n.name.isdigit() else None


def _hit_limit(sql: str, rows: int) -> Optional[int]:
    """The query's LIMIT when it was reached, i.e. when the result is probably only part of the data."""
    try:
        n = _limit_of(sqlglot.parse_one(sql, read="postgres"))
    except sqlglot.errors.SqlglotError:
        return None
    return n if n and n > 1 and rows >= n else None


# hour of day, day of week, month of year
_CYCLE = re.compile(r"EXTRACT\(\s*(HOUR|DOW|ISODOW|MONTH)\b|DATE_PART\(\s*'(HOUR|DOW|ISODOW|MONTH)'|"
                    r"'(FM)?(HH24(:00|:MI)?|HH12.*|DY|DAY|MON|MONTH)'", re.I)


def _whole_cycle(sql: str, question: str) -> str:
    """
    Drop a default LIMIT from "by hour / weekday / month" results: with 10 of 24 hours, the missing
    ones look like zero. A number the user asked for ("top 5 hours") is kept.
    """
    if re.search(r"\d|\b(top|two|three|four|five|six|ten)\b", question, re.I):
        return sql
    try:
        tree = sqlglot.parse_one(sql, read="postgres")
    except sqlglot.errors.SqlglotError:
        return sql
    if not isinstance(tree, exp.Select) or not tree.args.get("group") or (_limit_of(tree) or 0) < 5:
        return sql
    if not any(_CYCLE.search(e.sql(dialect="postgres")) for e in tree.expressions):
        return sql
    tree.set("limit", None)
    return tree.sql(dialect="postgres")


def _plain_summary(result: Dict[str, Any]) -> str:
    rows, cols = result["rows"], result["columns"]
    if not rows:
        return "No matching data was found."
    if len(rows) == 1 and len(cols) <= 3:
        return "Result: " + ", ".join(f"{c} = **{_cell(v)}**" for c, v in zip(cols, rows[0]))
    return f"Here are the results ({len(rows)} rows)."


# ---------------------------------------------------------------------------
# Result → widget
# ---------------------------------------------------------------------------
def _looks_like_time(values: List[Any]) -> bool:
    vals = [v for v in values if v is not None][:20]
    if not vals:
        return False
    if all(isinstance(v, (date, datetime)) for v in vals):
        return True
    return all(isinstance(v, str) and re.match(r"^\d{4}-\d{2}(-\d{2})?", v) for v in vals)


def _pretty(name: str) -> str:
    return name.replace("_", " ").strip().capitalize()


def build_widget(plan: Dict[str, Any], sql: str, result: Dict[str, Any],
                 columns: Optional[List[Dict[str, Any]]] = None) -> Optional[Dict[str, Any]]:
    """Turn a query result into a dashboard-style widget, or None when nothing should be drawn."""
    cols = result["columns"]
    rows = [[to_json_value(v) for v in r] for r in result["rows"]]
    if not rows:
        return None
    visual = str(plan.get("visual") or "table").lower()
    if visual not in VISUALS:
        visual = "table"
    fmt = plan.get("value_format") if plan.get("value_format") in FORMATS else "number"
    title = str(plan.get("title") or "Result")[:80]
    colset = set(cols)

    # Fall back when the query doesn't have the columns the visual needs
    if visual in REQUIRED and not REQUIRED[visual] <= colset:
        visual = "kpi" if len(rows) == 1 and len(cols) <= 2 and any(
            isinstance(v, (int, float)) for v in rows[0]) else "table"
    if visual == "kpi" and len(rows) != 1:
        visual = "table"
    if visual == "none":
        if len(rows) == 1 and len(cols) == 1:
            visual = "kpi"
        elif len(rows) > 1 or len(cols) > 2:
            visual = "table"
        else:
            return None

    widget: Dict[str, Any] = {"type": visual, "title": title, "sql": sql, "source": "chat"}

    if visual == "kpi":
        row = dict(zip(cols, rows[0]))
        if "value" not in row:  # single unnamed column / (label, number) pair
            nums = [c for c in cols if isinstance(row[c], (int, float))]
            texts = [c for c in cols if c not in nums]
            row = {"value": row[nums[0]] if nums else row[cols[0]], "label": row[texts[0]] if texts and nums else None}
            # keep the stored SQL valid for the dashboard: alias columns as value / label
            widget["sql"] = (f"SELECT {_q(nums[0] if nums else cols[0])} AS value"
                             + (f", {_q(texts[0])} AS label" if texts and nums else "")
                             + f" FROM ({sql}) AS q")
        widget.update(kind="chat", format=fmt, subtitle=plan.get("y_label") or None,
                      data={"value": row.get("value"), "label": row.get("label")})
        scale, measure = value_scale(widget["sql"], columns or []) if fmt != "percent" else (1, None)
        if scale > 1:
            widget.update(scale=scale, measure=measure)
        return widget

    data = {"columns": cols, "rows": rows[:MAX_RESULT_ROWS]}
    x_label, y_label = plan.get("x_label") or "", plan.get("y_label") or ""

    if visual in ("bar", "horizontal_bar", "pie"):
        series = "series" if "series" in colset and visual != "pie" else None
        encoding = {"x": "label", "y": "value", "series": series, "format": fmt,
                    "x_type": "time" if _looks_like_time([r[cols.index("label")] for r in rows]) else "category",
                    "x_label": x_label or "Category", "y_label": y_label or "Value"}
        if visual == "pie":
            widget["limit"] = 8
    elif visual in ("line", "area"):
        encoding = {"x": "period", "y": "value", "series": "series" if "series" in colset else None,
                    "x_type": "time", "format": fmt, "x_label": x_label or "Period", "y_label": y_label or "Value"}
        if all(isinstance(r[cols.index("period")], int) for r in rows):
            encoding["time_grain"] = "year"
    elif visual == "scatter":
        encoding = {"x": "x", "y": "y", "label": "label" if "label" in colset else None, "x_type": "number",
                    "format": fmt, "x_label": x_label or "X", "y_label": y_label or "Y"}
    elif visual == "heatmap":
        encoding = {"x": "x", "y": "y", "value": "value", "format": fmt,
                    "x_label": x_label or "X", "y_label": y_label or "Y"}
    else:  # table
        encoding = {"columns": cols, "column_labels": [_pretty(c) for c in cols], "format": fmt}

    if visual != "table" and fmt != "percent":
        scale, _ = value_scale(sql, columns or [], "y" if visual == "scatter" else "value")
        if scale > 1:
            encoding["scale"] = scale
        if visual == "scatter" and (xs := value_scale(sql, columns or [], "x")[0]) > 1:
            encoding["x_scale"] = xs
    widget.update(encoding=encoding, data=data)
    if result.get("truncated") or len(rows) > MAX_RESULT_ROWS:
        widget["truncated"] = True
    return widget


def value_scale(sql: str, columns: List[Dict[str, Any]], alias: str = "value") -> Tuple[int, Optional[str]]:
    """
    When the `value` column is built from a column stored in millions ("Box Office (M)"), return
    (1_000_000, column name) so the UI shows real units — same idea as the dashboard's scale hint.
    Counts and ratios between columns are left alone.
    """
    try:
        tree = sqlglot.parse_one(sql, read="postgres")
    except Exception:
        return 1, None
    select = tree if isinstance(tree, exp.Select) else tree.find(exp.Select)
    if select is None:
        return 1, None
    target = next((e for e in select.expressions if e.alias_or_name.lower() == alias), None)
    if target is None or target.find(exp.Count) or target.find(exp.Div):
        return 1, None
    by_name = {c["name"]: c for c in columns}
    used = {col.name for col in target.find_all(exp.Column) if col.name in by_name}
    # value computed in a CTE: look at the columns of the whole query instead
    if not used and isinstance(target.unalias(), exp.Column):
        used = {col.name for col in tree.find_all(exp.Column) if col.name in by_name
                and by_name[col.name].get("semantic") == "measure"}
    scales = {unit_scale(by_name[n]) for n in used}
    if len(scales) == 1 and (scale := scales.pop()) > 1:
        return scale, next(iter(used))
    return 1, None


def _q(name: str) -> str:
    return '"' + name.replace('"', '""') + '"'


# ---------------------------------------------------------------------------
# Main entry
# ---------------------------------------------------------------------------
def _run_with_retries(ctx: Dict[str, Any], question: str, history: List[Dict[str, str]]
                      ) -> Tuple[Dict[str, Any], Optional[str], Optional[Dict[str, Any]], Optional[str]]:
    """
    Returns (plan, sql, result, error). sql/result are None for plain replies, edits, or when
    every try failed. For an applied edit, plan["applied"] = {"changes", "ops"}.
    """
    sample = _sample_rows(ctx["schema"], ctx["columns"])
    error = sql = ops = None
    plan: Dict[str, Any] = {}
    for attempt in range(1, MAX_SQL_ATTEMPTS + 1):
        plan = _plan(ctx, question, history, sample, error=error, previous_sql=sql, previous_ops=ops)
        if plan.get("kind") == "edit":
            ops, sql = plan.get("ops"), None
            if isinstance(ops, dict):
                ops = [ops]
            try:
                if not ctx.get("dashboard"):
                    raise EditError("There's no dashboard yet — upload data to build one first")
                done = apply_ops(ctx["id"], ops if isinstance(ops, list) else [])
                plan["applied"] = {"changes": done["changes"], "ops": ops}
                return plan, None, None, None
            except EditError as e:
                error = f"Edit rejected: {e}"
                if "no dashboard" in str(e).lower() or "nothing to undo" in str(e).lower():
                    break
            logger.warning(f"Dashboard edit attempt {attempt} failed: {error}")
            continue
        ops = None
        if plan.get("kind") == "reply" or (not plan.get("sql") and plan.get("reply")):
            return plan, None, None, None
        sql = str(plan.get("sql") or "")
        try:
            sql = check_sql(_whole_cycle(check_sql(sql), question))
            result = run_readonly_query(ctx["schema"], sql, max_rows=MAX_RESULT_ROWS)
            logger.info(f"Analyst SQL ok on attempt {attempt}")
            return plan, sql, result, None
        except UnsafeSQL as e:
            error = f"Query rejected: {e}"
        except Exception as e:  # DB error: syntax, unknown column, timeout...
            error = _db_error(e)
        logger.warning(f"Analyst SQL attempt {attempt} failed: {error}")
    return plan, sql, None, error


def _db_error(e: Exception) -> str:
    orig = getattr(e, "orig", None)
    msg = str(orig or e).strip().splitlines()
    text = " ".join(line for line in msg if not line.startswith(("[SQL", "(Background")))
    if "statement timeout" in text:
        return "The query took too long (timeout). Use a simpler aggregation."
    return text[:400]


def ask(project_id: uuid.UUID, question: str) -> Dict[str, Any]:
    """Answer one question, store both messages, return the assistant message."""
    question = (question or "").strip()[:QUESTION_MAX_CHARS]
    if not question:
        raise ChatError("Ask a question")
    ctx = _load_project(project_id)
    history = _history(project_id)
    started = time.time()

    with get_session() as s:
        s.add(ChatMessage(project_id=project_id, role="user", content=question))

    payload: Dict[str, Any] = {"sql": None, "widget": None, "follow_ups": [], "error": None}
    try:
        plan, sql, result, error = _run_with_retries(ctx, question, history)
        if plan.get("applied"):
            changes = plan["applied"]["changes"]
            content = (changes[0] + "." if len(changes) == 1
                       else "Done:\n" + "\n".join(f"- {c}" for c in changes))
            payload["edit"] = plan["applied"]
        elif plan.get("kind") == "edit":
            reason = (error or "").removeprefix("Edit rejected: ")
            content = f"Sorry — I couldn't change the dashboard. {reason}".strip()
            payload["error"] = error
        elif sql is None and error is None:
            content = str(plan.get("reply") or "Could you rephrase that as a question about your data?")
        elif result is None:
            content = ("Sorry — I couldn't build a working query for that. "
                       "Try naming the columns you mean, or ask it a different way.")
            payload.update(sql=sql, error=error)
        else:
            written = _answer(ctx, question, sql, result)
            content = written["answer"]
            payload.update(sql=sql, widget=build_widget(plan, sql, result, ctx["columns"]), follow_ups=written["follow_ups"])
    except Exception as e:  # LLM down etc.
        logger.error(f"Analyst failed: {e}")
        content = "Sorry — the AI service isn't responding right now. Please try again in a moment."
        payload["error"] = "AI service unavailable"
    payload["duration_ms"] = int((time.time() - started) * 1000)

    with get_session() as s:
        msg = ChatMessage(project_id=project_id, role="assistant", content=content, payload=payload)
        s.add(msg)
        s.flush()
        s.refresh(msg)
        return message_out(msg)


# ---------------------------------------------------------------------------
# History / dashboard helpers used by the API
# ---------------------------------------------------------------------------
def message_out(m: ChatMessage) -> Dict[str, Any]:
    payload = m.payload or {}
    return {
        "id": str(m.id), "role": m.role, "content": m.content,
        "created_at": m.created_at.isoformat() if m.created_at else None,
        "sql": payload.get("sql"), "widget": payload.get("widget"),
        "follow_ups": payload.get("follow_ups") or [], "error": payload.get("error"),
        "added_widget_id": payload.get("added_widget_id"),
        "edit": {"changes": payload["edit"]["changes"]} if payload.get("edit") else None,
    }


def list_messages(project_id: uuid.UUID, limit: int = 100) -> List[Dict[str, Any]]:
    with get_session() as s:
        msgs = s.scalars(
            select(ChatMessage).where(ChatMessage.project_id == project_id)
            .order_by(ChatMessage.created_at.desc()).limit(limit)
        ).all()
        return [message_out(m) for m in reversed(msgs)]


def clear_messages(project_id: uuid.UUID) -> int:
    with get_session() as s:
        return s.execute(delete(ChatMessage).where(ChatMessage.project_id == project_id)).rowcount


def add_to_dashboard(project_id: uuid.UUID, message_id: uuid.UUID) -> Dict[str, Any]:
    """Append the chart / KPI from a chat answer to the project's dashboard."""
    with get_session() as s:
        msg = s.get(ChatMessage, message_id)
        if not msg or msg.project_id != project_id or msg.role != "assistant":
            raise ChatError("Message not found")
        payload = dict(msg.payload or {})
        if payload.get("added_widget_id"):
            return {"widget_id": payload["added_widget_id"], "already_added": True}
        w = payload.get("widget")
        if not w:
            raise ChatError("This answer has nothing to add to the dashboard")

        widget = {k: v for k, v in w.items() if k not in ("data", "truncated")}
        widget["id"] = f"c{uuid.uuid4().hex[:8]}"
        widget["layout"] = dict(DEFAULT_LAYOUT.get(widget["type"], {"w": 6, "h": 4}))

        project = s.get(Project, project_id)
        if project.dashboard is None:
            project.dashboard = Dashboard(spec={
                "widgets": [], "generated_by": "chat",
                "generated_at": datetime.now().astimezone().isoformat(), "skipped": [],
            })
        old_spec = project.dashboard.spec or {}
        spec = copy.deepcopy(old_spec)
        before = {k: v for k, v in copy.deepcopy(old_spec).items() if k != "undo"}
        spec["widgets"] = spec.get("widgets", []) + [widget]
        arrange(spec)
        spec["undo"] = (list(old_spec.get("undo") or []) + [before])[-UNDO_LIMIT:]
        project.dashboard.spec = spec
        if project.status in ("uploaded", "empty"):
            project.status = "ready"

        payload["added_widget_id"] = widget["id"]
        msg.payload = payload  # new dict → SQLAlchemy sees the change
        return {"widget_id": widget["id"], "already_added": False}


# ---------------------------------------------------------------------------
# Starter questions (no LLM — instant)
# ---------------------------------------------------------------------------
def suggested_questions(columns: List[Dict[str, Any]], limit: int = 5) -> List[str]:
    from pipelines.dashboard.kpis import _groupers, _measures, _time_col

    def name(c):
        return c["original_name"]

    measures = _measures(columns)
    groupers = _groupers(columns)
    labels = [c for c in columns if c.get("semantic") == "label"]
    time_col = _time_col(columns)
    m = measures[0] if measures else None
    m2 = measures[1] if len(measures) > 1 else None
    cats = [g for g in groupers if g.get("semantic") in ("category", "geo")]
    out: List[str] = []
    if m and cats:
        out.append(f"Which {name(cats[0])} has the highest total {name(m)}?")
    if m and time_col:
        out.append(f"How has {name(m)} changed over time?")
    elif time_col:
        out.append("How has the number of records changed over time?")
    if m and labels:
        out.append(f"Top 10 {name(labels[0])} by {name(m)}")
    if m and len(cats) > 1:
        out.append(f"Show the share of {name(m)} by {name(cats[1])} as a pie chart")
    elif m and cats:
        out.append(f"Show the share of {name(m)} by {name(cats[0])} as a pie chart")
    if m and m2:
        out.append(f"Is there a relationship between {name(m)} and {name(m2)}?")
    if m:
        out.append(f"What is the average {name(m)}?")
    if cats:
        out.append(f"How many rows are there for each {name(cats[0])}?")
    seen, uniq = set(), []
    for q in out:
        if q not in seen:
            seen.add(q)
            uniq.append(q)
    return uniq[:limit]
