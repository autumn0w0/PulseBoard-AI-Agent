# PulseBoard — product vision & roadmap (1 Dec 2026)

## Vision
1. Data goes in (upload)
2. A web dashboard is generated: all chart types (bar, line, pie, map, scatter, heatmap…) + KPI stat cards ("most profitable month", "most watched movie", totals, growth)
3. A chat bot that answers any question about the data like a data analyst
4. Dashboard can be downloaded as a tabular file (Excel)

## Where the code stands
| Pillar | Today | Gap |
|---|---|---|
| Upload | CSV/Excel/JSON → Mongo | OK; add size limits, multi-sheet Excel |
| Charts | LLM suggests bar/line/pie/scatter/heatmap/histogram/geo_map; Mongo aggregations compute data; Streamlit renders with Plotly | Geo map has no render path in UI; no box plot pipeline; slow synchronous pipeline |
| KPI cards | Not present | New: deterministic KPI engine + LLM picks which matter |
| Analyst bot | Only count/sum/avg/min/max/group_by_count/filter on Mongo | No time trends, top-N, multi-step, comparisons; can't return tables/charts |
| Export | Not present | New: Excel export (KPI sheet + one sheet per chart + raw data) |
| Frontend | Streamlit; PulseBoard-UI repo empty | Real web frontend |

## Target design
- **Database: PostgreSQL (decided 1 Dec 2026)** — Docker `pulseboard-postgres`, port 5434, db `pulseboard`. MongoDB + Weaviate removed.
  - Uploaded data → one schema per project (e.g. `proj_uid001pj001`), table `data`, typed columns from profiling.
  - Every chart, KPI and bot answer is a SQL query against that schema.
  - Bot/widget SQL runs as a read-only role, `search_path` locked to the project schema, `statement_timeout` set.
  - Users, projects, dashboard specs, chat history in Postgres (SQLAlchemy + Alembic).
  - If vector search is ever needed: `pgvector` in the same DB.
- **Dashboard spec:** one JSON doc per project = list of widgets `{type: kpi|bar|line|pie|map|table…, title, sql, encoding}`. Generated once, stored in Postgres (JSONB), editable.
- **Generation:** profile columns with code → one LLM call with JSON schema returns widgets → validate each SQL by running it → drop failures.
- **Bot:** text-to-SQL agent with schema + sample rows, read-only, retry on error; answers with text + optional table/chart ("add to dashboard").
- **Export:** run every widget's SQL → openpyxl workbook (Summary/KPIs, one sheet per chart, Raw data).
- **Jobs:** Redis queue, progress status polled by the frontend.
- **Frontend:** Next.js + Recharts/ECharts (maps) + grid layout.

## Phases
1. Backend core: ✅ Postgres + upload → project schema, ✅ Mongo/Weaviate removed, ✅ google-genai, ✅ dashboard generator (KPI engine + chart compiler + Gemini plan + rules fallback), ✅ background jobs, ✅ Excel export.
2. ✅ Analyst bot v2 (text-to-SQL).
3. ✅ Frontend (React + Vite) in PulseBoard-UI.
4. ✅ Personalisation: change chart type / colour / theme / size / position / title, remove, undo — from the widget menu, drag & drop, or by asking the chat ("make the type chart a pie"). `pipelines/dashboard/editor.py`, `POST /api/projects/{id}/dashboard/edit`, `/undo`.
5. Auth, secrets cleanup, tests, Langfuse tracing.
