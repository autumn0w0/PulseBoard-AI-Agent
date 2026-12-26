# PulseBoard — product vision & roadmap

_Last updated: 26 Dec 2026_

## Vision
1. Data goes in (upload CSV / Excel / JSON)
2. A web dashboard is generated: all chart types (bar, line, pie, map, scatter, heatmap…) + KPI stat cards
   ("most profitable month", "most watched movie", totals, growth)
3. A chat bot answers any question about the data like a data analyst
4. The user can personalise the dashboard — by hand or just by asking the chat bot
5. The dashboard can be downloaded as Excel

## Architecture
- **PostgreSQL** for everything. Each project's upload becomes a real table in its own schema (`p_<12 hex>.data`).
  Every chart, KPI and chat answer comes from a SQL query on it, run read-only (role `pulseboard_reader`, schema-locked, time limit).
- **Data layers** — raw copy on disk (Parquet) → cleaned `data` table → `summary` (stored dashboard results, emptied by every
  load). DuckDB processes CSV / TSV from disk; adding rows re-runs the same steps on the combined raw copies.
- **Dashboard spec** — one JSON document per project (widgets, theme, layout mode, undo stack); it holds no data.
- **Generation** — KPIs computed in code → one Gemini call picks KPIs + charts → each chart compiled to SQL from real
  column names and validated → rule-based fallback when the AI fails.
- **Chat** — text-to-SQL with a sqlglot safety check and error-feedback retries; can also edit the dashboard.
- **Frontend** — React + Vite + shadcn/ui + Plotly ([PulseBoard-UI](https://github.com/autumn0w0/PulseBoard-UI)).

## Phases
1. ✅ **Backend core** — Postgres, upload → project schema, dashboard generator (KPI engine + chart compiler + Gemini plan
   + rules fallback), background jobs, Excel export. MongoDB and Weaviate removed; LLM layer on `google-genai`.
2. ✅ **AI data analyst** — text-to-SQL chat with answers, charts, follow-ups, "Add to dashboard".
3. ✅ **Frontend** — projects, upload, dashboard, data view, Ask AI.
4. ✅ **Personalisation** — chart type, colour, colour theme, width, position, title, remove, undo; from the widget menu,
   drag & drop, or the chat ("make the type chart a pie"). `pipelines/dashboard/editor.py`.
5. ⏳ **Data pipeline**
   - ✅ Large files: CSV / TSV up to 2 GB in the background (chunked upload → Parquet raw layer → DuckDB → Postgres)
   - ✅ Data quality report (unreadable values, duplicates, placeholders, blanks) and load history with column changes
   - ✅ Summary layer (stored dashboard results per data version); append / upsert with a key column
   - ✅ Copy any project to BigQuery, with every column checked
   - Import from another database or BigQuery
6. ⏳ **Security & quality**
   - Rotate the old MongoDB Atlas credentials that are in git history
   - Authentication (JWT) and ownership checks on every project route
   - More tests (API, generator), Langfuse tracing for LLM calls

## Ideas (not planned yet)
- Derived KPIs (ratios, filtered sums, YoY growth); unpivot wide-format files at upload
- Chat: streaming answers, maps in answers, multi-step "why did X change" analysis
- Personalisation: custom colour picker, chart height, sort order / top-N via chat
- Job queue on Redis so builds survive API restarts
