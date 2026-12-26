# PulseBoard AI Agent (backend)

Upload a data file → get a dashboard built by AI → ask an AI data analyst about it → personalise it → download it as Excel.

This repo is the **API**. The web app is in [PulseBoard-UI](https://github.com/autumn0w0/PulseBoard-UI) — you need both.

**Stack:** FastAPI · PostgreSQL 17 (users, projects, dashboards, chat and the uploaded data itself) · Gemini via `google-genai` (Cohere as fallback) · DuckDB + Parquet (file processing) · SQLAlchemy + Alembic · sqlglot

```
CSV / TSV / Excel / JSON
        │  background job
        ▼
 raw copy on disk ──► DuckDB / pandas ──► data ──► summary ──► dashboard, Excel export
                     types · cleaning ·  (Postgres, one schema per project)
                     quality checks         └────► Ask AI (text-to-SQL)
```

---

## Quick start

### 1. Prerequisites

| Tool | Version | Check |
|---|---|---|
| Python | 3.14 (3.12 / 3.13 also work) | `python3 --version` |
| Docker Desktop | any recent | `docker compose version` |
| Node.js (for the UI) | 20.19+ or 22.12+ | `node --version` |
| Gemini API key | free at https://aistudio.google.com/apikey | |

A Cohere key (https://dashboard.cohere.com/api-keys) is optional — it's only used when a Gemini call fails.

### 2. Backend

```bash
git clone https://github.com/autumn0w0/PulseBoard-AI-Agent.git
cd PulseBoard-AI-Agent

# Python environment
python3 -m venv venv
source venv/bin/activate            # Windows: venv\Scripts\activate
pip install --upgrade pip
pip install -r requirements.txt

# Config — then open .env and set GEMINI_API_KEY (and COHERE_API_KEY if you have one)
cp env.example .env

# Postgres (+ Redis) in Docker
docker compose up -d
docker compose ps                   # wait until postgres says "healthy"

# Create the tables and the read-only role
alembic upgrade head

# Run the API
python -m ai_agents.main
```

Check it: **http://localhost:8000/health** should say `"database": "ok"`, and **http://localhost:8000/docs** shows every endpoint.

### 3. Frontend

In a second terminal:

```bash
git clone https://github.com/autumn0w0/PulseBoard-UI.git
cd PulseBoard-UI
npm install
npm run dev                         # http://localhost:3000
```

Open **http://localhost:3000**, sign up, create a project and drop a CSV / Excel / JSON file on it.
A dashboard is ready in under a minute. Then try the **Ask AI** tab.

### Every day after that

```bash
cd PulseBoard-AI-Agent && docker compose up -d && source venv/bin/activate && python -m ai_agents.main
cd PulseBoard-UI && npm run dev
```

### After pulling an update

```bash
pip install -r requirements.txt     # new packages
alembic upgrade head                # new tables / columns
```

Then restart the API. In PulseBoard-UI, run `npm install`.

---

## Configuration (`.env`)

| Variable | Default | |
|---|---|---|
| `GEMINI_API_KEY` | — | **required** |
| `COHERE_API_KEY` | — | optional fallback LLM |
| `OPENAI_API_KEY`, `TOGETHER_API_KEY` | — | only if you switch providers in `helpers/llm/config.yml` |
| `APP_HOST` / `APP_PORT` | `0.0.0.0` / `8000` | API address |
| `FRONTEND_URL` | `http://localhost:3000` | browser origins allowed to call the API (CORS), comma-separated |
| `DATABASE_URL` | `postgresql+psycopg://pulseboard:pulseboard@localhost:5434/pulseboard` | |
| `POSTGRES_USER` / `_PASSWORD` / `_DB` / `_PORT` | `pulseboard` / `pulseboard` / `pulseboard` / `5434` | used by `docker compose` |
| `QUERY_TIMEOUT_MS` | `10000` | time limit for any chart / KPI / chat query |
| `MAX_UPLOAD_MB` | `2048` | size limit for CSV / TSV |
| `MAX_SPREADSHEET_MB` | `50` | size limit for Excel / JSON (opened in memory) |
| `INGEST_MEMORY_LIMIT` | `1GB` | memory DuckDB may use per upload; beyond that it uses the disk |
| `STORAGE_DIR` | `./storage` | raw copies of uploads |
| `BIGQUERY_PROJECT` | — | Google Cloud project for **Send to BigQuery**; empty = off |
| `BIGQUERY_DATASET` / `BIGQUERY_LOCATION` | `pulseboard` / `US` | where the copies go |
| `REDIS_PORT`, `REDIS_URL` | `6390` | started by Docker, not used by the code yet (jobs run in-process) |
| `LOG_LEVEL`, `DEBUG` | `info`, `true` | |

Models live in `helpers/llm/config.yml` (primary `gemini-3.5-flash-lite`, fallback Cohere `command-a-03-2025`).

### Docker

| Container | Host port | |
|---|---|---|
| `pulseboard-postgres` | 5434 | GUI login (pgAdmin, TablePlus…): host `localhost`, port `5434`, user / password / db `pulseboard` |
| `pulseboard-redis` | 6390 | reserved for a future job queue |

```bash
docker compose logs -f postgres     # logs
docker compose stop                 # stop, keep data
docker compose down -v              # delete everything INCLUDING all data (raw copies stay in ./storage)
```

### Troubleshooting

| Problem | Fix |
|---|---|
| UI says "Can't reach the API" | Is `python -m ai_agents.main` running? Is the UI's `VITE_API_URL` right? |
| Browser shows CORS errors | The UI must run on a URL listed in `FRONTEND_URL` (default port 3000) |
| `/health` says database unreachable | `docker compose up -d`, then check `DATABASE_URL` uses port 5434 |
| "The database needs an update", `relation "…" does not exist` / `role "pulseboard_reader" does not exist` | Run `alembic upgrade head` |
| "This data was uploaded before PulseBoard kept a raw copy" | Upload the full file once with **Replace everything**; after that you can add rows |
| Port 5434 or 6390 already in use | Change `POSTGRES_PORT` / `REDIS_PORT` **and** `DATABASE_URL` in `.env` |
| Dashboard says "Built with rules (AI unavailable)" | Gemini call failed — check `GEMINI_API_KEY` and the API logs |

---

## Features

### 1. Upload → typed table

`pipelines/ingestion/` — runs as a background job with progress. The current data and dashboard stay until the new file has
loaded, so a file that can't be read changes nothing.

- **CSV / TSV, up to 2 GB** (`bulk.py`): the upload is saved in chunks, then DuckDB works on it from disk:
  1. **Raw** — the file as received, every value as text, kept as `storage/<schema>/raw.parquet`
  2. **Transform** — types are guessed from a sample, then checked on every row: numbers (`$1,234`, `12%`, `(45)`), booleans,
     dates (one day/month order per column), blanks → NULL
  3. **Load** — streamed into Postgres with `COPY`, swapped in for the old table in one transaction
- **Excel / JSON, up to 50 MB** (`ingest.py`): the same steps in memory with pandas.

Both give each column a meaning (measure, category, time, geo, label, id, free text; currency / percent hints).
A column becomes a number or date when at least 95% of its values parse; the profile's `invalid_count` says how many didn't.

Measured on NYC 311 data (53 columns, 4 cores): 225 MB / 364,558 rows → dashboard in about 12 s.
Load test, the same file repeated 4 times (900 MB / 1,458,232 rows): loaded in about 30 s with a 650 MB memory peak.

**Adding data** — a later file can also be added to what's there (`?mode=`):

- `append` adds its rows; `upsert&key=<column>` adds them and replaces rows with the same key.
- The raw copies of the old and new file are combined and run through the same steps, so types, counts and quality checks are
  right for all rows. New columns are added, column order doesn't matter, and Excel, CSV and JSON can be mixed.
- A file that doesn't fit is refused: too few matching columns, or text in a number or date column.
- The dashboard's design, its edits and the chat are kept; only the numbers are refreshed.

### Summary layer

`dashboard/summaries.py` — every dashboard query runs once per version of the data. Results are stored in `<schema>.summary`
while the dashboard is built in the background, so opening it doesn't scan the data. A load replaces `data` and empties
`summary` in one transaction, so results can't be out of date. Ask AI always queries `data` directly.

### Data quality and load history

`quality.py` + `history.py`, shown in the **Quality** tab:

- **Report** — values that couldn't be read (with examples), duplicate rows, placeholders such as "Unspecified" that count as
  real values, empty and single-value columns, share of filled cells.
- **History** (`data_loads`) — every upload, failed ones included: file, size, rows, duration, error, and which columns were
  added, removed or changed type since the previous load; rows added and updated.

### Copy to BigQuery (optional)

`pipelines/warehouse/bigquery.py`, **⋯ → Send to BigQuery** in the UI. Copies any project's `data` table to
`<BIGQUERY_PROJECT>.<BIGQUERY_DATASET>.<name>_<id>` through Parquet, then runs the same checks in both databases: rows, and for every
column filled values, different values and contents. Works in the free sandbox, without billing.

- **Partitions** — by month of the fullest date column. The month is a number in its own column (`created_date_month = 201906`),
  because the sandbox deletes date partitions older than 60 days. Filter on that column to scan less.
- **Clustering** — up to two columns people filter on: few different values, few blanks, not dominated by one value.
- A new copy replaces the old one. A table PulseBoard didn't create is never overwritten. Deleting a project leaves its copy in BigQuery.

Set-up: put `BIGQUERY_PROJECT` in `.env`, run `gcloud auth application-default login` once, restart the API.

### 2. AI-built dashboard

`pipelines/dashboard/` — starts automatically after an upload (background job with progress).

1. **KPI candidates** (`kpis.py`) — computed from the data, no AI: totals, averages, counts, top / lowest item
   ("most watched movie"), most common value, best period, latest period vs previous (% change).
2. **Plan** (`generator.py` + `prompts/dashboard_plan.jinja`) — one Gemini call picks 4-8 KPI cards and 6-10 charts
   (type, columns, aggregation). The AI never writes dashboard SQL.
3. **Compile + validate** (`widgets.py`) — each chart becomes SQL using only real column names, is run read-only, and is
   dropped if invalid or empty, if one value is over 95% of it, or if it repeats another chart (city vs borough).
   Ids and coordinates are never added up. If Gemini fails, a rule-based plan is used — a dashboard is always produced.
4. **Layout** — one-screen "bento" grid: KPI row, a wide trend chart, charts three per row, map and table last.

Bars can also group a date column by **hour of day** or **day of week** (`x_part`), and "daily / monthly" in AI titles is
corrected to match how the chart is grouped.

Chart types: `bar`, `horizontal_bar`, `line`, `area`, `pie`, `scatter`, `histogram`, `heatmap`, `map`, `table` + `kpi` cards.
Columns stored "in millions" (e.g. `Box Office (M)`) are shown in real units.

### 3. AI data analyst (chat)

`pipelines/analyst/agent.py` — question → Gemini writes one PostgreSQL `SELECT` → **safety check** (`sql_guard.py`,
sqlglot: one SELECT, only the project's `data` table, no system tables/functions) → run read-only → on error the
error is fed back to Gemini (3 tries) → answer text + KPI / chart / table + follow-up questions.
"By hour / weekday / month" answers always cover every value, and when a result was cut to a top-N the AI is told not to
draw conclusions about the rest. Any answer can be pinned to the dashboard ("Add to dashboard").

### 4. Personalisation

`pipelines/dashboard/editor.py` — change a chart's **type**, **colour**, **width**, **position** and **title**,
the whole dashboard's **colour theme**, **remove** widgets and **undo** (10 steps). Three ways in, same code:

- the chat: *"make the Pokémon by type chart a pie chart"*, *"colour it dark green"*, *"move it to the top"*, *"use warmer colours"*, *"undo"*
- the ⋯ menu on each card, the **Colours** button, and drag & drop (grip handle) in the UI
- the API: `POST /api/projects/{id}/dashboard/edit`

Only chart types that fit the data are offered (each widget has `alt_types`); a request that can't work gets a reason.
The first move/resize switches the dashboard to a manual layout that keeps the user's order and widths.
**Regenerate** rebuilds the dashboard from scratch (keeps the colour theme, drops other edits).

### 5. Excel export

`export.py`: **Summary** sheet (all KPIs), **one sheet per chart** (data + native Excel chart for bar/line/area/pie),
**Data** sheet (first 100,000 rows). Written row by row, so memory stays low on big datasets.

---

## API

Interactive docs with request/response examples: **http://localhost:8000/docs**

| Method | Path | |
|---|---|---|
| POST | `/api/users/register` | create account |
| POST | `/api/users/login` | log in |
| GET | `/api/users/{user_id}` | user details |
| GET | `/api/users/{user_id}/projects` | user's projects (most recent first) |
| POST | `/api/projects` | create project |
| GET / DELETE | `/api/projects/{project_id}` | get / delete project (deletes its data) |
| POST | `/api/projects/{project_id}/upload` | upload a file in the background → `job`; `?mode=replace` (default), `append` or `upsert&key=<column>` |
| GET | `/api/projects/{project_id}/dataset` | column profile + preview rows |
| POST | `/api/projects/{project_id}/dashboard/generate` | (re)build the dashboard in background → `job` |
| GET | `/api/projects/{project_id}/quality` | data quality report + load history |
| GET / POST | `/api/projects/{project_id}/bigquery` | copy plan and last copy / copy to BigQuery in background → `job` |
| GET | `/api/config` | upload limits |
| GET | `/api/jobs/{job_id}` | job progress: `status` queued/running/done/failed, `progress` 0-100, `step` |
| GET | `/api/projects/{project_id}/dashboard` | widgets with their data, `theme`, `palettes`, `can_undo` (`?debug=true` adds SQL) |
| POST | `/api/projects/{project_id}/dashboard/edit` | personalise: `{"ops": [...]}` (see below) |
| POST | `/api/projects/{project_id}/dashboard/undo` | undo the last edit |
| DELETE | `/api/projects/{project_id}/dashboard/widgets/{widget_id}` | remove a widget (undoable) |
| GET | `/api/projects/{project_id}/dashboard/export` | download as Excel |
| POST | `/api/projects/{project_id}/chat` | ask the analyst `{"question": "..."}` |
| GET / DELETE | `/api/projects/{project_id}/chat` | history + starter questions / start a new chat |
| POST | `/api/projects/{project_id}/chat/{message_id}/add-to-dashboard` | pin an answer to the dashboard |
| GET | `/health` | API + database status |

Edit ops (applied together, all or nothing, one undo step):

```json
{"ops": [
  {"op": "set_type",    "widget": "w3", "type": "pie"},
  {"op": "set_color",   "widget": "w3", "color": "dark green"},
  {"op": "set_palette", "palette": "ocean"},
  {"op": "rename",      "widget": "w3", "title": "Pokémon per type"},
  {"op": "move",        "widget": "w3", "to": "top"},
  {"op": "move",        "widget": "w3", "after": "w1"},
  {"op": "resize",      "widget": "w3", "width": "full"},
  {"op": "remove",      "widget": "w5"}
]}
```

Colours: a name (`red`, `dark blue`, `light green`…), `#hex`, or `null` for the theme colour.
Themes: `default`, `ocean`, `forest`, `sunset`, `berry`, `vivid`, `mono`. Widths: `small` 4, `medium` 6, `large` 8, `full` 12 columns.

---

## How data is stored

- App tables (users, projects, datasets, data_loads, cloud_copies, dashboards, chat_messages, jobs) live in schema `public`.
- Each project gets its own schema `p_<12 hex>`: `data` (the rows, with real column types) and `summary` (stored dashboard results).
- The latest raw copy of each project's file is in `STORAGE_DIR/<schema>/`: Parquet, or the original Excel / JSON file.
- A dashboard is one JSON document (`dashboards.spec`): widgets (type, columns, SQL, encoding, layout, style), theme, layout mode and the undo stack. Data is never stored in it.
- Every chart / KPI / chat query on project data goes through `run_readonly_query()`: read-only transaction, read-only
  role `pulseboard_reader`, `search_path` locked to that project's schema, time limit `QUERY_TIMEOUT_MS` (60 s while a dashboard is built in the background).

## Project layout

```
ai_agents/
  main.py                FastAPI app (python -m ai_agents.main)
  api/routes.py          all /api endpoints
  prompts/               Jinja prompts: dashboard_plan, analyst_sql, analyst_answer
helpers/
  database/postgres.py   engine, sessions, run_readonly_query()
  database/pg_models.py  tables
  llm/call_llm.py        call_llm(), call_llm_json(), get_embedding()  ← every LLM call goes here
  llm/config.yml         which models
  jobs.py                background jobs with progress
pipelines/
  ingestion/bulk.py      CSV / TSV of any size → Parquet → typed Postgres table + column profile (DuckDB)
  ingestion/ingest.py    the same for Excel / JSON (pandas) + shared column rules and Postgres load
  ingestion/quality.py   data quality report from the column profile
  ingestion/history.py   load history (data_loads)
  ingestion/storage.py   files on disk: limits, chunked save, raw copies
  ingestion/upload_job.py  background job: load, then build or refresh the dashboard
  dashboard/             kpis.py, widgets.py (spec → SQL), summaries.py (stored results), generator.py, editor.py (personalisation), export.py
  warehouse/bigquery.py  copy a project to BigQuery and compare every column
  analyst/               agent.py (chat), sql_guard.py (SQL safety check)
migrations/              Alembic migrations
tests/                   pytest
docs/ROADMAP.md          product plan and phases
```

## Development

```bash
pip install pytest
python -m pytest tests          # ingestion, incremental loads, data quality, charts, SQL guard, editor, chat — no database or API key needed
python -m tests.call_llm_example  # live LLM smoke test (needs GEMINI_API_KEY)
```

LLM helper:

```python
from helpers.llm.call_llm import call_llm, call_llm_json, get_embedding

call_llm("Summarise this ...")                          # -> str
call_llm("my_prompt.jinja", context_variables={...})    # renders ai_agents/prompts/my_prompt.jinja
call_llm_json("Return JSON ...")                        # -> dict / list
get_embedding("monthly revenue by region")              # -> list[float] (768)
```

After changing `helpers/database/pg_models.py`:

```bash
alembic revision --autogenerate -m "describe change"
alembic upgrade head
```

## Known limitations

- **No real authentication yet** — the API trusts the user / project ids it's sent. Run it locally only, don't expose it to the internet. JWT auth is the next phase (see `docs/ROADMAP.md`).
- Background jobs run in the API process; restarting the API stops them. They are marked as failed on the next start; upload again or press Regenerate.
- Excel export includes the first 100,000 rows.
- Adding rows reprocesses all of the project's data, so it takes about as long as uploading the combined file.
