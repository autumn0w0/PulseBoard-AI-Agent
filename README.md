# PulseBoard AI Agent (backend)

Upload data → get a dashboard → ask an AI data analyst about it → download it as Excel.

Stack: **FastAPI** · **PostgreSQL** (everything: users, projects, uploaded data) · **Redis** (background jobs, coming) · **Gemini** via `google-genai` (Cohere as fallback).

---

## Prerequisites

- **Python 3.14** (3.12 / 3.13 also work)
- **Docker Desktop**

## Setup

```bash
cd PulseBoard-AI-Agent

# 1. Python environment
python3 -m venv venv
source venv/bin/activate
pip install --upgrade pip
pip install -r requirements.txt

# 2. Config
cp env.example .env          # then put your GEMINI_API_KEY (and COHERE_API_KEY) in .env

# 3. Postgres + Redis in Docker (project "pulseboard")
docker compose up -d
docker compose ps            # wait until both are "healthy"

# 4. Create the database tables
alembic upgrade head

# 5. Run the API
python -m ai_agents.main
```

Open **http://localhost:8000/docs** for the interactive API.

| Container | Host port |
|---|---|
| `pulseboard-postgres` | 5434 |
| `pulseboard-redis` | 6390 |

Connect with a GUI (pgAdmin, TablePlus…): host `localhost`, port `5434`, user / password / database `pulseboard`.

Useful Docker commands (run in this folder):

```bash
docker compose logs -f postgres   # logs
docker compose stop               # stop, keep data
docker compose down -v            # remove everything INCLUDING data
```

---

## Project layout

```
ai_agents/
  main.py              FastAPI app (python -m ai_agents.main)
  api/routes.py        /api endpoints
  prompts/             Jinja prompt templates
helpers/
  database/postgres.py engine, sessions, run_readonly_query()
  database/pg_models.py tables (users, projects, datasets, dashboards, chat_messages, jobs)
  llm/call_llm.py      call_llm(), call_llm_json(), get_embedding()  ← ALL LLM calls go here
  llm/config.yml       models: primary gemini-3.5-flash-lite, fallback cohere command-a-03-2025
pipelines/ingestion/   file → typed Postgres table + column profile
pipelines/dashboard/   KPI candidates, chart compiler, generator, Excel export
helpers/jobs.py        background jobs with progress
migrations/            Alembic migrations
docs/ROADMAP.md        product plan
```

## How data is stored

- App tables live in schema `public`.
- Each project gets its own schema `p_<12 hex>` with one table `data` — the uploaded file with real column types.
- Every chart / KPI / bot query on project data goes through `run_readonly_query()`: read-only role `pulseboard_reader`, locked to that project's schema, with a time limit (`QUERY_TIMEOUT_MS`).

## API

| Method | Path | |
|---|---|---|
| POST | `/api/users/register` | create account |
| POST | `/api/users/login` | log in |
| GET | `/api/users/{user_id}` | user details |
| GET | `/api/users/{user_id}/projects` | user's projects (most recent first) |
| POST | `/api/projects` | create project |
| GET / DELETE | `/api/projects/{project_id}` | get / delete project (deletes its data) |
| POST | `/api/projects/{project_id}/upload` | upload CSV, TSV, Excel or JSON (≤ 50 MB) |
| GET | `/api/projects/{project_id}/dataset` | column profile + preview rows |
| POST | `/api/projects/{project_id}/dashboard/generate` | (re)build dashboard in background → `job` |
| GET | `/api/jobs/{job_id}` | job progress: `status` queued/running/done/failed, `progress` 0-100, `step` |
| GET | `/api/projects/{project_id}/dashboard` | dashboard widgets with live data |
| DELETE | `/api/projects/{project_id}/dashboard/widgets/{widget_id}` | remove a widget |
| GET | `/api/projects/{project_id}/dashboard/export` | download as Excel |
| GET | `/health` | API + database status |

## Dashboards

Upload a file → a dashboard is generated automatically in the background
(the upload response contains a `job`; poll `GET /api/jobs/{job_id}` until `status` is `done`).

How it's built (`pipelines/dashboard/`):

1. **KPI candidates** (`kpis.py`) — computed from the column profile, no AI: totals, averages, counts,
   top / lowest item (e.g. most watched movie), most common value, best period, latest period vs previous (% change).
2. **Plan** (`generator.py` + `ai_agents/prompts/dashboard_plan.jinja`) — one Gemini call picks 4-8 KPI cards and
   6-10 charts as JSON (type, columns, aggregation). It never writes SQL.
3. **Compile + validate** (`widgets.py`) — each chart spec is turned into SQL using only real column names,
   run read-only, and dropped if invalid or empty. If Gemini fails, a rule-based plan is used — a dashboard is always produced.
4. **Layout** — 12-column grid; KPI cards `w=3,h=1`, charts `w=6,h=4`, line/area/table `w=12`, map `w=12,h=5`.

Widget types: `kpi`, `bar`, `horizontal_bar`, `line`, `area`, `pie`, `scatter`, `histogram`, `heatmap`, `map`, `table`.
Each widget in `GET /dashboard` has `layout` {x,y,w,h}, `encoding` (which columns to draw, labels, number format,
time grain) and `data` — `{columns, rows}` for charts, `{value, label, previous, change_pct}` for KPIs.

Excel export (`export.py`): **Summary** sheet (all KPIs), **one sheet per chart** (data + native Excel chart for
bar/line/area/pie), **Data** sheet (first 100,000 rows).

Background jobs run in a thread pool in the API process (`helpers/jobs.py`); progress is stored in the `jobs` table.

## LLM layer

```python
from helpers.llm.call_llm import call_llm, call_llm_json, get_embedding

call_llm("Summarise this ...")                          # -> str
call_llm("my_prompt.jinja", context_variables={...})    # renders ai_agents/prompts/my_prompt.jinja
call_llm_json("Return JSON ...")                        # -> dict / list
get_embedding("monthly revenue by region")              # -> list[float] (768)
```

Smoke test (needs `GEMINI_API_KEY`): `python -m tests.call_llm_example`

## Database migrations

After changing `helpers/database/pg_models.py`:

```bash
alembic revision --autogenerate -m "describe change"
alembic upgrade head
```
