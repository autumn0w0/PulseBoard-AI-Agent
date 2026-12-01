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
| GET | `/health` | API + database status |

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
