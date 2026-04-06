# golden-empire-yume-api

**Python 3.12+**, **FastAPI**, **Pydantic settings**, **async PostgreSQL** (SQLAlchemy + asyncpg), **Alembic**, **Celery** (RabbitMQ + Redis), **Triton crawler ingestion** into `core` / `analytics` schemas.

## Prerequisites

- **Python 3.12+** (the Docker image uses 3.12; locally, **3.13** works with the pinned `asyncpg` 0.30.x wheels)
- Docker and Docker Compose (optional, for Postgres + API in containers)

Use a virtualenv when installing dependencies on the host (see below).

## Quick start (Docker)

```bash
cd golden-empire-yume-api
cp .env.example .env
# Optionally edit .env — defaults match docker-compose Postgres credentials.

docker compose up --build
```

- API: [http://localhost:8000](http://localhost:8000) (or `API_PORT` from `.env`)
- OpenAPI: [http://localhost:8000/docs](http://localhost:8000/docs)
- Health: `GET /health` (checks PostgreSQL only)
- Ingestion (requires `YUME_API_KEYS` and header `X-API-Key`): `GET/POST /api/v1/ingestion/...`
- Services: `postgres`, `redis`, `rabbitmq`, `api`, `celery_worker`, `celery_beat`, `flower`
- **Flower** (Celery UI): [http://localhost:5555](http://localhost:5555) (or `FLOWER_PORT` from `.env`; optional `FLOWER_BASIC_AUTH=user:pass`, same as `golden-empire-be`)

Set `TRITON_BASE_URL`, `TRITON_BEARER_TOKEN`, and `YUME_API_KEYS` in `.env` (see `.env.example`). If Triton is only reachable via a fixed IP, set `PROXY_ENABLED=true` and `PROXY_URL` (optional `PROXY_USERNAME` / `PROXY_PASSWORD`), matching `golden-empire-be`.

The `api` service sets `DATABASE_URL` to use host `postgres` inside the Compose network (see `docker-compose.yml`); your `.env` can keep `localhost` for running uvicorn on the host.

## Local Python (uvicorn on host)

Start Postgres (e.g. `docker compose up postgres` only), then:

```bash
cd golden-empire-yume-api
cp .env.example .env
# Ensure DATABASE_URL uses localhost and matches Postgres.

python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
export PYTHONPATH="$(pwd)"
uvicorn src.api.main:app --reload --port 8000
```

## Migrations

```bash
export PYTHONPATH="$(pwd)"
alembic upgrade head
```

Add ORM models under `src/models/`, register them in `src/models/__init__.py` and in `migrations/env.py` (imports) when using autogenerate, then:

```bash
alembic revision --autogenerate -m "describe change"
alembic upgrade head
```

## Layout

- `src/api/main.py` — FastAPI app, lifespan (DB only), `/health`, `/`
- `src/api/v1/` — versioned routes
- `src/core/` — settings, logging
- `src/db/postgres/` — async engine and session dependencies
- `src/models/` — SQLAlchemy `Base` and future models
- `migrations/` — Alembic

## Stack (v1)

FastAPI, Uvicorn, httpx, tenacity, Celery, Redis, RabbitMQ, async SQLAlchemy, asyncpg, Alembic, psycopg2-binary. Optional next phase: fraud (DuckDB), OpenAI, JWT beyond API keys.
