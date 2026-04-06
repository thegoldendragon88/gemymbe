# golden-empire-yume-api

Yume API is an analytics and fraud-detection backend that ingests data from the Triton crawler platform, stores it in PostgreSQL, and runs scheduled fraud classification using DuckDB and OpenAI.

## Tech Stack

| Layer | Technology | Version / Notes |
|-------|-----------|-----------------|
| **Language** | Python | 3.12+ (3.13 compatible) |
| **Framework** | FastAPI | 0.109.x, async, OpenAPI/Swagger at `/docs` |
| **Server** | Uvicorn | ASGI, `--reload` in dev |
| **Validation** | Pydantic v2 | Models, schemas, settings |
| **Config** | pydantic-settings | `.env` file + environment variables |
| **Database** | PostgreSQL 16 | Alpine image via Docker |
| **ORM** | SQLAlchemy 2.0 | Async (asyncpg driver) |
| **Sync driver** | psycopg2-binary | Used by Alembic migrations |
| **Migrations** | Alembic | Autogenerate support |
| **Task Queue** | Celery 5.3+ | Workers, Beat scheduler |
| **Broker** | RabbitMQ 3 | Management UI on `:15672` |
| **Result Backend** | Redis 7 | Also used for caching |
| **HTTP Client** | httpx | Async, with proxy support |
| **Retry** | tenacity | Exponential backoff for upstream calls |
| **Analytics** | DuckDB | In-process OLAP for fraud classification |
| **Data** | pandas | DataFrame processing in fraud pipeline |
| **AI** | OpenAI API | GPT-4o-mini for fraud description generation (optional) |
| **Monitoring** | Flower | Celery web UI on `:5555` |
| **Containerization** | Docker + Compose | 7 services, bridge network |

## Project Structure

```
golden-empire-yume-api/
├── src/
│   ├── api/
│   │   ├── main.py              # FastAPI app, lifespan, /health, /
│   │   ├── deps.py              # Shared FastAPI dependencies
│   │   └── v1/
│   │       ├── router.py        # v1 route aggregator
│   │       └── routes/
│   │           ├── status.py    # GET /api/v1/status
│   │           ├── ingestion.py # Ingestion endpoints
│   │           ├── fraud.py     # Fraud detection endpoints
│   │           └── game_exceptions.py
│   ├── core/
│   │   ├── config.py            # Pydantic settings (all env vars)
│   │   ├── logging.py           # Structured logging setup
│   │   └── exceptions.py        # Domain exception classes
│   ├── db/
│   │   ├── postgres/
│   │   │   ├── session.py       # Async engine + session factory
│   │   │   └── connection.py    # Connection health check
│   │   └── redis/
│   │       ├── client.py        # Redis client singleton
│   │       └── cache.py         # Cache get/set helpers
│   ├── models/                  # SQLAlchemy ORM models (16 tables)
│   ├── schemas/                 # Pydantic response schemas
│   ├── ingestion/
│   │   ├── triton_client.py     # Upstream HTTP client
│   │   ├── service.py           # Orchestration layer
│   │   ├── tasks.py             # Celery tasks
│   │   ├── scheduler.py         # Beat schedule helpers
│   │   ├── processors/          # 12 data-type processors
│   │   ├── normalization.py     # Field normalization
│   │   └── datetime_parse.py    # Timezone-aware parsing
│   ├── fraud/
│   │   ├── detector.py          # DuckDB fraud detection pipeline
│   │   ├── classifier.py        # Risk scoring / classification
│   │   ├── service.py           # Fraud domain service
│   │   ├── openai_service.py    # GPT description generation
│   │   ├── flagged_graph_service.py
│   │   ├── game_exceptions.py   # Game exception CRUD
│   │   ├── tasks.py             # Celery tasks
│   │   ├── constants.py         # Thresholds, enums
│   │   └── utils.py
│   └── celery_app.py            # Celery app, beat schedule, queues
├── migrations/                  # Alembic migration versions
├── tests/                       # pytest test suite
├── docker/
│   └── Dockerfile.dev           # Python 3.12-slim dev image
├── docs/                        # Postman collection, references
├── docker-compose.yml           # Full local stack (7 services)
├── alembic.ini                  # Alembic configuration
├── requirements.txt             # Pinned Python dependencies
├── pyproject.toml               # Project metadata, pytest config
└── .env.example                 # Environment variable template
```

## Prerequisites

- **Python 3.12+** (Docker image uses 3.12; 3.13 works locally with asyncpg 0.30.x)
- **Docker** and **Docker Compose** (for the full local stack)

## Quick Start (Docker)

```bash
# Clone and enter the project
cd golden-empire-yume-api

# Create your .env from the template
cp .env.example .env

# Build and start all 7 services
docker compose up --build
```

This starts:

| Service | URL | Description |
|---------|-----|-------------|
| **api** | http://localhost:8000 | FastAPI application |
| **docs** | http://localhost:8000/docs | Swagger / OpenAPI UI |
| **health** | http://localhost:8000/health | Health check (PostgreSQL) |
| **postgres** | localhost:5432 | PostgreSQL 16 |
| **redis** | localhost:6379 | Redis 7 (cache + result backend) |
| **rabbitmq** | localhost:5672 | RabbitMQ broker |
| **rabbitmq ui** | http://localhost:15672 | RabbitMQ management |
| **flower** | http://localhost:5555 | Celery monitoring UI |

### Stop services

```bash
docker compose down          # stop containers
docker compose down -v       # stop + remove volumes
```

## Local Development (without Docker for the API)

Start only the infrastructure services, then run the API on the host:

```bash
# Start Postgres, Redis, RabbitMQ only
docker compose up postgres redis rabbitmq -d

# Set up Python environment
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt

# Copy and configure env vars (ensure DATABASE_URL points to localhost)
cp .env.example .env

# Run the API server
export PYTHONPATH="$(pwd)"
uvicorn src.api.main:app --reload --port 8000
```

### Run Celery Worker (separate terminal)

```bash
source .venv/bin/activate
export PYTHONPATH="$(pwd)"
celery -A src.celery_app worker -Q default,ingestion,bet_logs,fraud -c 4 --loglevel=info
```

### Run Celery Beat (separate terminal)

```bash
source .venv/bin/activate
export PYTHONPATH="$(pwd)"
celery -A src.celery_app beat --loglevel=info
```

### Run Flower (separate terminal)

```bash
source .venv/bin/activate
export PYTHONPATH="$(pwd)"
celery -A src.celery_app flower --port=5555 --loglevel=info
```

## Database Migrations

```bash
export PYTHONPATH="$(pwd)"

# Apply all migrations
alembic upgrade head

# Create a new migration after changing models
alembic revision --autogenerate -m "describe change"

# Apply the new migration
alembic upgrade head

# Rollback one migration
alembic downgrade -1
```

When adding new models, register them in `src/models/__init__.py` and import them in `migrations/env.py` for autogenerate to detect changes.

## Testing

```bash
export PYTHONPATH="$(pwd)"
pytest
pytest -v                     # verbose
pytest tests/test_fraud_detector.py  # specific file
```

## Environment Variables

See `.env.example` for all available variables. Key ones:

| Variable | Default | Description |
|----------|---------|-------------|
| `DATABASE_URL` | `postgresql+asyncpg://yume:yume_dev_password@localhost:5432/yume` | Async DB connection |
| `TRITON_BASE_URL` | — | Upstream Triton API URL |
| `TRITON_BEARER_TOKEN` | — | Triton API auth token |
| `YUME_API_KEYS` | — | Comma-separated API keys for `X-API-Key` header |
| `CELERY_BROKER_URL` | `amqp://yume:yume_rabbit_dev@localhost:5672//` | RabbitMQ connection |
| `REDIS_URL` | `redis://localhost:6379/0` | Redis connection |
| `OPENAI_API_KEY` | — | OpenAI key (optional, for fraud descriptions) |
| `PROXY_ENABLED` | `false` | Enable outbound proxy for Triton |
| `INGESTION_ENABLED` | `true` | Toggle ingestion pipeline |
| `FRAUD_DETECTION_ENABLED` | `true` | Toggle fraud detection |

## API Authentication

Ingestion and fraud endpoints require an `X-API-Key` header matching one of the keys in `YUME_API_KEYS`.

```bash
curl -H "X-API-Key: your-key" http://localhost:8000/api/v1/status
```

## Docker Services

The `docker-compose.yml` defines 7 services sharing a `yume-network` bridge:

| Service | Image / Build | Queues |
|---------|--------------|--------|
| `api` | `docker/Dockerfile.dev` | — |
| `postgres` | `postgres:16-alpine` | — |
| `redis` | `redis:7-alpine` | — |
| `rabbitmq` | `rabbitmq:3-management-alpine` | — |
| `celery_worker` | `docker/Dockerfile.dev` | `default`, `ingestion`, `bet_logs`, `fraud` |
| `celery_beat` | `docker/Dockerfile.dev` | Scheduler only |
| `flower` | `docker/Dockerfile.dev` | Monitor only |

## License

Private — internal use only.
