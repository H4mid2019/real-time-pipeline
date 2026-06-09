# real-time-pipeline

An event-driven log/metrics pipeline. A producer streams structured application
log events into Kafka, Celery workers process them, and a web dashboard shows
error rates and latency per service, updated once per second.

Stack: Kafka (KRaft), Celery, Redis, PostgreSQL, FastAPI.

Run the whole thing with one command:

```bash
docker compose up --build
```

Then open <http://localhost:8000>.

## How it works

```text
producer -> kafka -> consumer -> celery worker -+-> postgres (per-minute rollups)
                                                 +-> redis (live counters) -> dashboard
```

1. The producer generates structured log events (service, level, status code,
   latency, message, timestamp) and writes them to the `logs` Kafka topic,
   keyed by service.
2. The consumer reads from Kafka and enqueues a Celery task per event, then
   commits the offset. Delivery is at-least-once.
3. A Celery worker validates each event, rounds the timestamp to its minute, and
   upserts the `(service, minute)` row in Postgres with `INSERT ... ON CONFLICT`
   so multiple workers can update the same row safely. It also increments
   per-second counters in Redis for the live view.
4. The dashboard sums the last 60 seconds of Redis counters every second and
   pushes the result to the browser over Server-Sent Events.

Kafka handles durable, partitioned, replayable ingestion. Celery handles the
work queue, retries, and worker scaling. The consumer connects the two.

## Endpoints

- `http://localhost:8000` - dashboard
- `/healthz` - liveness check
- `/api/live` - current sliding-window snapshot (JSON)
- `/api/history?minutes=30` - recent per-minute rollups (JSON)
- `/stream` - SSE stream of the live snapshot

## Scaling workers

```bash
docker compose up -d --scale worker=4
```

## Layout

```text
pipeline/    shared code: config, event schema, db models, redis counters
producer/    log generator -> Kafka
consumer/    Kafka consumer -> Celery dispatch
worker/      Celery app and tasks -> Postgres and Redis
dashboard/   FastAPI app, SSE, and the HTML front-end
tests/       unit tests for the pure functions
```

## Configuration

Services read from environment variables (see `.env.example`).

| Variable | Default | Purpose |
| --- | --- | --- |
| `PRODUCER_RATE` | `25` | events per second |
| `SERVICES` | `gateway,auth,...` | services in the stream |
| `LIVE_WINDOW_SECONDS` | `60` | window for the live dashboard |
| `KAFKA_BOOTSTRAP` | `localhost:29092` | Kafka bootstrap servers |
| `DATABASE_URL` | `postgresql+psycopg2://` | Postgres DSN |
| `REDIS_URL` | `redis://localhost:6379/0` | Redis (Celery broker + counters) |

## Running locally without Docker

You need your own Kafka, Redis, and Postgres reachable on localhost, then point
the services at them with the environment variables in `.env.example`.

```bash
python -m venv .venv
source .venv/bin/activate        # Windows: .venv\Scripts\activate
pip install -e ".[dev]"

python -m producer.main
python -m consumer.main
celery -A worker.celery_app worker -Q logs --loglevel=info
uvicorn dashboard.app:app --reload
```

## Tests

```bash
pytest
ruff check .
```

The unit tests cover the pure functions and need no running services. CI runs
lint, tests, and a Docker build on every push and pull request.

## License

MIT, see LICENSE.
