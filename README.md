# Recommendation Training and Serving Platform

End-to-end recommendation platform for model training, registry-driven deployment, and low-latency online serving. The project combines FastAPI serving, Spark + Delta Lake data processing, MLflow model tracking, Prefect orchestration, Redis caching, Kafka-based interaction ingestion, Prometheus/Grafana observability, Locust load testing, and GitHub Actions CI.

## Highlights

- Online recommendation APIs with health checks, service metrics, model stats, interaction ingestion, and model hot reload.
- Offline training workflow for SVD and NMF recommenders with MLflow experiment tracking and registry promotion.
- Spark + Delta Lake data path for reusable interaction tables and training dataset generation.
- Redis-backed response caching with graceful fallback behavior for local testing.
- Prometheus metrics and Grafana dashboards for latency, throughput, errors, in-flight requests, and model state.
- CI and local QA tooling with pytest, Flake8, Bandit, MyPy, Black, isort, and pre-commit.

## Benchmark

Serving benchmark for the recommendation endpoint:

| Virtual Users | Recommendation Requests | P95 Latency | Avg Latency | Throughput | Failures |
|---:|---:|---:|---:|---:|---:|
| 50 | 1,196 | 9.66 ms | 5.87 ms | 19.93 req/s | 0 |
| 100 | 2,210 | 11.72 ms | 5.69 ms | 36.83 req/s | 0 |
| 150 | 3,191 | 10.71 ms | 5.51 ms | 53.18 req/s | 0 |
| 200 | 4,057 | 10.70 ms | 5.14 ms | 67.62 req/s | 0 |
| 300 | 6,428 | 19.43 ms | 7.17 ms | 107.13 req/s | 0 |
| 400 | 8,190 | 13.39 ms | 4.90 ms | 136.50 req/s | 0 |

Summary: P95 latency stayed below 20 ms at 136.50 recommendation requests/sec with 0% failures in the local serving benchmark.

Benchmark artifacts:

- `benchmarks/serving_benchmark_summary.csv`
- `benchmarks/serving_benchmark_summary_extra.csv`

## Architecture

```mermaid
flowchart LR
    Client[Client] --> API[FastAPI Serving API]
    API --> Cache[Redis Cache]
    API --> Engine[Recommendation Engine]
    API --> Metrics[Prometheus Metrics]
    Engine --> Registry[MLflow Model Registry]
    Engine --> Delta[Delta Lake Tables]
    Interactions[User Interactions] --> Kafka[Kafka]
    Kafka --> Spark[Spark Processing]
    Spark --> Delta
    Delta --> Training[Model Training]
    Training --> MLflow[MLflow Tracking]
    MLflow --> Registry
    Prefect[Prefect Flow] --> Training
    Prometheus[Prometheus] --> Grafana[Grafana Dashboard]
    Metrics --> Prometheus
```

## Tech Stack

| Layer | Tools |
|---|---|
| API Serving | FastAPI, Uvicorn, Pydantic |
| Recommendation Models | scikit-learn SVD/NMF, NumPy, pandas |
| Data Processing | Spark, Delta Lake |
| Streaming | Kafka, Zookeeper |
| Model Operations | MLflow Tracking, MLflow Model Registry, Prefect |
| Storage and Cache | PostgreSQL, Redis |
| Observability | Prometheus, Grafana, structlog |
| Testing and QA | pytest, Locust, Flake8, Bandit, MyPy, Black, isort, pre-commit |
| Deployment | Docker Compose, Dockerfile, Kubernetes manifests, GitHub Actions |

## Repository Structure

```text
.
|-- config/                  # Runtime configuration
|-- data/                    # Sample item and interaction datasets
|-- docker/                  # API Dockerfile
|-- k8s/                     # Kubernetes deployment manifests
|-- monitoring/              # Prometheus and Grafana configuration
|-- scripts/                 # Setup utilities
|-- src/
|   |-- api/                 # FastAPI application
|   |-- experiments/         # A/B testing utilities
|   |-- models/              # Recommendation engine and training code
|   |-- pipelines/           # Prefect retraining flow and tasks
|   |-- streaming/           # Kafka and feature processing components
|   `-- utils/               # Cache, metrics, and Prometheus helpers
|-- tests/
|   |-- unit/                # Unit tests
|   `-- locustfile.py        # Load testing scenario
|-- docker-compose.yml
|-- Makefile
`-- README.md
```

## Quick Start

### Prerequisites

- Python 3.9+
- Docker and Docker Compose
- Java runtime for Spark-based workflows
- `make` for local automation

### Install Development Tools

```bash
make install-dev
source venv_py313/bin/activate
```

### Run Unit Tests

```bash
pytest tests/unit -q
```

Expected result:

```text
52 passed
```

### Start Infrastructure

```bash
docker compose up -d
```

This starts the local infrastructure stack:

- Kafka and Zookeeper
- PostgreSQL
- Redis
- MLflow
- Prefect
- Spark master and worker
- Prometheus
- Grafana

Useful local URLs:

| Service | URL |
|---|---|
| MLflow | `http://localhost:5000` |
| Prefect | `http://localhost:4200` |
| Spark UI | `http://localhost:8080` |
| Prometheus | `http://localhost:9090` |
| Grafana | `http://localhost:3000` |

### Start the API

Run the serving API after the infrastructure stack is available:

```bash
uvicorn src.api.recommendation_api:app --host 0.0.0.0 --port 8000
```

Verify the service:

```bash
curl http://localhost:8000/health
```

## API

The API is implemented in `src/api/recommendation_api.py`.

| Method | Endpoint | Purpose |
|---|---|---|
| `GET` | `/health` | Service health and loaded model status |
| `GET` | `/metrics` | Prometheus metrics |
| `POST` | `/recommendations` | Generate recommendations for a user |
| `GET` | `/users/{user_id}/recommendations` | Generate recommendations with query parameters |
| `POST` | `/interactions` | Record a user-item interaction |
| `GET` | `/stats` | Model and system statistics |
| `POST` | `/models/retrain` | Trigger model retraining hook |
| `POST` | `/admin/reload-models` | Reload production models from MLflow |

Example recommendation request:

```bash
curl -X POST http://localhost:8000/recommendations \
  -H "Content-Type: application/json" \
  -d '{
    "user_id": 123,
    "num_recommendations": 10,
    "exclude_seen": true,
    "algorithm": "hybrid"
  }'
```

Example response:

```json
{
  "user_id": 123,
  "recommendations": [
    {
      "item_id": 1,
      "score": 0.94,
      "algorithm": "hybrid"
    }
  ],
  "algorithm_used": "hybrid",
  "response_time_ms": 5.2,
  "cache_hit": false
}
```

## Training and Model Registry

The retraining workflow is implemented with Prefect in `src/pipelines/retraining_flow.py`.

Pipeline steps:

1. Load user-item interaction data from Delta Lake.
2. Train SVD and NMF recommendation models.
3. Evaluate model metrics.
4. Register the best model in MLflow.
5. Promote the model to `Production` when it passes the quality gate.
6. Reload the serving API from the production registry stage.

Run the flow from the Spark container:

```bash
CONTAINER=$(docker compose ps -q spark-master)

docker exec -w /app -it "$CONTAINER" python src/init_delta_tables.py

docker exec \
  -e PREFECT_HOME=/tmp/.prefect \
  -e MLFLOW_TRACKING_URI=http://mlflow:5000 \
  -e PREFECT_API_URL=http://prefect:4200/api \
  -w /app \
  -it "$CONTAINER" python -m src.pipelines.retraining_flow
```

Reload production models through the API:

```bash
curl -X POST http://localhost:8000/admin/reload-models
```

## Observability

Prometheus metrics are exposed from the serving API at:

```text
GET /metrics
```

The Grafana dashboard tracks:

- API latency, including P95
- API throughput
- Error rate
- In-flight requests
- Recommendation batch size
- Loaded model count

Grafana dashboard preview:

![Grafana dashboard](images/Grafana.jpg)

Locust load test preview:

![Locust load test](images/Locust.jpg)

## Load Testing

The Locust scenario in `tests/locustfile.py` simulates recommendation requests and health checks.

Run the Locust UI:

```bash
make load-test
```

Run a headless load test:

```bash
make load-test-headless
```

Manual example:

```bash
locust -f tests/locustfile.py \
  --host http://localhost:8000 \
  --headless \
  --users 100 \
  --spawn-rate 10 \
  --run-time 5m \
  --csv benchmarks/locust_rec
```

## Development

Common commands:

```bash
make format          # Format with Black and isort
make lint            # Run Flake8 and Bandit
make type-check      # Run MyPy
make test-unit       # Run unit tests
make pre-commit      # Run all pre-commit hooks
```

Run the full local CI checks:

```bash
make ci
```

## CI/CD

GitHub Actions workflow:

```text
.github/workflows/ci-cd.yml
```

The pipeline runs unit tests and lint checks on pull requests and pushes to `main`. The CD job builds and pushes the API Docker image when DockerHub credentials are configured in repository secrets:

- `DOCKERHUB_USERNAME`
- `DOCKERHUB_TOKEN`

## Configuration

Main configuration file:

```text
config/config.yaml
```

Key settings include:

- model hyperparameters for SVD, NMF, and collaborative filtering
- Kafka topics and Spark settings
- Redis cache TTL
- MLflow tracking URI and experiment name
- evaluation metrics and quality gates
- Prometheus and logging settings

## Project Status

This repository is designed as a portfolio-grade MLOps project for recommendation training and serving. The core serving, training, registry, monitoring, testing, and deployment scaffolding is implemented, with sample datasets and local infrastructure for reproducible development.

Planned improvements:

- Add integration tests for Docker Compose workflows.
- Replace demo fallback recommendation scoring with full matrix-factorization inference.
- Add an API container to `docker-compose.yml` for one-command full-stack serving.
- Add production secrets management for Kubernetes deployments.
