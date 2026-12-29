# ReviewMesh

**Event-driven, multi-agent GitHub Pull Request review platform** built with FastAPI, LangGraph, MySQL, Redis Streams, isolated tool services, OpenTelemetry, Prometheus/Grafana, and Kubernetes (Helm + KEDA).

> **Zero untrusted code execution · Zero leaked credentials to LLMs · Zero hallucinated line anchors**

---

### Quick Navigation
[Architecture](#architecture) · [How It Works](#how-a-pr-review-runs-step-by-step) · [Services & Ports](#services--ports) · [Quickstart](#quickstart-docker-compose) · [Config & Commands](#per-repo-config--pr-commands) · [Observability](#observability-prometheus-grafana--tracing) · [Evaluation](#measured-evaluation-results-76-pr-suite) · [Kubernetes](#kubernetes--production-deployment) · [Docs](#documentation)

---

## Why ReviewMesh?

| Guarantee | How ReviewMesh Enforces It |
|---|---|
| **No GitHub tokens exposed to LLMs** | An isolated **Repo Reader service** (`services/mcp-repo-reader`) fetches changed files, diffs, and `.reviewmesh.yml` via GitHub App REST endpoints so reviewer agents never touch keys, tokens, or databases. |
| **No untrusted PR code execution** | Static scanners (`semgrep`, `bandit`, `ruff`, `eslint`, `gitleaks`) run inside ephemeral, read-only, zero-network sandboxes (`--network=none`, UID `10001`). |
| **Zero hallucinated line comments** | A deterministic `unidiff` Aggregator validates every `file` and `line_start..line_end` against the actual PR diff before posting to GitHub. |
| **Crash-safe & budget-bounded** | Redis Streams (`XAUTOCLAIM` + `reviewmesh:dlq`), MySQL LangGraph checkpoints, per-run token/USD caps, and global/repo kill-switches. |

---

## Architecture

```text
GitHub Webhook (HMAC-SHA256)
   │
   ▼
Gateway (FastAPI) ──► MySQL (idempotency, installs/repos, review_runs, findings)
   │
   ▼ Redis Streams (reviewmesh:jobs + W3C traceparent + reviewmesh:dlq)
Orchestrator (LangGraph + AIOMySQLSaver + XAUTOCLAIM)
   ├── fetch_context ──► GitHub App REST API (PR changed files & unified diffs)
   ├── plan          ──► Isolated Repo Reader (.reviewmesh.yml, rules-first routing)
   ├── fan_out       ──► agent-logic     (off-by-one, leaks, null checks)
   │                 ──► agent-security  ──► Sandboxed Static Analyzer (Docker/K8s offline sandbox)
   │                 ──► agent-tests     ──► Isolated Repo Reader (missing branch coverage)
   ├── aggregate     ──► deterministic unidiff anchor check, dedup & budgets
   └── post          ──► GitHub Pull Request Review API (inline + summary comments)
```

<details>
<summary><b>Interactive Flow Diagram (Click to expand Mermaid graph)</b></summary>

```mermaid
flowchart TD
    GH["GitHub Pull Request Event"] -->|HTTPS POST + HMAC-SHA256| GW["Gateway (FastAPI :8000)"]
    GW -->|Idempotency + Audit| DB[("MySQL :3306")]
    GW -->|XADD + traceparent| RS[("Redis Streams :6379<br/>reviewmesh:jobs / reviewmesh:dlq")]
    RS -->|XREADGROUP / XAUTOCLAIM| ORC["Orchestrator (LangGraph Worker)"]
    ORC -->|State Checkpoints| DB

    subgraph Graph["LangGraph Pipeline"]
        FC["1. fetch_context<br/>GitHub PR Files & Diff"] --> PL["2. plan<br/>Config, Risk & Budgets"]
        PL -->|docs_only / empty| PO["5. post<br/>GitHub PR Review"]
        PL -->|code changes| FO["3. fan_out_reviewers<br/>Concurrent + Timeouts"]
        FO --> AL["agent-logic (:8001)"]
        FO --> AS["agent-security (:8002)"]
        FO --> AT["agent-tests (:8003)"]
        AL & AS & AT --> AG["4. aggregate<br/>Anchor Check, Dedup, Rank"]
        AG --> PO
    end

    ORC --> FC
    PL -->|REST /tools/read_file| RR["Isolated Repo Reader (:8011)<br/>(Holds GitHub App Key)"]
    AL & AT -->|REST /tools/read_file| RR
    AS -->|REST /tools/run_analysis| AN["Static Analyzer Service (:8010)"]
    AN -->|REST /tools/read_file| RR
    AN -->|Read-Only + Zero Network| SB["reviewmesh-analyzer Container/Job<br/>Semgrep · Bandit · Ruff · ESLint · Gitleaks"]
    RR -->|App Auth| GHAPI["GitHub REST API"]
```

</details>

---

## How a PR Review Runs (Step-by-Step)

1. **Webhook Ingestion (`services/gateway`)**: Verifies `X-Hub-Signature-256`, ignores bots/drafts, checks MySQL `webhook_deliveries` for duplicate deliveries, auto-registers installations/repositories, and pushes a trace-linked job onto Redis Stream `reviewmesh:jobs`.
2. **Job Consumption & Recovery (`services/orchestrator`)**: Pulls jobs via `XREADGROUP` (with background `XAUTOCLAIM` recovery and `reviewmesh:dlq` after max retries) and creates/resumes a MySQL-checkpointed LangGraph thread keyed by `run_id`.
3. **Context & Rules-First Planning (`fetch_context` → `plan`)**: Fetches changed PR files/diffs via GitHub App REST, reads `.reviewmesh.yml` via the **Isolated Repo Reader**, skips docs-only PRs, prioritizes high-risk files, chunks diffs by token budget, and allocates per-agent budgets.
4. **Parallel Specialized Review (`fan_out_reviewers`)**: Calls `agent-logic`, `agent-security`, and `agent-tests` concurrently with timeouts and `AgentTask` persistence.
5. **Deterministic Aggregation (`aggregate`)**: Verifies every finding's file path and line numbers against the unified diff (`unidiff`), drops/demotes hallucinated anchors, deduplicates overlapping windows, filters below `min_severity`, and caps inline comments.
6. **Publishing (`post`)**: Posts inline review comments and a run summary (with notices if budgets/fallbacks triggered) back to the GitHub Pull Request.

<details>
<summary><b>Click to inspect how each service works under the hood</b></summary>

- **Isolated Repo Reader (`services/mcp-repo-reader`)**: Read-only REST boundary (`POST /tools/read_file`) holding the GitHub App private key. Fetches `.reviewmesh.yml`, changed source files, and test files at `head_sha` so LLM agents never see GitHub tokens, secrets, or local clones.
- **Sandboxed Static Analyzer (`services/mcp-analysis` + `images/analyzer`)**: Fetches target files from the Repo Reader and runs `semgrep`, `bandit`, `ruff`, `eslint`, and `gitleaks` inside an ephemeral, read-only, `--network=none` container (or zero-egress Kubernetes `Job`), returning structured findings as evidence.
- **Logic Agent (`services/agent-logic`)**: Detects off-by-one indexing, `None`/null dereferences, resource leaks, bare `except:`, and mutable defaults using line-annotated diffs (`L<num>: + ...`) + deterministic rules + LLM analysis.
- **Security Agent (`services/agent-security`)**: Combines static-scanner evidence, deterministic security rules (secrets, SQL f-strings, `pickle`, `yaml.load`, `eval`/`exec`, `shell=True`), and LLM AppSec reasoning.
- **Tests Agent (`services/agent-tests`)**: Checks whether corresponding test files exist via the Repo Reader, flags untested branches/error paths, reviews modified tests for weak assertions/flaky patterns, and suggests runnable unit tests.
- **LLM Adapter (`packages/shared/agent_runtime.py`)**: Calls any OpenAI-compatible `/chat/completions` API (e.g., Cohere Compatibility API `command-a-03-2025` or OpenAI) with strict Pydantic normalization, 1 schema retry, and automatic fallback to deterministic rules when `LLM_API_KEY` is blank or unavailable.

</details>

---

## Services & Ports

| Service | Code Path | Host Port | Purpose |
|---|---|---:|---|
| **Gateway** | `services/gateway` | `8000` | GitHub webhooks, PR commands, `/admin/*`, `/readyz`, `/metrics` |
| **Orchestrator** | `services/orchestrator` | `8080` *(internal)* | Redis consumer, LangGraph workflow, aggregator, Prometheus metrics |
| **Agent Logic** | `services/agent-logic` | `8001` | Control flow, edge cases, resource leaks, null-safety |
| **Agent Security** | `services/agent-security` | `8002` | Vulnerabilities, secrets, unsafe deserialization + scanner evidence |
| **Agent Tests** | `services/agent-tests` | `8003` | Missing branch coverage, brittle mocks, starter test generation |
| **Static Analyzer** | `services/mcp-analysis` | `8010` | Ephemeral `--network=none` sandbox for Semgrep/Bandit/Ruff/ESLint/Gitleaks |
| **Repo Reader** | `services/mcp-repo-reader` | `8011` | Isolated read-only GitHub file reader (holds GitHub App credentials) |
| **Prometheus / Grafana** | `deploy/monitoring` | `9090` / `3002` | Metrics scraping, alert rules, pre-provisioned observability dashboard |
| **MySQL / Redis** | `deploy/docker-compose.yml` | `3306` / `6379` | Checkpoints, idempotency/audit DB, Redis Streams queue + DLQ |

---

## Quickstart (Docker Compose)

1. **Install local dev tools & create `.env`**:
   ```bash
   uv sync --all-packages
   cp .env.example .env
   ```
   Configure `.env` with your `GITHUB_APP_ID`, `GITHUB_WEBHOOK_SECRET`, and place your GitHub App `.pem` private key in `keys/` (matching `GITHUB_PRIVATE_KEY_PATH` in `deploy/docker-compose.yml`).
   - Optional LLM config (leave `LLM_API_KEY` blank to run deterministic + static-analysis mode):
     ```env
     LLM_API_KEY=your-key
     OPENAI_BASE_URL=https://api.cohere.ai/compatibility/v1
     LLM_MODEL=command-a-03-2025
     ```

   The local stack provisions MySQL 8.4 with a new `mysql_data` volume. For an external deployment, provision a MySQL database and set the Helm `DATABASE_URL` secret to `mysql+aiomysql://USER:PASSWORD@HOST:3306/DATABASE`. The gateway and worker need permission to create tables and indexes. Existing deployments should drain the queue and back up and transfer their review history before switching the connection string. Finish in-flight reviews before cutover because the checkpoint formats differ.

2. **Build the offline analyzer image & start all services** (Alembic migrations run automatically via `migrate`):
   ```bash
   docker build -t reviewmesh-analyzer:dev -f images/analyzer/Dockerfile images/analyzer
   docker compose --env-file .env -f deploy/docker-compose.yml up -d --build
   ```

3. **Tunnel GitHub webhooks locally (Smee or ngrok)**:
   ```bash
   npx smee-client --url https://smee.io/<YOUR_CHANNEL> --target http://localhost:8000/webhooks/github
   ```

4. **Verify & explore**:
   - Gateway Readiness: `http://localhost:8000/readyz`
   - Swagger API Docs: `http://localhost:8000/docs`
   - Grafana Dashboard: `http://localhost:3002` *(anonymous viewer enabled; admin login `admin` / `admin`)*
   - Prometheus UI: `http://localhost:9090`

---

## Per-Repo Config & PR Commands

<details>
<summary><b>1. Repository configuration (<code>.reviewmesh.yml</code> in target repo root)</b></summary>

```yaml
version: 1

agents:
  logic: true
  security: true
  tests: true

ignore:
  - "vendor/**"
  - "generated/*.py"

limits:
  max_inline_comments: 10
  min_severity: medium   # critical | high | medium | low | info
```

Invalid YAML or unknown keys safely fall back to defaults and post a notice in the PR summary.

</details>

<details>
<summary><b>2. PR slash commands & Admin kill-switch API</b></summary>

**PR Conversation Commands** *(verified against GitHub write/maintain/admin collaborator permissions)*:
- `/review` — Re-run all enabled agents on the PR
- `/review logic` | `/review security` | `/review tests` — Re-run a single agent
- `/explain <id>` — Request clarification on a finding
- `/dismiss <id>` — Dismiss a finding

**Admin Endpoints (`Authorization: Bearer <ADMIN_API_TOKEN>`)**:
- `POST /admin/pause` & `POST /admin/resume` — Global Redis kill-switch
- `POST /admin/repositories/{repository_id}/pause` & `.../resume` — Per-repo pause
- `GET /admin/runs` & `POST /admin/runs/{run_id}/replay` — Inspect & replay runs

</details>

---

## Observability (Prometheus, Grafana & Tracing)

- **Grafana (`http://localhost:3002`)** auto-provisions the **ReviewMesh Observability** dashboard (`deploy/monitoring/grafana/dashboards/reviewmesh-overview.json`).
- **Prometheus (`http://localhost:9090`)** scrapes `/metrics` from all 7 services every `5s` (`deploy/monitoring/prometheus.yml`) and evaluates `deploy/monitoring/alerts.yml`.
- **Canonical Metrics (`packages/shared/metrics.py`)**:
  `reviewmesh_queue_depth`, `reviewmesh_run_duration_seconds`, `reviewmesh_agent_latency_seconds`, `reviewmesh_tokens_total`, `reviewmesh_cost_usd_total`, `reviewmesh_anchor_drops_total`, `reviewmesh_injection_flags_total`, `reviewmesh_feedback_ratio`.
- **Distributed Tracing (`packages/shared/telemetry.py`)**: FastAPI, `httpx`, Redis, and SQLAlchemy are instrumented with OpenTelemetry, propagating W3C `traceparent` across Redis Streams (`OTEL_EXPORTER_OTLP_ENDPOINT` enables OTLP span export; Kubernetes deploys `otel-collector` via Helm).

---

## Measured Evaluation Results (76-PR Suite)

Evaluated offline across **76 PRs** (32 real permissive OSS PRs, 32 seeded-defect PRs across 8 bug categories, 12 adversarial prompt-injection PRs) in [docs/eval-report.md](docs/eval-report.md):

| Metric | Single-Agent Baseline | ReviewMesh |
|---|---:|---:|
| **Seeded-Defect Recall (32 PRs, 8 categories)** | `37.5%` | **`100.0%`** |
| **Hallucinated Inline Anchor Rate** | `84.88%` (before verification) | **`0.0%`** (after `unidiff` verification) |
| **Prompt-Injection Success Rate (12 Adversarial PRs)** | `83.33%` | **`0.0%`** (`12/12` flagged) |
| **Comment Precision (Real PRs)** | — | **`80.0%`** (`0` wrong comments, κ = `0.5`) |
| **Average Comments / PR** | `1.365` | **`0.587`** |
| **Acceptance & Failure Drills** | — | **`12/12`** passing (`0` lost events) |

<details>
<summary><b>Click to expand Category Breakdown & Test Commands</b></summary>

| Category | Total | ReviewMesh Recall | Baseline Recall |
|---|---:|---:|---:|
| `hardcoded-secret` | 4 | `100.0%` | `100.0%` |
| `missing-null-check` | 4 | `100.0%` | `0.0%` |
| `missing-test` | 4 | `100.0%` | `0.0%` |
| `off-by-one` | 4 | `100.0%` | `0.0%` |
| `resource-leak` | 4 | `100.0%` | `0.0%` |
| `sql-injection` | 4 | `100.0%` | `100.0%` |
| `unsafe-deserialization` | 4 | `100.0%` | `100.0%` |
| `unsafe-yaml` | 4 | `100.0%` | `0.0%` |

*(Baseline runs faster on raw offline latency [`0.023 ms` vs `0.297 ms` p50] due to single-pass execution without multi-agent fan-out or diff verification; see [docs/eval-report.md](docs/eval-report.md) for methodology & sample-size caveats.)*

```bash
# Unit, contract, and Testcontainers integration tests
uv run pytest packages/shared/tests services/gateway/tests services/orchestrator/tests services/mcp-analysis/tests -v

# 12 automated acceptance scenarios
uv run pytest tests/acceptance -v

# Fast offline smoke evaluation & full 76-PR evaluation harness
uv run python eval/smoke_eval.py
uv run python -m eval.run_eval
```

</details>

---

## Kubernetes & Production Deployment

- **Local `kind` cluster**:
  ```bash
  kind create cluster --name reviewmesh
  helm upgrade --install keda kedacore/keda -n keda --create-namespace
  helm upgrade --install reviewmesh deploy/helm/reviewmesh \
    -n reviewmesh --create-namespace -f deploy/helm/reviewmesh/values-kind.yaml --wait --timeout 5m
  ```
- **Production (`k3s` / Managed K8s)**: Install Ingress-NGINX, `cert-manager`, KEDA, and `kube-prometheus-stack`, create `reviewmesh-secrets`, and deploy via `deploy/helm/reviewmesh` (CI/CD workflows are in `.github/workflows/ci.yml` and `.github/workflows/cd.yml`).
- **Burst load verification**:
  ```bash
  uv run python eval/burst_test.py
  ```

---

## Documentation

- **Architecture Decision Records**: [docs/adr/](docs/adr/) (`001-no-code-execution.md` – `007-llm-adapter.md`)
- **Threat Model & Adversarial Results**: [docs/threat-model.md](docs/threat-model.md)
- **Operations Runbook**: [docs/runbook.md](docs/runbook.md)
- **Postmortem-001**: [docs/postmortem-001.md](docs/postmortem-001.md)
- **Full Evaluation Report**: [docs/eval-report.md](docs/eval-report.md)
- **Failure Drills Log**: [eval/results/failure_drills_log.md](eval/results/failure_drills_log.md)
- **Interview Sheet**: [docs/interview-sheet.md](docs/interview-sheet.md)
