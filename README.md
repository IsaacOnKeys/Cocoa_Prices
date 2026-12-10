# Cocoa Price Analytics and Forecasting

[![Python test coverage](https://raw.githubusercontent.com/IsaacOnKeys/Cocoa_Prices/coverage-badge/coverage.svg)](https://github.com/IsaacOnKeys/Cocoa_Prices/actions/workflows/ci.yml)

A deployed Google Cloud data platform that turns cocoa, oil and weather data
into a validated daily analytics release and one **40-day-ahead cocoa price
forecast**. An analyst can explore price history, compare potential drivers and
check which observations and model support a forecast.

**My contribution:** I designed, implemented and deployed the ingestion services,
warehouse models, orchestration, infrastructure, dashboard and operational
controls, including automated tests, release validation and recovery procedures.

**Stack:** Python 3.11 · Cloud Run functions · Pub/Sub · Cloud Storage · Airflow 3.4 ·
Docker Compose / PostgreSQL 16 · BigQuery / BigQuery ML · Apache Beam · Terraform ·
Cloud Monitoring · GitHub Actions

**[Explore the dashboard](https://datastudio.google.com/reporting/0458444b-cbb3-4adf-afad-6e9b2ebb93ff)**
· [Review the code](#code-review-route)
· [See the architecture](#architecture-and-tradeoffs)

## Demonstrated results

| Capability | Verified result | Evidence |
| --- | --- | --- |
| Live pipeline, December 4, 2026 | All **nine Airflow tasks succeeded**; **39 quality checks returned zero violations**; the published BigQuery release and durable success manifest reconciled. | [Live validation](docs/operations/airflow3-migration.md#authorized-live-cycle-2026-12-04) |
| Atomic publication and rollback | Six serving tables and their release marker commit together. Interruptions at three publication stages preserved all six serving fingerprints; retry and rollback passed. | [BigQuery resilience drill](docs/operations/atomic-analytics-release.md#validation) |
| Runtime recovery, December 4, 2026 | The post-cycle encrypted backup restored into isolation in **139.71 seconds**, including scheduler health. | [Backup and restore verification](docs/operations/airflow3-migration.md#authorized-live-cycle-2026-12-04) |
| Historical repair | **218 archived Brent prices** were published through the reviewed repair path; every price matched the archive and the repaired chart rendered in a signed-out browser. | [Warehouse and browser verification](docs/operations/bi-report.md#published-consumer-corrections-november-2-1421-berlin) |

The Airflow 3 migration also passed **685 unit/contract tests** and preserved
existing run history and encrypted configuration. These are dated validation
results; recurring reliability and forecast performance are measured separately.

Validation spans [credential-free CI](.github/workflows/ci.yml),
[real component checks](docs/operations/integration-testing.md) for Functions
Framework, Airflow failure propagation and Beam IO, and isolated cloud recovery
and publication drills. Secret scanning and dependency audits run in a separate
[security workflow](.github/workflows/security.yml).

## Dashboard

[![Public dashboard showing January 2026 cocoa prices and indexed cocoa and Brent series](docs/images/dashboard-history.png)](https://datastudio.google.com/reporting/0458444b-cbb3-4adf-afad-6e9b2ebb93ff)

*Signed-out capture, November 2, 2026; January 2026 selected. Gaps preserve
unavailable source observations.*

The two-page report combines historical comparisons, forecast origin/target/model
context, delivery status, source freshness, measurement age, imputation and
issued-forecast evaluation. A [versioned BI contract](bi/looker_studio_report.json)
defines units, aggregation and filters; [browser and warehouse checks](docs/operations/bi-report.md)
verify the displayed product against accepted releases.

## Architecture and tradeoffs

```mermaid
flowchart TB
    Sources["ICCO / EIA / NASA POWER"] --> Producers["Python producer functions"]
    Producers --> Queue["Pub/Sub: Avro records"]
    Queue --> Consumer["Cloud Run staging consumer"]
    Consumer --> Staging["BigQuery staging"]
    Staging --> Build["Freeze inputs and reviewed model; build and validate candidates"]
    Build --> Release["Atomic release: six tables + release marker"]
    Release --> BI["Serving views / Looker Studio"]
    Airflow["Scheduled VM: Airflow + PostgreSQL in Docker Compose"] -. "acquire and gate all feeds" .-> Producers
    Airflow -. "submit verified release procedure" .-> Build
```

| Decision | Reason and tradeoff |
| --- | --- |
| Serverless ingestion; scheduled Airflow VM | Consumers accept deliveries independently of VM uptime. LocalExecutor keeps orchestration simple and inexpensive; the single VM depends on tested recovery. |
| Pub/Sub and append-only staging | Decouples acquisition from processing. Explicit identities and logical deduplication handle redelivery. |
| Frozen candidates; transactional publication | Retries use the same inputs/model, and readers retain the last accepted product. Versioned artifacts add storage and recovery bookkeeping. |
| Warehouse SQL and BigQuery ML | Transformations and inference stay close to the data. Query limits and deliberate model promotion control warehouse work. |
| Separate daily and historical paths | Small daily acquisitions remain predictable. Manual Beam backfills require isolated candidates and review before publication. |

[Infrastructure ownership](docs/infrastructure/gcp-inventory.md) separates
Terraform resources from application SQL, runtime state and secrets.

## Data, coverage and modeling

A small daily analytical workload: **10,559 records in retained bootstrap
snapshots**, with history beginning in **2014**. The [historical manifest](data/historical_manifest.yaml)
records these archive counts, ranges, object generations and checksums:

| Source | Measurement | Archived coverage | Records |
| --- | --- | --- | ---: |
| ICCO | Cocoa price, EUR/metric tonne | 2014-01-02–2025-10-01 | 3,020 |
| EIA RBRTE | Europe Brent spot, USD/barrel | 2014-01-02–2026-10-20 | 3,249 |
| NASA POWER | Precipitation, mm/day; dimensionless root-zone wetness at a Côte d'Ivoire point | 2014-01-01–2025-09-29 | 4,290 |

Daily acquisitions and reviewed repairs extend these snapshots. Coverage varies
by feed; unavailable observations remain explicit. Observation, acquisition and
supplier publication times stay separate, with unknown publication times NULL.
EIA API observations are corroborated against its published table; the legacy
`brent_price_eu` field retains **USD/barrel** units.

The warehouse models acquisition, delivery and release as distinct identities:

- **Archive:** exact serialized batches identified by acquisition/content hash
  and immutable object generation.
- **Staging:** append-only attempts with `acquisition_id`, `observation_id` and
  `delivery_id` separating acquisition, dated content and transport delivery.
- **Curated facts and features:** one resolved observation per source/date,
  followed by a daily calendar join with explicit missingness, age, lags and labels.
- **Releases and serving:** artifacts partitioned by business date and clustered
  by release ID; six published tables, stable BI/status views and retained
  original forecast issues.

[SQL walkthrough](sql/README.md):
[curation](sql/01_curated_data/README.md) →
[features](sql/02_feature_engineering/README.md) →
[training](sql/03_model_training/README.md) →
[prediction](sql/04_prediction/README.md) →
[evaluation](sql/05_evaluation/README.md).

## Data integrity and recovery

The [quality and trust audit](docs/operations/data-quality-audit.md) maps all
15 topics to controls, observable evidence and remaining gaps. The
[data catalog](docs/data-catalog.md) defines 26 native assets and 234 columns,
including units, ownership and declared lineage with impact tracing.
[Source advisories](docs/operations/source-quality-monitoring.md) expose volume,
missingness, distribution shifts and explicit evidence limits in the watchdog.

| Control | Implementation and evidence |
| --- | --- |
| Complete, bounded acquisition | Avro contracts, deadlines and selective retries. All three feeds require generation/hash-verified receipts, exact revision inventories, staging reconciliation and freshness checks. Revision overlap expands from 30 to at most 90 dates. [Schemas](schemas/README.md), [requests](docs/operations/bounded-source-requests.md), [completion gates](docs/operations/required-feed-completion.md) |
| Revisions and missingness | Non-null corrections update facts; missing revisions preserve known values; conflicting revisions fail. Carry is limited to 7/14/7/7 calendar days for cocoa/oil/rain/wetness, with visible age/imputation. [Revisions](docs/operations/deterministic-source-revisions.md), [bounded fill](docs/operations/bounded-forward-fill.md) |
| Quality and publication | Checks reconcile provenance, keys, domains, source values, features, labels and forecasts. Frozen inputs/model, SQL-body pins, baseline fingerprints and deterministic job IDs protect retries. [Quality SQL](sql/quality/), [publication](docs/operations/atomic-analytics-release.md) |
| Traceability | Durable manifests bind code/configuration hashes, source receipts, model, quality results, task states and warehouse usage. Original forecast issues survive later releases. [Manifests](docs/operations/run-manifests.md), [issued history](docs/operations/issued-forecast-history.md) |
| Delivery recovery | Archive before publishing; replay preserves original identities/times. Invalid records require durable evidence before ACK; retryable failures remain unacknowledged. Permission-failure and ledger-controlled dead-letter recovery were exercised. [Archives](docs/operations/daily-raw-inputs.md), [quarantine](docs/operations/invalid-record-quarantine.md), [dead letters](docs/operations/dead-letter-recovery.md), [cloud drill](docs/operations/recovery-demonstration.md) |
| Repair and restore | Reviewed, generation/hash-pinned historical repairs enter a normal release. Fingerprint-checked rollback restores serving data; encrypted runtime backups retain image hashes and secret key-version references. [Historical repair](docs/operations/safe-backfill-repair.md), [rollback SQL](sql/procedures/rollback_analytics_release.sql), [runtime restore](docs/operations/runtime-backup-restore.md) |

## Security, delivery and operations

- **Scoped access:** separate workload identities, authenticated invocation,
  OIDC transport, IAP administration and private buckets. Secret Manager and
  short-lived credentials keep secrets outside Git and deployment bundles.
  [Security and permission probes](docs/operations/security-governance.md)
- **Infrastructure as code:** Terraform manages 135 cloud resources and a separate
  state bucket. Full live plans matched the managed infrastructure on December 9,
  2026; all five deployed function archives matched repository source.
  [Scope and inventory](docs/infrastructure/terraform.md).
- **Reproducible delivery:** versioned private Terraform state, deterministic
  ZIPs, Git-pinned bundles, SHA-pinned Actions, digest-pinned images and separate
  Python constraints. Application SQL, Airflow runtime and data restoration have
  separate deployment steps; promotion retains compatible versions and rollback
  artifacts. [Terraform](infra/terraform/README.md), [deployment](docs/operations/application-deployment.md)
- **Operational visibility:** correlated logs/metrics cover runs, source ages,
  request errors/latency, backlog, dead letters and VM health. An independent
  watchdog and email alerts detect missed starts, deadlines and recovery failures.
  [Telemetry](docs/operations/operational-telemetry.md), [alerts](docs/operations/actionable-alerts.md)
- **Bounded execution:** Berlin/DST-aware weekday startup 18:30, DAG 19:00,
  delivery deadline 20:00 and daily shutdown 20:30. One active run, stale-work
  guards, zero serverless minimums, instance caps, lifecycle policies and query
  limits constrain usage. [Scheduling](docs/operations/safe-vm-scheduling.md), [FinOps](docs/operations/finops.md)

Airflow 3.4/PostgreSQL 16 replaced the Airflow 2 security exception. The resolved
441-package graph had no known Python advisories at validation on December 4,
2026. Optional Beam dependencies retain documented patch debt; this audit does
not cover every OS or managed dependency. [Migration](docs/operations/airflow3-migration.md),
[security review](docs/operations/security-governance.md).

## Forecasting and operating scope

BigQuery ML uses L2-regularized linear regression with nine predictors: current
cocoa price, 1/7/28-day lags, seven-row Brent/rain/wetness means and calendar
categories. Each release produces **one forecast for business date +40 calendar
days**, retaining issue time, input cutoff, model and source vintages. Daily
runs reuse the approved model. Manual promotion requires a documented cutoff,
at least 365 training rows, 20 matched held-out origins, valid predictions and a
baseline-relative MAE gate. [Model policy](docs/operations/manual-model-policy.md)

Chronological simulations and issued-forecast tracking compare against
persistence and weekly-seasonal benchmarks. A documented 53-origin local ridge
experiment informs development; fitted historical scores are labeled separately.
Live predictive performance remains under evaluation. Historical simulations use
revised source history and explicit publication-lag assumptions.
[Evaluation methods and results](docs/operations/chronological-evaluation.md)

Targets are 99% on-time delivery over 100 operating weekdays, at most one
operating day of acquisition loss and recovery by the next deadline. The
recorded handoff verified one on-time scheduled run; three earlier weekdays were
unverified. Long-term reliability and an ordinary month's recurring bill remain
ongoing measurements. The hosting target is below EUR 5/month (EUR 10 acceptable);
budget notifications prompt review and do not cap spending.
[Service evidence](docs/operations/operational-handoff.md), [cost evidence](docs/operations/finops.md)

Public BI uses delegated owner credentials and a query allowance; source caching
can briefly show different release contexts across charts. Regional workloads
coexist with automatically replicated secrets and global logs.
[BI access and refresh](docs/operations/bi-report.md), [data governance](docs/operations/security-governance.md)

## Code review route

| Start here | What to inspect |
| --- | --- |
| [Airflow DAG](airflow/dags/cocoa_daily.py) | Required-feed dependencies, receipt reconciliation, execution bounds and deterministic jobs. |
| [Release procedure](sql/procedures/run_analytics_release.sql) and [quality checks](sql/quality/) | Frozen inputs, independent validation, retained candidates and transactional publication. |
| [Terraform](infra/terraform/) | Identity boundaries, state ownership, storage, scheduling and monitoring. |
| [Recovery tests](tests/unit/test_recovery_handoff.py) and [native recovery matrix](docs/operations/recovery-demonstration.md) | Process-death/redelivery behavior, archive replay and local/cloud evidence. |
| [Release packager](scripts/deploy/package_release.py) | Git-pinned artifacts, manifest verification and separation of packaging from deployment. |

## Run local checks

Create and activate a Python 3.11 environment (`py -3.11 -m venv .venv` on
Windows or `python3.11 -m venv .venv`), then run:

```bash
python -m pip install -r requirements-dev.txt
python -m ruff check .
python scripts/development/check_syntax.py
python scripts/deploy/package_functions.py all
python -m pytest -q --basetemp=.build/pytest
git diff --check
```

These checks require no GCP credentials; tests block external sockets.
Packaging creates five function roots/ZIPs in `.build/functions/`. Keep development,
operations, evaluation, function, Airflow and Beam environments separate. Cloud
deployment and recovery follow the linked runbooks.

Possible next steps are tracked in the [roadmap](docs/operations/roadmap.md).

Code uses [Apache License 2.0](LICENSE); third-party data retains its own terms
and attribution. Full source archives and private operational receipts stay
outside Git.
