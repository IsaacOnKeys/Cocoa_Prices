# Runtime layout and ownership

Supported layout recorded by the [Airflow 3 migration](airflow3-migration.md)
and the component deployment receipts. Inspect actual installed configuration
and overrides before deployment; repository changes do not install files or
change Airflow Variables.

## Daily execution

- Three producer functions acquire ICCO, EIA and NASA POWER data, archive inputs
  and publish schema-bound Avro records.
- Authenticated Pub/Sub push invokes the bounded `stage_analytics_data` Cloud
  Run function independently of VM uptime. Beam is used for historical backfills.
- Airflow 3.4 on Python 3.11 uses LocalExecutor with an API server, scheduler,
  DAG processor and triggerer. PostgreSQL 16 holds orchestration metadata.
- The nine-task `cocoa_daily` DAG requires exact receipts and freshness for all
  three feeds before invoking `analytics_delivery.run_daily_pipeline`.
- The DAG pins the procedure body and reattaches deterministic warehouse jobs.
  Frozen inputs, quality checks and atomic publication protect the six serving
  tables. `cocoa_related_studio.release_status` identifies the accepted release.

See [feed completion](required-feed-completion.md),
[atomic publication](atomic-analytics-release.md) and
[recorded live validation](airflow3-migration.md#authorized-live-cycle-2026-12-04).

## VM interfaces and recovery

| Repository input | Installed interface |
| --- | --- |
| `airflow/dags/cocoa_daily.py` | `/opt/airflow/dags/cocoa_daily_dag.py` |
| `airflow/docker-compose.yaml` | `/opt/airflow/docker-compose.yaml`, with private environment/configuration supplied separately |
| `scripts/operations/airflow_runtime.py` | `/usr/local/lib/cocoa/airflow_runtime.py`, invoked by `airflow-compose.service` |
| `scripts/operations/airflow_backup.py` | `/usr/local/lib/cocoa/airflow_backup.py`, invoked by `cocoa-airflow-backup.service` and its timer |
| `scripts/operations/airflow_restore.py` | `/usr/local/lib/cocoa/airflow_restore.py`, used for isolated recovery checks |

Cloud Scheduler starts the VM at 18:30 Monday-Friday and stops it at 20:30 daily,
Europe/Berlin. The DAG runs at 19:00 Monday-Friday. Startup loads secrets and
checks service/credential readiness. Shutdown remains bounded; interrupted work
requires reconciliation. See [scheduling](safe-vm-scheduling.md).

Compose uses the PostgreSQL 16 volume separately from the retained PostgreSQL 13
rollback volume. Ordinary startup does not migrate metadata or reset users.
The [encrypted backup and isolated restore](runtime-backup-restore.md) retain
metadata, installed configuration, image archives and exact key references.
Never point the new database image at the old data directory or run Airflow 2
against upgraded metadata.

Retired daily Beam sources, unit captures, stream helpers and the Airflow 2 shell
installers were removed from the checkout. Their final repository versions are
recoverable from Git revision `e49c025b5735143780ca56cb896f45ea562b6405`; exact
installed preimages and older rollback artifacts retain their separate receipts.
Disabled old VM copies are recovery evidence, not current deployment inputs.

## Managed functions and routing

| Source | Function / entry point | Trigger |
| --- | --- | --- |
| `functions/cocoa/` | `publish_price` | Authenticated HTTP from Airflow |
| `functions/oil/` | `publish_eia_data` | Eventarc via `eia-oil-trigger` |
| `functions/weather/` | `publish_weather_data` | Eventarc via `weather-trigger` |
| `functions/ingestion/` | `stage_analytics_data` | Authenticated push from the three staging subscriptions |
| `functions/monitor/` | `check_analytics_delivery` | Independent scheduled delivery check; see [watchdog configuration](../../functions/monitor/README.md) |

All five functions use Python 3.11 and separate self-contained packages created
by `scripts/deploy/package_functions.py`. Deploy from those prepared roots or
identified ZIPs; producers include the shared request policy and canonical schema.
Terraform owns verified source archive selectors and infrastructure settings.
Secret payloads and application SQL retain separate ownership.

The staging consumer has one CPU, 512 MiB memory, concurrency one, maximum three
instances, minimum zero and a 60-second timeout. Its runtime and push identities
are distinct. Accepted staging or verified durable quarantine permits ACK;
transient sink/storage failures remain retryable. Quarantine cannot satisfy feed
completion. See the [consumer contract](../../functions/ingestion/README.md).

The EIA credential is supplied through Secret Manager. Eventarc invocation,
secret access, producer publication and consumer staging permissions are separate
requirements. Verify deployed endpoints, identities, source bytes and Variable
overrides during promotion; defaults alone do not prove the effective route.

## Historical records

The [October 27 validation](release-validation-2026-10-27.md),
[EIA cutover](eia-cutover.md) and [consumer cutover](ingestion-cutover.md) retain
their dated findings and rollback boundaries. Later controls are documented in
[retry/delivery](retry-delivery.md), [input archives](daily-raw-inputs.md),
[quarantine](invalid-record-quarantine.md), [dead-letter recovery](dead-letter-recovery.md)
and [safe historical repair](safe-backfill-repair.md). Earlier provider/source
identities remain historical facts; they are not relabeled as current EIA data.
