# Airflow 3 migration

Target: Airflow 3.4.0, Python 3.11 and PostgreSQL 16. The digest-pinned image,
direct requirements and resolved constraints live under `airflow/`. Google,
FAB and standard providers are explicit dependencies. Additional pins patch
packages bundled in the official image; the Google AI and LiteLLM versions
must be resolved together rather than overriding incompatible dependencies.

## Runtime changes

The API server replaces the webserver. A separate DAG processor parses the
application. LocalExecutor and the existing triggerer remain; API workers,
task parallelism and parsing processes are bounded to one for the existing VM.
The cron data-interval setting explicitly preserves the previous timetable.
The DAG uses SDK Variables and standard-provider operators/sensors. Task-state
reads for manifests use the Execution API, and task logs use Python logging.
Missing or failed upstream tasks still prevent a successful final manifest.

Startup derives a domain-separated JWT signing key from the existing Fernet
secret, without printing either key. All Airflow services share that key.
Fernet rotation therefore also requires restarting all services together.
Existing FAB users and encrypted connections/Variables are retained.
Administrative readiness and restore subprocesses explicitly select Airflow's
server context for metadata access; task code continues to use the Execution API.

The new Compose definition uses `airflow_postgres16-db-volume`. Never point
PostgreSQL 16 at the original PostgreSQL 13 data directory. `airflow-init` is
an explicit maintenance-profile migration command; ordinary startup does not
run database migrations or create replacement users.

Supply the existing database URI and PostgreSQL password through the private
runtime `.env`; the public Compose definition contains only required variable
references. Preserve its preimage when externalizing values from an older
installed Compose file. Prepare `/opt/airflow/config` with owner UID 1001 and
group 0 so the application can create its configuration file. Preserve existing
DAG, log and plugin ownership; application containers continue to run as 1001:0.

## Controlled cutover and rollback

1. Record the original VM power/pause state, installed files, image IDs and
   active work. Pause the idle DAG and take an encrypted runtime backup using
   the [existing recovery procedure](runtime-backup-restore.md).
2. Stop Airflow and retain its exact Compose/configuration/helper preimages.
   Take a consistent PostgreSQL custom-format dump. Retain the old volume and
   both accepted images; do not delete volumes or reset metadata.
3. Restore the dump into a separate PostgreSQL 16 volume. Run the identified
   Airflow 3 candidate's `airflow db migrate` against that copy only. Check run
   and task counts, FAB users, decrypted Variable/connection fingerprints and
   the nine-task application DAG before promotion.
4. Install the matching DAG, Compose and runtime/recovery helpers. Preserve
   externally supplied secrets and remove conflicting old Compose overrides
   only after saving their preimages. Start through `airflow-compose.service`.
   Verify API, scheduler, DAG processor and triggerer health, authentication,
   Google credential refresh and the installed procedure pin. Exercise native
   failure handling without acquiring supplier data or publishing warehouse SQL.
5. Restore the original pause state, take a matching encrypted backup, and
   return the VM to its original power state outside its operating window.

If any cutover gate fails, stop new services and restore the old files/image
selectors with the original PostgreSQL 13 volume. Do not run Airflow 2 against
the upgraded schema, or attempt a database downgrade as the rollback path.
After new production runs begin, reconcile their warehouse jobs and metadata
before reverting to the earlier database snapshot.

Cloud deployment follows [identified application promotion](application-deployment.md).
Airflow metadata includes run history, XCom, Variables, connections and users;
its preservation is separate from BigQuery tables and retained source archives.

## Validation status

Validation on December 4, 2026:

- 685 unit/contract tests passed, with Ruff and Python/shell syntax checks.
  The native probe passed locally and on the VM. A disposable full service
  stack also verified login and actual LocalExecutor task execution over HTTP.
- The deployed 441-package graph exactly matched its constraints, passed
  `pip check`, and had no known Python advisories in the recorded audit.
- Metadata comparison preserved 425 runs, 6,489 current task instances,
  17 Variables and two connections, including decrypted fingerprints and user
  records. Task comparisons normalized the old `map_index` to Airflow 3.4's
  `region_index` and selected current `working_set` rows.
- All deployed service health checks passed. The retained user authenticated,
  all nine tasks were visible, Google credentials refreshed and the unchanged
  warehouse procedure pin matched.
- A new encrypted backup restored successfully into isolation in **157.86
  seconds**, including metadata, Fernet decryption, Google credential refresh,
  DAG import and scheduler health. Isolated restore resources were cleaned up.
  The original PostgreSQL 13 volume and image remain available for rollback.
  The original unpaused DAG setting was restored while services were stopped.
  The VM was returned to its original stopped state.
- Initial promotion did not invoke supplier acquisition, model training or
  warehouse publication. The separately authorized live cycle is recorded below.

Deployed application source: `542c913d05e84d11dd85c8217abd0384c514e5cf`.
Image: `sha256:0e912f2711fdd4af5400368436af81539115599360af6106aec62c7ad47005b8`.
Bundle manifest SHA256:
`4ac3e2330729cd85336bdbcb9e9e539db99784b21002c87288774c532db2f401`.
The post-upgrade backup receipt is
`gs://cocoa-prices-430315-runtime-backups/runtime/20261204T114611Z_61ce1308108e42b08991bd081f11ae89.json`,
generation `1796384771467992`.

Private receipts and configuration preimages are retained under
`/opt/airflow/migration-airflow3-20261204/` on the VM, with local validation
evidence in `.build/airflow3/`. Credential-bearing preimages remain outside Git.

## Authorized live cycle, 2026-12-04

After explicit owner approval, one manual production cycle ran as
`manual__airflow3_migration_20261204`, with `engineering_validation=true`
to permit execution outside the evening service window. Source receipt,
freshness, model policy and publication quality checks remained active.

All nine tasks succeeded. The three suppliers were invoked, all source gates
passed, and the final durable manifest reported success. Release
`cb160d45da17d6bac9937d8ce36a9c1eaef688d02e7d9b02498bc45da771a72e`
was published at `2026-12-04T15:38:20.912Z`; the active release marker matched.
All **39 quality checks had zero violations**. The existing approved model
was reused, without retraining. The deterministic publication job completed
without error and reported 1,174,405,120 bytes billed.

Metadata now contains 426 runs and 6,498 task instances, exactly one run and
nine tasks above the migration baseline. Read-only warehouse reconciliation
is retained in `live-reconciliation.json` under the private evidence paths above.

A fresh encrypted post-cycle backup passed isolated recovery in **139.71
seconds**, including scheduler health; restore resources were cleaned up.
Receipt object: `runtime/20261204T154037Z_71b78471260f4a61a1a80313faa934a5.json`
in the same backup bucket, generation `1796398837703188`. Services were stopped
and the original unpaused DAG setting was restored offline before VM shutdown.
