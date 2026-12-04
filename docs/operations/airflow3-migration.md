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

Local validation on December 4, 2026: 685 unit/contract tests passed; the native
Airflow 3 probe imports all nine application tasks and verifies source failure,
blocked downstream publication and Execution API state reads. The candidate
passes `pip check` and the dependency advisory audit. Live promotion evidence
is recorded after the metadata-copy and runtime gates complete.
