# Isolated integration tests and runtime dependencies

Ordinary CI runs credential-free unit tests and real local Beam graphs on Python 3.11. The manually dispatched `Runtime components` workflow adds native Airflow failure propagation and container/dependency checks for Beam and five isolated function environments. Neither workflow has GCP authentication, secrets or permission to deploy, or invokes suppliers or paid training. Dispatch the container workflow when runtime dependencies or component behavior change.

## Python coverage and GitHub badge

CI measures statement and branch coverage with coverage.py, including unexecuted
Python files under `functions`, `airflow/dags`, `pipelines` and `scripts`.
Tests, generated files and dependencies are outside that source scope. The total
percentage combines covered statements and branch opportunities; it is not the
percentage of data-quality topics or live cloud paths verified. The coverage
plugin maps executed packaged function copies to their repository source only
when filename and SHA-256 identify one byte-identical source file. Changed or
ambiguous copies receive no source attribution. Airflow extracted-function tests
retain the original source filename and AST line numbers. Neither mechanism
changes application code or the fixture's runtime file/resource paths.
The Beam check uses its own constrained environment, actual DirectRunner graphs
and local file IO. All network connections are forbidden. Coverage from its
malformed-input and conflicting-revision cases is appended to the unit results.
SQL/Terraform checks, native Airflow execution and live cloud probes remain separate.

The December 9 investigation found that excluded temporary function packages and
synthetic Airflow filenames understated the first baseline. Correcting attribution
alone raised the same test run from 36.2% to 47.2%, with an unchanged denominator.
The corrected baseline was **47.4% overall**, with 692 passing tests. The expanded
suite now covers watchdog requests and failure reporting, complete DAG construction,
backup encryption and restore orchestration, reviewed model/rollback commands,
historical repair controls, and diagnostic setup/exercise/cleanup transitions.
Retained-input reconstruction runs real Avro archives through the packaged ingestion
handler. Cloud boundaries are simulated; these tests do not establish native provider
behavior or execute the BigQuery SQL engine.

Local validation on December 9: **990 tests passed**, followed by all three real
Beam graphs with network access blocked (15 valid and 18 rejected fixture rows).
Combined coverage was **90.3%**: **92.4% of statements** and **83.9% of branches**
across 50 source files. This is local evidence; hosted CI and badge publication
must pass after the changes reach GitHub.

Each CI run retains a 14-day `coverage-report` artifact with HTML, XML, JSON and
the measured SVG badge, plus a GitHub job summary. After successful pushes to the
default branch, a separate job publishes the badge and source commit/run reference
to the generated `coverage-badge` branch. Only that publishing job has repository
write permission; pull requests cannot update the badge. No external coverage
account, token or Pages configuration is required. The README badge links to CI;
its percentage reflects the latest successful default-branch publication, not an
unmerged pull request. It becomes available after the first successful push/run.

To reproduce the combined result after installing `requirements-dev.txt`
(commands below use Bash; activate the development environment first):

```bash
python -m coverage run -m pytest -q --basetemp=.build/pytest-coverage
python -m venv .build/beam-test-env
.build/beam-test-env/bin/python -m pip install -r pipelines/requirements.txt -c pipelines/constraints-python311.txt coverage==7.18.0
PYTHONPATH="$PWD" .build/beam-test-env/bin/python -m coverage run --append tests/component/run_backfill_coverage.py --output-dir .build/coverage/beam-fixtures --recovery-cases --revision-cases
python -m coverage report
python -m coverage json
python -m coverage html
python scripts/development/coverage_badge.py
```

Reports and the coverage database stay in ignored `.build/coverage/`. Use a new,
empty Beam output directory for each rerun. On Windows, use the environment's
`Scripts/python.exe` and set `PYTHONPATH` to the repository root. CI enforces
**90% combined statement/branch coverage** after both suites. Unexecuted application
files remain in the denominator; no coverage exclusions were added.

## Dependency ownership

| Environment | Requirements / constraints | Validation |
| --- | --- | --- |
| Airflow | `airflow/requirements.txt`, `airflow/constraints-python311.txt` | Digest-pinned Python 3.11 image, pip check, application DAG import and actual task failure propagation |
| Beam | `pipelines/requirements.txt`, `pipelines/constraints-python311.txt` | Digest-pinned Python 3.11 image, pip check, real DirectRunner reads/transforms/writes with malformed and conflicting revisions |
| Each function | `functions/<feed>/requirements.txt`, adjacent `constraints-python311.txt` | Independently resolved Linux Python 3.11 graph, pip check, exact-version assertions and packaged entrypoint import |
| Local checks / cloud diagnostics | `requirements-dev.txt`, `requirements-ops.txt` | Separate environments, deliberately pinned direct dependencies; neither is a production runtime lock |

Airflow constraints pin the Airflow 3.4.0 Python 3.11 base image's graph with compatible advisory fixes, verified against the installed 441-package graph. See the [December 4 migration](airflow3-migration.md). Beam constraints retain their validated 2026-10-28 image resolution. The function constraints below describe their original candidate validation; subsequent activation is recorded separately. All function ZIPs explicitly include their own constraints file. Keep environments separate: the Airflow provider and Beam have different compatible transitive requirements, so forcing one global lock would break isolation.

Constraints fix Python package versions, not package hashes, operating-system packages, the managed Cloud Run build toolchain or availability of historical artifacts. Container bases are pinned by digest; installed OS build tools still follow the distribution repositories. Retained validated runtime images remain the recovery source. Change a direct requirement and regenerate its environment's constraints together, review the diff, run that component workflow, then promote through the application deployment process. Do not silently regenerate constraints during deployment.

## Test paths and evidence

The new recovery handoff check runs the real archive producer, verifier, replay and push handler together, including a crash after sink acceptance and before ACK. Its IO is deliberately simulated; the production grouping SELECT is exercised through SQLite dialect adaptation. See [recovery evidence](recovery-demonstration.md).

`scripts/diagnostics/validate_airflow_runtime.py` imports the current nine-task DAG in a fresh SQLite metadatabase and checks its exact task identities. An isolated three-task DAG then verifies source failure, downstream publication becoming upstream_failed, and a final task reading those states through the Execution API while preserving a failed run. It requires no GCP credentials and cannot publish. Set a fresh `isolated-*` Airflow home, matching SQLite connection, LocalExecutor and `LOAD_EXAMPLES=False` as in the component workflow. The probe creates its own disposable DAG bundle for Airflow 3 serialization.

`scripts/diagnostics/validate_backfill_runtime.py` runs all three actual Beam graphs with temporary local fixtures and real file IO; production sink bindings are replaced at the IO boundary. Its `--recovery-cases --revision-cases` options exercise rejection evidence and conflicting revisions. Cloud mode additionally requires a fresh dataset in the guarded `runtime_validation_YYYYMMDD_8hex` namespace with matching ownership labels. Production destinations are rejected.

Existing small controlled GCP paths remain available; they are operator-run rather than credentialed PR jobs:

1. `validate_ingestion.py prepare/exercise/verify/cleanup --state <new receipt>` uses isolated function routes, subscriptions and dataset for actual Avro push-to-staging and sink failure/retry behavior. Retain the receipt and use its matching cleanup; never point it at serving staging.
2. `validate_atomic_delivery.py prepare/smoke/cleanup --receipt <new receipt>` creates guarded isolated staging, delivery, model and serving datasets. It exercises actual SQL quality checks, freeze and publication with synthetic facts. `exercise` additionally injects transactional failures, and `rollback` tests serving recovery. This path creates BigQuery ML test models and incurs query/training charges: reuse existing receipts unless publication semantics changed. Its per-query ceiling is 2 GiB, not a total monetary cap.
3. `validate_backfill_runtime.py --cloud-dataset <owned empty dataset>` verifies actual BigQuery/GCS loads. It is optional and must use the namespace and labels above; remove its dataset and scoped temporary grants afterwards.

These probes have already been exercised natively: [Python 3.11 source-to-publication validation](python311-runtime.md), [consumer cutover](ingestion-cutover.md), [atomic publication](atomic-analytics-release.md), and [current backfill/repair SQL validation](safe-backfill-repair.md). They cover real IO and SQL separately from credential-free CI. They are evidence of those revisions and probes, not proof that every future revision or hosted CI run passed. Item 31 does not require another paid end-to-end run merely to add dependency constraints and reusable component checks.

Hosted workflow execution and production promotion of the new candidate constraints are separate from local validation. The existing live runtime remains the accepted deployment until the controlled deployment gates pass.

Subsequent activation: item 33 promoted all five function constraints from the verified `237965d` application bundle. Serving archive members match those exact artifacts, while Python behavior and Avro schemas remain unchanged; see [security/deployment evidence](security-governance.md). The item 31 receipts below remain the original local validation record.

## Validation receipt, 2026-10-31

Both constrained images rebuilt locally and passed pip check. Airflow Python 3.11.10 imported all nine application tasks; the fault-injection DAG finished failed with source=failed and publish=upstream_failed. Beam Python 3.11.18 / 2.65.0 ran all three DirectRunner graphs with network disabled: five valid facts per feed, with cocoa/oil/weather rejection counts 6/5/7 and revision/evidence assertions passing. All five packaged functions installed in separate Linux Python 3.11.18 environments, passed pip check and exact resolved-version checks, and imported their entrypoints with network disabled (44/43/41/24/23 packages respectively). No supplier was invoked. Six focused packaging tests, targeted Ruff, workflow YAML parsing and diff whitespace checks passed. Private local logs are under `.build/item31/`.

The first Airflow probe used an outdated ten-task assumption; its assertion was corrected to the current exact task set before the successful run. An existing generated artifact directory correctly rejected unexpected files; validation used fresh `.build/item31-functions/` output instead. No existing artifacts were removed. Hosted CI, Dataflow workers and a fresh paid GCP end-to-end cycle were not run; previously recorded native evidence is reused as described above. No cloud resources were started, deployed or changed.
