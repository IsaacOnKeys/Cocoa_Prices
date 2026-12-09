# Data quality and trust coverage

Audit date: **December 9, 2026**. Scope: repository controls/tests, bounded
read-only BigQuery evidence, selected live metadata, monitoring policies and logs,
followed by catalog curation and a controlled monitoring rollout. No source
acquisition, warehouse publication, training or vulnerability scan was invoked. A recorded zero-violation result is not proof of every aspect of quality.

## Initial audit findings (before remediation)

- The accepted **December 8 release** was published, with **39 recorded SQL
  checks, zero error violations and zero warning violations**. The active marker
  referenced one published registry row. The stored procedure fingerprint matched
  the DAG's existing pin.
- The November 26–December 9 query window returned **10 distinct runs: eight
  successful and two failed**. One success was the authorized engineering run.
  Nine weekday business dates had passed their deadline; each had a recorded
  non-engineering run, with seven successes and two failures. This is not an
  on-time availability calculation or the 100-operating-day SLO measurement.
- The November 26 run failed at `wait_oil_rows`; November 27 failed at
  `trigger_cocoa`. Publication was `upstream_failed` in both cases. These runs
  have manifests but no release quality row because they stopped before SQL.
  Their specific root causes require the linked task/receipt evidence; absence
  of SQL violations must not be interpreted as success.
- Four Cocoa alert policies were enabled, each with a configured notification
  channel. The bounded log query returned 94 relevant records without a next-page
  token, including the November failure alerts, December 4 maintenance errors
  and subsequent watchdog completions. December 8's last observed completion
  reported zero alerts. This verifies configuration/logging, not email receipt.
- The existing native catalog returned **153 BigQuery entries**. All **25 core
  assets** in the [public catalog](../data-catalog.md) were indexed. Only **2/25
  assets** and **22/214 top-level columns** had descriptions. No project-defined
  aspect types were returned. Dataplex was enabled; Data Lineage was disabled.
  Earlier statements that the project had no catalog were too broad: technical
  indexing exists; curated business metadata and native lineage are incomplete.

Business dates, rather than dates embedded in scheduled run IDs, determine the
weekday audit. Today's deadline had not passed at inspection and was excluded.

## Coverage of all 15 topics

"Controlled" means an implemented bounded contract, not universal correctness.
"Partial" identifies a meaningful limit or missing control. Observability paths
are explicit even when the outcome is unavailable or unverified.

| Topic | Coverage and controls | Where to observe it / remaining boundary |
| --- | --- | --- |
| Accuracy | **Partial.** EIA API/table corroboration; independent source-to-curated and feature reconciliation. | Producer outcomes, `curated_source_alignment`, `joined_source_alignment`, feature checks. Cocoa/weather are not independently validated against a second authority; valid parsing does not prove publisher truth. |
| Completeness | **Partial.** Exact current-acquisition receipt inventory, staged-window bounds, source missingness and calendar/forecast cardinality. | `source_window_reconciliation`, `source_missingness`, calendar/key/count checks; `ls_series_quality`. This proves completeness against the accepted inventory, not that a publisher exposed every expected observation or all historical gaps are repaired. |
| Validity | **Controlled.** Avro/route contracts, identities, dates, finite values, domains and forecast constraints; durable quarantine. | `frozen_dates`, `frozen_row_shape`, `finite_measurements`, `measurement_domains`, forecast checks and quarantine events. Domain rules are source-specific; missing values are handled explicitly. |
| Consistency | **Controlled within documented semantics.** Fixed source units, calendar alignment, revision rules, independently calculated features and labels. | Feature/category/rolling checks, [BI contract](../../bi/looker_studio_report.json), [catalog units](../data-catalog.md). `brent_price_eu` is legacy naming for USD/barrel, not an EUR conversion. No universal cross-system semantic drift detector exists. |
| Uniqueness | **Controlled logically.** Source/revision conflicts, output key checks, release singleton/registry assertions, deterministic request identity. | `frozen_source_keys`, `source_manifest_keys`, duplicate/calendar/forecast key checks; active-marker snapshot. Physical redeliveries in append-only staging are expected; exactly-once transport is not claimed. |
| Freshness | **Controlled.** Receipt-bound current acquisition, 7/14/7/7-day measurement ages and independent weekday delivery deadline checks. | `source_age_*`, source-age fields, `product_delivery_status`, watchdog `release_missing`/`release_late`. Acquisition freshness and measurement freshness are different signals. |
| Integrity | **Controlled at application boundaries.** Active registry/model identity checks, source/release joins, historical origin/target alignment and serving fingerprints. | Registry assertions, `historical_origin_keys`, `historical_actual_alignment`, rollback guards; snapshot marker issues. SQL assertions and transactions provide the contract; enforced database foreign keys are not claimed. |
| Reconciliation | **Controlled.** Exact receipt-to-staging identities, source-to-curated comparison, features calculated independently and pre-publication serving fingerprints. | Named input/output checks, manifests, quality failure-injection probe and atomic-release evidence. These reconcile declared inputs and outputs, not unavailable external truth. |
| Anomaly detection | **Controlled advisory scope.** Stored scale warnings plus source-aware volume, missingness, median shifts and prolonged constant-value checks. | [Profiles, thresholds and per-check states](source-quality-monitoring.md), `source_quality_profiles`, watchdog `source_anomalies` and routed warnings. Sparse samples/history remain explicit. Seasonal learning and independent supplier completeness are outside this policy. |
| Lineage | **Declared core scope complete.** All 234 top-level columns across 26 core assets have dependencies, source/model/control roots and reviewed definition hashes; upstream/downstream tracing is executable. | [Catalog lineage](../data-catalog.md#declared-lineage), manifests and frozen inputs. This is declared lineage, with conservative shared-column dependencies and prior-release cycles; JSON internals, ancillary assets and model internals are excluded. Native automatic collection remains disabled. |
| Provenance | **Partial historically; strong for current acquisitions.** Publisher identity, hashes, held archives, source/consumer timestamps and receipt generations. | Historical manifest, daily archive evidence, `frozen_provenance`, release source receipts. Unknown original acquisition/publication times cannot be recovered by assigning upload or replay time. |
| Catalog and documentation | **Controlled core scope.** Versioned catalog, owner/grain/logical keys/refresh/units/definitions and native descriptions for all 26 assets and 234 columns. | [Public catalog and drift command](../data-catalog.md), native search and contract tests. Metadata writes reject schema drift and use etags; ancillary assets are not claimed curated. |
| Ownership | **Documented for every core asset.** Isaac is the accountable operator in the versioned catalog and native descriptions; operational/model review and recovery runbooks define actions. | Catalog owner fields, service contract, configured operator channel and model reviews. Earlier human notification receipt remains dated evidence; channel configuration alone cannot prove receipt of each new event. |
| Observability | **Controlled recorded scope.** Accepted/latest-candidate quality, pre-SQL failures, task states, due-day evidence, source profiles and per-check advisory states remain separate. | Snapshot below, expanded `operational_status`, watchdog completion/alert logs and existing dashboard/log policies. Probe/fixture evidence validates the read path and warning classification; actual new-code notification receipt is not inferred. |
| Versioning and reproducibility | **Controlled for retained modern releases.** Frozen inputs/model, code/routine/configuration hashes, versioned artifacts, immutable receipts and deterministic retry IDs. | Release registry, manifests, retained inputs and archive checksums. Historical unknown vintages remain explicit; full fresh-project reconstruction and prediction of publisher corrections are not established. |

## Inspect the evidence

Run the new operator diagnostic from the separate operations environment:

```bash
python scripts/diagnostics/data_quality_snapshot.py \
  --days 14 --output .build/quality-snapshot.json
```

Use Python 3.11 with `requirements-ops.txt` and an already-authorized Google CLI
session. The query reads the existing active marker, release registry and
partition-filtered manifests, with a **64 MiB billing ceiling** and at most 500
records. Larger windows fail rather than silently truncating. Output cannot
overwrite an earlier receipt. Berlin dates/deadlines are evaluated by BigQuery.

Read these fields together:

- `active_marker_issues`: missing/duplicate markers, missing registry references
  or a marker pointing at an unpublished release.
- `active_release.quality`: recorded, missing/partial/invalid evidence and named
  failed/warning checks. Compare the observed check names with the current SQL
  contract; zero violations in a subset is not proof all gates ran.
- `latest_attempt` and `recent_runs`: later candidates and failed runs stay
  visible even when the accepted product is healthy. A pre-SQL failure is shown
  with its task states and missing release-quality evidence.
- `scheduled_run_evidence`: due weekdays without a recorded non-engineering run.
  An engineering run or a missing manifest cannot manufacture a successful day.
  This does not calculate on-time SLO compliance or inspect a still-running DAG.
- `sources`: exact receipt/acquisition references, ages and counts for a release.
  This is evidence presence; the command does not download and rehash every raw
  object, validate every publisher observation or test email receipt.

For detailed history, inspect `analytics_delivery.release_runs.quality_results`
and `analytics_delivery.run_manifests` using their release/run/business-date IDs.
The [source quality view](../../sql/serving/imputation.sql) supplies value,
missingness, imputation and age rather than inventing measurements for gaps.

## Remediation and remaining boundaries

| Area | December 9 outcome | Remaining boundary |
| --- | --- | --- |
| SQL warning / newer failure visibility | Updated operational view and watchdog; stored warnings route through the existing warning policy. Fixtures distinguish accepted warnings, failed newer candidates and pre-SQL failure. | The probe suppresses alerts. Earlier notification receipt is documented in the alert runbook; no new warning email was deliberately sent. |
| Native catalog | Curated all 26 core assets and 234 columns; schema/description drift checker and definition-hash contract tests added. | Ancillary assets remain outside the curated core. Run native metadata drift checks after deployments; CI checks declared definitions without cloud credentials. |
| Broader anomaly coverage | Deployed source-aware acquired-window profiles and advisory volume, missingness, distribution-shift and flatline checks, with explicit skipped/unknown states. | Thresholds need operational review; these are neither seasonal models nor a supplier publication calendar. |
| Column lineage | Declared dependencies for every core top-level column, source/model/control roots, linked definitions and executable impact tracing. | Native automatic collection, nested JSON paths and every ancillary/model-internal object remain outside scope. Prior-release baseline cycles are intentional. |
| External accuracy / completeness | Exact accepted inventories and EIA corroboration retain their existing gates; supplier-response, raw archive and age evidence are observable. | A second independent authority and official trading/publication calendars have not been added. Publisher truth cannot be established from the same feed twice. |
| Historical provenance / sustained evidence | Unknown historical times and failed operating days remain visible. | Original vintages cannot be recreated from current data; 100 operating days and a normal month's bill must accumulate through real operation. |

## Validation and receipts

The snapshot was exercised against live read-only evidence. Three bounded queries
were run while validating date handling and expected-check coverage; each
processed 571,663 bytes and billed 30 MiB. The final snapshot recorded all 39
expected checks for the accepted release, with none missing or unrecognized.
Private receipts are in `.build/data-quality-audit-20261209/`
(`snapshot-final.json`, `control-plane.json`, `catalog-metadata.json`).
The serving watchdog's three archive members matched repository bytes; its
generation-pinned source receipt is `watchdog-source-verification.json`.
The initial credential-free suite passed **656 tests**. After remediation it
passed **681 tests** (25 existing dependency deprecation warnings), including
catalog drift/lineage and source-advisory regression cases. Six native assertions
passed using session-temporary tables only; the successful fixture job billed
130 MiB. Its first attempt hit the original 64 MiB script cap because of
per-statement billing minima; the validation-only cap is now 256 MiB.
Production watchdog SELECTs retain their 64 MiB cap.

Remediation receipts are under `.build/data-quality-improvements/`: native fixture
results, catalog application/readback, view definitions, restricted Terraform
plans, source archive identity and authenticated watchdog probe. Two existing
resources are updated: watchdog source and the operations dashboard. Notification
policies/channels, API enablement, source acquisition, model policy, atomic
publication procedure and VM power state are unchanged.

Final native catalog readback found **154 indexed entries**, including all
**26 core assets**, with **26 matching asset descriptions and 234/234 described
columns**. The authenticated probe ran revision
`check-analytics-delivery-00003-der`; its three archive members matched tested
repository bytes (archive SHA-256
`52c1cdd6bddb0a23416ce58d8bea98b1f80321575e43eb559411e72413636119`).
Anonymous access returned HTTP 403. Accepted/candidate quality each contained
39 checks, with no warning violations. Four source profiles were evaluated:
cocoa and precipitation were within advisory limits; oil and wetness retained
partial states because flatline samples were insufficient. The probe emitted no
alerts and restored the Scheduler target exactly. The VM remained `TERMINATED`.
The final targeted Terraform plan found no changes for either deployed resource.

Relevant executable evidence includes [quality failure fixtures](../../scripts/diagnostics/validate_quality.py),
[snapshot regression tests](../../tests/unit/test_data_quality_snapshot.py),
[quality contract tests](../../tests/unit/test_quality_contract.py),
[catalog contracts](../../tests/unit/test_catalog_contract.py),
[source advisories](../../tests/unit/test_source_quality_monitoring.py) and
[required-feed tests](../../tests/unit/test_required_feed_completion.py).
