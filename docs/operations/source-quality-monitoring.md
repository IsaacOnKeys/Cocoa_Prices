# Source quality advisories

The independent watchdog reads accepted and latest-candidate SQL quality
separately. A failed candidate never makes the retained accepted release appear
failed, and an accepted release never certifies a newer candidate. Failure before
SQL leaves candidate quality unknown and remains visible through the manifest.

`cocoa_related_studio.source_quality_profiles` profiles **frozen stage inputs**,
not baseline facts, forward-filled values or transport redeliveries. Its rows
contain counts, missingness, first/last dates, finite-value quartiles and recent
distinct values for each release/measurement in the last 28 calendar days.
Only manifested, non-engineering runs participate. Weather `-999` is missing;
precipitation and wetness have independent profiles.

## Policy: acquired_window_advisory_v1

Compare the latest manifested candidate, or the accepted release when no registry
candidate exists, with at most ten prior published business dates. Use the latest
created published candidate per date. At least five eligible dates are required;
each needs 15 observations for prices or 20 for weather. Dates with no eligible
history remain `insufficient_history`. These overlapping acquisition windows are
comparisons of delivered snapshots, not independent statistical samples.

| Check | Advisory threshold | Sample qualification |
| --- | --- | --- |
| Volume | Observation count below half or above twice the historical median count | Five prior eligible dates |
| Missingness | Missing fraction more than 20 percentage points above its historical median | Current count at least 15 for prices / 20 for weather |
| Distribution shift | Current median differs from historical median-of-medians by more than the largest of 6 median absolute deviations, 20% of the historical level, or the source floor | Five finite baseline medians and 15 current non-null prices / 20 weather measurements |
| Flatline | One distinct non-null recent value across at least ten price dates or fourteen wetness dates | Look back fourteen calendar days, including the endpoint; precipitation is excluded because prolonged dry weather is legitimate |

Distribution floors are EUR 100/tonne cocoa, USD 5/barrel oil, 5 mm/day
precipitation and 0.15 dimensionless wetness. These are conservative starting
thresholds, not fitted seasonal models or asserted economic limits. Significant
market/weather changes can legitimately trigger a review. Boundaries are strict:
exactly half/twice volume, +20 percentage points and exactly the shift threshold
do not warn. A skipped check is `insufficient_samples`; it is never reported as
passing. Missing/duplicate target profiles are `unknown`.

## Observe and respond

The existing operations dashboard includes run and watchdog completion/alert
logs. Completion records contain `quality_evidence` and `source_anomalies` with
policy, sample sizes, per-check states and comparison thresholds. The existing
operational warning policy routes `quality_warning`, `source_anomaly` and
`source_profile_unknown`; the critical policy retains `publication_blocked`.
Normal operating-window and notification rate limits remain in force.

1. Use release/run/manifest IDs to distinguish accepted data from the new attempt.
2. Inspect named SQL violations and `source_quality_profiles`; compare immutable
   receipt inventories and the source publisher's actual response.
3. Decide whether this is supplier timing, a genuine market/weather event, a
   parser/contract defect or inadequate evidence. Record the decision before
   changing thresholds or repairing data.

These advisories do not block publication, train models, manufacture missing
observations or replay data automatically. Existing hard quality gates remain
authoritative for publication. Independent publisher truth, official holiday/
publication calendars, historical vintage recovery and sustained operating
reliability retain the limits in the [quality audit](data-quality-audit.md).

## Verification

The [native fixture probe](../../scripts/diagnostics/validate_source_quality.py)
uses only session-temporary BigQuery tables. Its six assertions cover accepted
warnings versus failed newer candidates, pre-SQL failure, engineering exclusions,
baseline exclusions and independent weather missingness. The script's one-off
cap is 256 MiB because every statement incurs query billing minima. Production
watchdog queries remain capped at 64 MiB with a 10-second query wait.

```powershell
.build/python311-ops/Scripts/python.exe scripts/diagnostics/validate_source_quality.py --output .build/quality-fixtures.json
```

The regression tests also exercise alert classification, conservative boundaries,
sparse/duplicate history, constant dry weather and missing profiles. A live
authenticated `{"probe":true}` watchdog request exercises the deployed read path
under its runtime identity and suppresses operational alert emission; it cannot
establish receipt of a new warning email.
