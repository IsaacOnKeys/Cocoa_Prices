# Maintenance and possible extensions

Reviewed December 9, 2026. The deployed portfolio implementation is complete;
these items describe maintenance, evidence to accumulate and optional extensions.
They are not prerequisites for presenting the project, or claims of scheduled work.

The former structural-migration backlog was removed because it listed features
that are now implemented: required-feed gates, durable quarantine, dead-letter
recovery, isolated backfills, chronological evaluation and operational telemetry.
Current capabilities and validation are summarized in the [README](../../README.md).

## Maintenance and evidence

| Item | Next outcome | Existing foundation |
| --- | --- | --- |
| Optional Beam dependency refresh | Resolve compatible SDK/dependency upgrades, pass native backfill checks and promote a retained image with rollback available. | [Security review](security-governance.md), [component checks](integration-testing.md) |
| Quality policy tuning | Review advisory warnings against actual supplier behaviour; retain partial/unknown evidence and avoid automatic corrective writes. | [Deployed source-quality policy](source-quality-monitoring.md) |
| Catalog maintenance | Review definition/dependency changes and run the native description/schema drift check after deployments. | [Curated catalog and declared column lineage](../data-catalog.md) |
| Sustained reliability | Report scheduled delivery against the 100-operating-weekday target, with failed, missed and unverified days visible. | [Service contract](service-contract.md), [handoff evidence](operational-handoff.md) |
| Normal-month cost evidence | Publish an ordinary operating month's bill, separating development work and reporting against the EUR 5 target / EUR 10 acceptable level. | [FinOps](finops.md) |
| Matured forecast evaluation | Compare original issued forecasts with actual outcomes and simple benchmarks, showing sample counts and source-vintage limits. | [Issued evaluation](issued-forecast-history.md), [chronological methods](chronological-evaluation.md) |

## Optional engineering extensions

| Extension | Acceptance evidence |
| --- | --- |
| Fresh-environment reconstruction | Rebuild infrastructure, deploy identified artifacts and restore retained runtime/data dependencies in isolation; verify the result and clean up owned resources. Existing isolated runtime restore is already tested. |
| Approval-gated deployment automation | Automate identified artifact promotion, compatibility checks and rollback verification while retaining deliberate production approval. Build on the [release procedure](application-deployment.md). |
| Dashboard regression checks | Automate date-filter, unit, release-context and displayed-value checks against accepted warehouse results. Build on the [existing browser/warehouse verification](bi-report.md). |
| Advanced anomaly models and native lineage | Extend the existing acquired-window advisories with seasonal baselines if justified; assess native automatic lineage costs and scope before enabling it. Core declared column lineage and impact tracing already exist. See the [quality audit](data-quality-audit.md). |
| Challenger models and feature sets | Compare candidates using the existing chronological evaluation and reviewed promotion gates; preserve the accepted model unless a candidate passes. See [model policy](manual-model-policy.md). |
| Broader weather coverage | Compare regional aggregation with the existing point, documenting coverage, source provenance and evaluation impact before changing features. |
| Analytical API or export interface | Expose accepted releases with documented units, freshness, release identity, access controls and usage limits. |

Past deployment and failure-injection records remain dated evidence. New work
should update its own runbook and validation receipt rather than rewriting the
historical results or treating an optional extension as an unresolved defect.
