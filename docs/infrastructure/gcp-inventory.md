# GCP ownership map

Current review: **December 9, 2026**. Terraform manages **135 resources in the
main root and one state bucket in bootstrap**. The live managed graph matched
configuration. The [current inventory](terraform-inventory.json) contains all
136 addresses and resource-type counts; the [technical reference](terraform.md)
explains the verification and ownership limits.

## Ownership by service

| Service / component | Terraform-owned | Separate owner or prerequisite |
| --- | --- | --- |
| Compute Engine | VM configuration, nine firewall rules and application IAM | Default network/subnet, human access, live metadata and installed Airflow runtime |
| Gen2 functions | Three producers, staging consumer, watchdog, configuration and exact source selectors | Immutable source uploads; generated Cloud Run/Eventarc/build/storage resources |
| Pub/Sub | Three schemas, eleven topics, eleven subscriptions and resource-scoped grants | Gen2 owns imported Eventarc push endpoints/labels; reconcile generated names after trigger replacement |
| BigQuery | Five dataset shells, seven additive dataset grants and two query quota preferences | SQL tables/views/procedures, measurements, reviewed models and catalog descriptions |
| Cloud Storage | Four application buckets, retention/access and a separate backend bucket | Objects, holds, quarantine, source archives, backup payloads and Google-managed function buckets |
| Secret Manager | Two active containers, accessor grants and scoped read-audit configuration | Secret versions/payloads; retained legacy oil credential outside active configuration |
| Cloud Scheduler | Weekday 18:30 VM start, daily 20:30 stop and authenticated watchdog ticks | Airflow 19:00 DAG and installed 20:10 backup timer, Europe/Berlin |
| Logging / Monitoring | Four alert policies, one operations dashboard, one operator channel | Runtime logs/metrics, Ops Agent installation and human acknowledgement |
| IAM | Seven application service accounts, additive grants and watchdog custom role | Human IAM, Google service agents and secure operator configuration |
| Billing / quotas / APIs | EUR 10 project budget, BigQuery query preferences and three selected API services | Billing-account access, other core APIs and service-agent prerequisites |
| Artifact Registry / Cloud Build | Function build references and build identities | Google-managed repository/builds; scanning exclusion verified separately before builds |
| Historical backfills | Access/storage foundations | Manual Beam jobs and reviewed repair workflow; no continuous Dataflow service |
| Looker Studio | Dataset access foundations | Separate report configuration and sharing |

## Latest application changes

The December 9 watchdog source pin and operations dashboard are included in
Terraform. New source-quality views and 26-asset/234-column catalog curation are
application-owned and documented in the [quality audit](../operations/data-quality-audit.md).
The [application deployment procedure](../operations/application-deployment.md)
separates immutable artifact uploads, Terraform source promotion, SQL deployment
and installed runtime changes. All five serving function archives matched
repository source during this review.

## Scope of the evidence

A no-change plan establishes conformity of the managed graph in this existing
project. It does not validate ignored VM metadata, human dataset access or
Eventarc routing, and does not recreate application data or secrets. Full
fresh-environment reconstruction remains unverified.

The [October 30 export](gcp-resource-inventory.json) remains historical evidence
for its 122 resources. Its earlier Airflow/runtime, schedule, source ownership
and alert counts are superseded by this map. Dated component acceptance remains
in the linked operations runbooks.
