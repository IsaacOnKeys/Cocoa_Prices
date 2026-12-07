# GCP ownership and Terraform adoption

Historical inventory snapshot, October 29, 2026. Resource counts, ownership
descriptions and the JSON export below describe that revision. Later changes
include [telemetry](../operations/operational-telemetry.md),
[alerts](../operations/actionable-alerts.md), [backup infrastructure](../operations/runtime-backup-restore.md)
and [security/source ownership](../operations/security-governance.md). Use
[current Terraform definitions](../../infra/terraform/README.md) and the
[runtime layout](../operations/runtime-layout.md) when planning a deployment.

Verified 2026-10-29 after atomic release deployment. Main tracks 121
application resource instances; bootstrap tracks one state bucket. Both roots
returned exit 0 with live no-change plans. Three existing subscriptions use
authenticated push; the new bounded consumer has dedicated runtime/delivery
identities, scoped token minting and staging-dataset writer access. Old Beam
startup units are disabled. Five delivery routes have verified dead-letter policies,
durable destinations and scoped forwarding grants. See the [delivery receipt](../operations/retry-delivery.md).
The earlier [EIA cutover](../operations/eia-cutover.md) retained the previous oil
credential/source outside active provider configuration for rollback.

The latest [coverage receipt](../operations/acquisition-coverage.md) distinguishes
successful collection from a NASA freshness breach: the October 29 candidate was
withheld and verified October 28 outputs/model restored. The
[required-feed gate](../operations/required-feed-completion.md) now rejects the
eight-day NASA breach before SQL, preserving those outputs. The DAG is unpaused
and the maintenance VM restored to stopped outside its scheduled window. The
[nine-task DAG](../operations/ingestion-completion.md) directly requires all three
completion gates before SQL; the obsolete interval-based sleep is removed.

All three producers now archive full Avro inputs before publication. Raw-bucket
versioning and 400-day lifecycle rules are limited to daily-input and quarantine prefixes;
noncurrent deletion also requires 30 days. The [archive receipt](../operations/daily-raw-inputs.md)
records isolated replay and production reconciliation. The
[quarantine receipt](../operations/invalid-record-quarantine.md) adds two scoped
storage IAM members for the existing consumer. No new service or delivery route
was needed. The [dead-letter recovery receipt](../operations/dead-letter-recovery.md)
adds a separate export bucket, two bucket IAM members, two console alert policies
and one dashboard; the five existing DLQ subscriptions now export native Avro.
Replay ledgers remain in the raw bucket, outside the export agent's grants and
automatic lifecycle. Atomic publication adds the analytics_delivery dataset and
one scoped Airflow writer grant. Its application-owned registry, frozen inputs,
artifacts and rollback routines preserve the six serving interfaces. The
[atomic release receipt](../operations/atomic-analytics-release.md) records native
failure injection, model-preserving retries and controlled source withholding.
The current inventory contains 122 managed resources.

This evidence is stronger than a prototype configuration, but does not prove
that the original infrastructure was created through Terraform or that routine
deployments historically used it.

## What is tracked

| Root | Terraform resource type | Instances |
| --- | --- | ---: |
| main | `google_bigquery_dataset` | 5 |
| main | `google_bigquery_dataset_iam_member` | 5 |
| main | `google_cloud_run_v2_service_iam_member` | 5 |
| main | `google_cloud_scheduler_job` | 2 |
| main | `google_cloudfunctions2_function` | 4 |
| main | `google_compute_firewall` | 8 |
| main | `google_compute_instance` | 1 |
| main | `google_monitoring_alert_policy` | 2 |
| main | `google_monitoring_dashboard` | 1 |
| main | `google_project_iam_member` | 32 |
| main | `google_pubsub_schema` | 3 |
| main | `google_pubsub_subscription` | 11 |
| main | `google_pubsub_subscription_iam_member` | 5 |
| main | `google_pubsub_topic` | 11 |
| main | `google_pubsub_topic_iam_member` | 5 |
| main | `google_secret_manager_secret` | 2 |
| main | `google_secret_manager_secret_iam_member` | 2 |
| main | `google_service_account` | 5 |
| main | `google_service_account_iam_member` | 1 |
| main | `google_storage_bucket` | 3 |
| main | `google_storage_bucket_iam_member` | 8 |
| bootstrap | `google_storage_bucket` | 1 |


The [refreshed inventory](gcp-resource-inventory.json) lists 122 managed addresses
and external IDs, including bootstrap, plus its exact historical baseline link.
It is not a Terraform state file. Credentials/private state remain outside Git.

## Service and ownership boundaries

| GCP service / component | Current ownership |
| --- | --- |
| Compute Engine | VM, eight application firewall rules and selected IAM in Terraform; default network/subnet referenced. Installed files, metadata bootstrap and runtime environments remain operator-owned. |
| Pub/Sub | Three Avro schemas, eleven topics and eleven subscriptions in Terraform: three daily push, two source transports, five native Avro dead-letter exports and one retained validation subscription. Five delivery policies and ten resource-scoped forwarding grants were verified. Temporary test routes were removed. |
| Cloud Functions Gen2 | Three producer functions and one bounded staging consumer with runtime/trigger/resource settings in Terraform. Application deployments own source archive generations. |
| Cloud Run / Eventarc | Function-created services and event triggers stay Gen2-owned. Terraform imports source transport subscriptions for retry/dead-letter policies, preserving Eventarc push routing/labels, and owns explicit invoker grants. Reconcile transport names after any trigger replacement. |
| BigQuery | Five datasets and additive dataset IAM in Terraform, including analytics_delivery and its scoped writer. Application consumers/backfills/release SQL own tables, views, procedures, models, snapshots and data. |
| Cloud Storage | Three application buckets and bucket IAM in main state, including dedicated dead-letter export storage; backend bucket in bootstrap. Historical snapshot objects, recovery ledgers and holds are application data artifacts, not Terraform-managed objects. |
| Secret Manager | Two active secret containers and accessor IAM in Terraform; prior oil credential container retained externally for rollback. Secret payloads/versions remain outside source and state ownership. |
| Cloud Scheduler | Two jobs in Terraform: VM start at 18:30 and stop at 20:30, Europe/Berlin, daily. Airflow schedules the DAG at 19:00 Monday-Friday. |
| IAM / service accounts | Five custom service accounts and additive application grants tracked, including a token-minting grant scoped to the push identity. Human access and Google service agents remain external. |
| Artifact Registry / Cloud Build | Current gcf-artifacts repository and function builds are Gen2-managed. No cocoa-code-project repository is currently deployed. Backfill Docker builds are a separate supported local workflow. |
| Dataflow | Historical runner support remains in the backfill sources. No new Dataflow job or infrastructure was deployed during review. |
| Logging / Monitoring | Terraform manages two dead-letter console alert policies and one recovery dashboard. Central delivery telemetry and tested notification routing remain checklist items 25-26. |
| Looker Studio | Downstream visualization; report configuration is outside Terraform and this repository. |
| API enablement | Enabled-service inventory was inspected. Terraform deliberately does not manage project API enable/disable lifecycle. Enabled APIs alone do not prove application usage. |

## Adopting existing infrastructure after the fact

Terraform supports [importing existing infrastructure](https://developer.hashicorp.com/terraform/cli/import).
For this project, the state mappings already exist and refreshed plans match
them. Re-importing or recreating those resources would be unnecessary.

For a future ownership expansion: inventory an unmanaged object, establish its
owner, add compatible configuration/import blocks, review the proposed plan,
and approve the state/adoption change separately. Avoid taking duplicate
ownership of function-generated services or resources recreated by daily SQL.

The same backend bucket and prefixes are preserved:

~~~text
bucket: cocoa-prices-430315-terraform-state
main: terraform/main
bootstrap: terraform/bootstrap
workspace: default (both roots)
~~~

Terraform 1.15.8 and Google provider 7.44.0 were used; both existing lockfiles
are unchanged. Saved ADC failed refresh initially. Verification used the existing
gcloud session token in a process-only environment variable, supported by the
[provider](https://github.com/hashicorp/terraform-provider-google/blob/main/website/docs/guides/provider_reference.html.markdown)
and [GCS backend](https://developer.hashicorp.com/terraform/language/backend/gcs).
No token was printed or persisted; saved login configuration was not changed.

See [Terraform workflow](../../infra/terraform/README.md) and the
[infrastructure reference](terraform.md).
