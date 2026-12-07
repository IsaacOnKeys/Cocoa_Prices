# Terraform infrastructure

Terraform defines the Google Cloud infrastructure for project
`cocoa-prices-430315`, primarily in `europe-west3`.

## Historical verification, October 29, 2026

Verified on 2026-10-29: both roots returned no-change plans after deployment of
[atomic publication](../operations/atomic-analytics-release.md). The earlier EIA migration's prior credential remains
outside active state for rollback. Backends,
workspace, provider versions and lockfiles are unchanged. Authentication used
the existing gcloud session token only in the process environment. See the
[dated GCP ownership snapshot](gcp-inventory.md) for the 122 resources tracked then
and the [completion receipt](../operations/ingestion-completion.md).

Later infrastructure and source-selector changes are defined in the
[current Terraform roots](../../infra/terraform/README.md); this snapshot is
not a current live resource count or a new drift check.

The acquisition component passed its managed and full-cycle checks. Its source
inventory exposed an eight-day NASA age, above the accepted seven-day limit;
the October 29 candidate was withheld, October 28 serving outputs/model restored,
and the DAG was held pending enforcement. The required-feed gate now rejects that
breach before SQL; all three gates directly precede SQL. The DAG is unpaused and
the maintenance VM restored to stopped outside its scheduled window. Serving
outputs remain October 28.

The raw bucket now has versioning and lifecycle rules limited to
`daily-inputs/v1/` and `quarantine/v1/`: live inputs become eligible after 400 days, and noncurrent
versions also require 30 days since becoming noncurrent. Historical and operation
prefixes keep their prior lifecycle behavior. The temporary bucket is unchanged.
The consumer has create/read grants conditional on the quarantine prefix; no
overwrite/delete, bucket-list, project query-job or secret-access grant is added.

The `cocoa-prices-430315-terraform-state` bucket provides the GCS backend. It
uses uniform bucket-level access, public-access prevention, versioning, 30-day
soft delete, and `prevent_destroy`. Main and bootstrap state use separate
prefixes.

## Managed inventory

| Resource group | Count | Terraform ownership |
| --- | ---: | --- |
| Remote-state bucket | 1 | Separate bootstrap root |
| Custom service accounts | 5 | API fetcher, Airflow, VM scheduler, analytics runtime and push identities |
| Service-account IAM members | 1 | Pub/Sub token minting scoped to the push identity |
| Compute Engine instances | 1 | `airflow-vm` in `europe-west3-c` |
| Custom firewall rules | 8 | Airflow UI, SSH, and IAP rules |
| Application Cloud Storage buckets | 3 | `cocoa-prices-temp-for-bq`, `raw-historic-data`, `cocoa-prices-430315-dead-letters` |
| Bucket IAM members | 8 | Additive application grants, including native dead-letter export roles |
| BigQuery datasets | 5 | `cocoa_related`, `cocoa_related_studio`, `models`, `stream_staging`, `analytics_delivery` |
| BigQuery dataset IAM members | 5 | Additive Airflow and staging-consumer writer grants |
| Pub/Sub schemas | 3 | Cocoa, oil, and weather Avro schemas |
| Pub/Sub topics | 11 | Data, dead-letter, trigger and isolated validation topics |
| Pub/Sub subscriptions | 11 | Three daily authenticated push, two imported source transports, five native Avro dead-letter exports and one retained validation subscription |
| Pub/Sub topic IAM members | 5 | Resource-scoped service-agent dead-letter publisher grants |
| Pub/Sub subscription IAM members | 5 | Resource-scoped service-agent forwarding subscriber grants |
| Gen2 Cloud Functions | 4 | Three publishers and the bounded staging consumer |
| Cloud Run IAM members | 5 | Airflow, EIA Eventarc and Pub/Sub push invoker grants |
| Cloud Scheduler jobs | 2 | Daily Airflow VM start and stop jobs |
| Secret Manager containers | 2 | Secret metadata only; no versions or payloads |
| Secret-level IAM members | 2 | Additive Airflow Fernet and EIA producer accessor grants |
| Project-level IAM members | 32 | Application service accounts only |
| Monitoring alert policies | 2 | Dead-letter forwarding and stalled recovery export; console incidents |
| Monitoring dashboards | 1 | Forwarding and regional recovery backlog/age |

## Ownership boundaries

| Resource or configuration | Ownership decision |
| --- | --- |
| Default VPC, auto-mode subnets, and default firewall rules | Referenced through data sources rather than managed directly |
| Human Owner, OS Login, Compute Viewer, and IAP IAM | Operator access is separate from application IAM |
| Google service agents and service-agent IAM | Maintained by Google services |
| Enabled Google APIs | Kept outside the current module to prevent accidental service disablement |
| Container Analysis Pub/Sub topics | Maintained by the Google service |
| Eventarc triggers and transport subscriptions | Gen2 owns triggers and authenticated push routing/labels. Terraform imports the two existing subscriptions for retry/dead-letter policies; reconcile names after trigger replacement. |
| Underlying Cloud Run services | Owned by Gen2 Cloud Functions; only explicit IAM is managed |
| `gcf-artifacts` repository and GCF source/upload buckets | Owned by Cloud Functions |
| Dataflow staging buckets | Service runtime and staging infrastructure |
| Dataflow jobs, Cloud Build jobs, images, and bucket objects | Transient application/runtime artifacts |
| BigQuery tables, views, procedures, models, and their data | Owned by Beam and SQL application workflows |
| Secret versions and values | Sensitive runtime data must not enter Terraform state |
| Function source archive generations | All four active functions explicitly pin verified source artifacts. Source changes require deliberate promotion and serving-byte checks; ignoring source cannot prevent stale artifacts during build changes. See [bounded source requests](../operations/bounded-source-requests.md) and [the 3.11 migration](../operations/python311-runtime.md). |
| VM metadata and filesystem contents | Externally managed SSH, bootstrap, and runtime configuration |
| Default project groups and human BigQuery access | Separate from additive application IAM |

The batch scripts reference an Artifact Registry repository named
`cocoa-code-project`. It is not currently deployed, so it is not part of the
Terraform resource graph.

## Safety controls

- Remote state is private, versioned, and protected with soft delete.
- Application IAM uses additive member resources instead of authoritative
  project policies.
- High-value resources use `prevent_destroy`.
- Cloud Function source changes remain in the application deployment workflow.
- Secret payloads are never represented in Terraform.
- Pub/Sub schema text normalizes Windows CRLF endings to the LF representation
  used by the service.
- Provider-generated attribution labels are disabled so labels stay explicit.

## Verification

Verified on 2026-10-29 with:

- Terraform 1.15.8
- Google provider 7.44.0, recorded in both dependency lock files
- `terraform fmt -check`
- `terraform validate`
- Main and bootstrap `terraform plan`

Both plans returned zero changes.

## Operational notes

- Authenticate a workstation with
  `gcloud auth application-default login` before running Terraform.
- The eight Airflow firewall rules can be consolidated in a separate reviewed
  infrastructure change if the access model is simplified.
- API ownership can be added later if the project establishes a deliberate
  allowlist and destruction safeguards.
- If `cocoa-code-project` is created for Dataflow images, define its repository
  in Terraform before publishing images to it.

## Infrastructure workflow

From `infra/terraform/`:

```bash
terraform fmt
terraform validate
terraform plan
terraform apply
```

Commit configuration and `.terraform.lock.hcl`; never commit state, plan files,
private `.tfvars`, credentials, or secret values.
