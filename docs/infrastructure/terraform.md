# Terraform infrastructure

Verified **December 9, 2026** against the deployed project
`cocoa-prices-430315`. Terraform manages **135 main-root resources plus one
bootstrap state bucket**. Full live plans checked the entire managed graph;
resource changes were zero. The [current machine-readable inventory](terraform-inventory.json)
lists addresses and type counts without state values, credentials or notification
recipients. The [Terraform entry point](../../infra/terraform/README.md) contains
commands and source-promotion instructions.

## Current managed inventory

| Resource group | Main-root instances | Scope |
| --- | ---: | --- |
| Compute instance / firewall rules | 1 / 9 | Bounded Airflow VM, IAP/operator access and public-admin deny guard |
| Gen2 functions / Cloud Run invocation grants | 5 / 6 | Three producers, staging consumer and independent watchdog |
| Scheduler jobs | 3 | Weekday VM start, daily hard stop and authenticated watchdog |
| BigQuery datasets / dataset IAM grants | 5 / 7 | Curated, BI, models, staging and retained delivery datasets |
| Application storage buckets / bucket IAM grants | 4 / 14 | Raw inputs, temporary files, dead-letter exports and runtime backups |
| Pub/Sub schemas / topics / subscriptions | 3 / 11 / 11 | Source/trigger routes, dead letters, exports and retained validation route |
| Pub/Sub topic / subscription IAM grants | 10 / 5 | Source publishing and scoped forwarding |
| Service accounts / service-account IAM grants | 7 / 1 | Application identities and scoped token minting |
| Project IAM grants / custom role / audit configuration | 15 / 1 / 1 | Additive application permissions, read-only watchdog role and secret-read audit policy |
| Secret containers / secret IAM grants | 2 / 2 | Fernet and EIA API key references/access; payloads are external |
| Alert policies / dashboard / notification channel | 4 / 1 / 1 | Critical/warning events, dead-letter alerts and operations visibility |
| Budget / query quota preferences / managed APIs | 1 / 2 / 3 | EUR 10 budget, project/user query limits, billing/budget/quota APIs |
| **Main total** | **135** | Existing project resources managed through the main state |
| State bucket, separate bootstrap root | **1** | Private versioned GCS backend with 30-day soft delete |

The state bucket uses separate `terraform/main` and `terraform/bootstrap`
prefixes. Application resources use additive IAM and applicable
`prevent_destroy` guards. Function source promotion is owned by Terraform's
checksum/generation selectors; a separate upload step supplies the immutable ZIPs.
All five native serving archives matched repository members during this review.

## Current runtime and policy

- Airflow 3.4/PostgreSQL 16 runs on the e2-medium VM. Installed Compose images,
  DAGs, systemd helpers and encrypted metadata are application/runtime artifacts.
- Start is weekdays at 18:30 Berlin; DAG at 19:00, publication deadline at 20:00,
  encrypted backup at 20:10 and VM hard stop daily at 20:30. Terraform owns VM
  start/stop and watchdog schedules; Airflow and installed units own the others.
- The watchdog operates independently with zero minimum instances and bounded
  resources. Its latest deployed source and the dashboard expose SQL warnings,
  latest-candidate failures and source-profile advisory/partial/unknown states.
- BigQuery query preferences are 64 GiB/project/day and 5 GiB/user/day. Budget
  notifications do not enforce a monetary ceiling.
- The service-managed `gcf-artifacts` repository was verified
  `SCANNING_DISABLED`. This exclusion is a separate build preflight, not a
  Terraform-owned setting. See [FinOps](../operations/finops.md).

## Ownership and reconstruction

| Component | Owner / reconstruction input |
| --- | --- |
| VM, function configuration, routes, IAM, dataset shells, retention and monitoring | Terraform main root and reviewed source selectors |
| Private state bucket | Terraform bootstrap root; initial backend setup is a separate prerequisite |
| Function ZIPs, container images and held source objects | Application artifact upload/retention; Terraform references existing source generations |
| Airflow installation, VM services, filesystem and metadata database | Application deployment and encrypted runtime backup/restore |
| Warehouse tables, SQL routines/views, data and reviewed models | Versioned application SQL and retained warehouse/raw/model artifacts |
| Catalog descriptions and declared column lineage | `data/catalog.json`, reviewed definitions and metadata curation tool |
| Secret values/versions, human IAM and operator/billing values | Secure external configuration; not committed source or public inventory |
| Default VPC, core APIs, service agents and Google-managed build resources | Existing-project/service prerequisites; selected billing/quota APIs alone are managed here |
| Generated Eventarc routing | Gen2 service ownership; imported subscription names must be reconciled after replacement |
| Looker Studio report | Separate report configuration and access |

Ignored fields are dataset `access`, VM `metadata`, and imported Eventarc
subscription `push_config`/`labels`. A plan checks the managed graph, not those
external settings or application contents. The VM's creation-time SSH/OS Config
seed only configures SSH/OS Config. Complete fresh-project reconstruction remains
unverified.

See [application deployment](../operations/application-deployment.md),
[runtime restore](../operations/runtime-backup-restore.md),
[current ownership map](gcp-inventory.md) and
[quality/catalog coverage](../operations/data-quality-audit.md).

## Verification

Terraform 1.15.8 / Google provider 7.44.0; both roots validated and full plans
checked current resources. The function inventory output was corrected from
three to all five functions through a state-output-only update; no cloud-resource
replacement, application redeploy, pipeline invocation or reconstruction was
needed. The legacy VM metadata seed's Windows-style interpreter path was
corrected for future creation; live metadata remains ignored and unchanged.

Private plan and serving-byte receipts are under
`.build/terraform-alignment-20261209/`. Only the sanitized inventory is public.
The [older inventory export](gcp-resource-inventory.json) is retained as dated
October 30 evidence; its 122 resources and older runtime statements are not the
current inventory.
