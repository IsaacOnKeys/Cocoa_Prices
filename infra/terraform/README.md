# Terraform

Infrastructure for `cocoa-prices-430315`, primarily in `europe-west3`, is defined
and managed here. Verified December 9, 2026: **135 managed resources in the main
root and one state bucket in bootstrap**. Both full live plans matched deployed
managed infrastructure. All five serving function archives matched the current
repository source bytes.

## Roots and prerequisites

- This directory uses the private GCS backend prefix `terraform/main`.
- [`bootstrap/`](bootstrap/) manages the versioned state bucket and uses prefix
  `terraform/bootstrap` in that bucket.
- Terraform `>= 1.10, < 2.0`; verification used 1.15.8 with Google provider 7.44.0.
- Authenticate the Google CLI and Application Default Credentials to the intended
  project. Retain the existing private `terraform.tfvars`: it holds the operator
  firewall CIDR, notification recipient and billing configuration. The
  [example](terraform.tfvars.example) contains no live private values.

From Git Bash, with Terraform installed:

```bash
gcloud auth application-default login
gcloud config set project cocoa-prices-430315
cd infra/terraform
terraform init
terraform validate
terraform plan -out=reviewed.tfplan
terraform apply reviewed.tfplan
```

Review the saved plan before applying it. Keep plans private; they can contain
sensitive values. Do not overwrite an existing operator's tfvars with the example.
On a fresh workstation, supply the operator/billing values before planning against
existing state. The local ignored `.tools/terraform/` binary is optional, not a
repository dependency.

Check the backend root separately:

```bash
cd bootstrap
terraform init
terraform validate
terraform plan
```

## Managed scope

Terraform owns datasets and application IAM, VM/firewall infrastructure, five
Gen2 functions and their exact source selectors, Pub/Sub routes and delivery
policies, three Scheduler jobs, storage/retention, secret containers/access,
monitoring/notifications, the project budget and BigQuery query quotas.
The [current inventory](../../docs/infrastructure/terraform-inventory.json)
lists all 136 managed addresses and counts by resource type.

| Area | Definition |
| --- | --- |
| Three source producers and verified ZIP generations | [functions.tf](functions.tf) |
| Bounded authenticated staging consumer | [ingestion.tf](ingestion.tf) |
| Independent watchdog, warning/error policies, operator channel and budget | [operational_alerts.tf](operational_alerts.tf) |
| Operations dashboard and source-quality log visibility | [delivery_monitoring.tf](delivery_monitoring.tf) |
| Pub/Sub dead letters, recovery export and transport policy | [delivery.tf](delivery.tf), [pubsub.tf](pubsub.tf) |
| VM, access controls and start/stop schedules | [compute.tf](compute.tf), [scheduler.tf](scheduler.tf), [security.tf](security.tf) |
| Encrypted-runtime-backup storage and retention | [runtime_backups.tf](runtime_backups.tf) |
| BigQuery dataset shells/access and query quotas | [bigquery.tf](bigquery.tf), [finops.tf](finops.tf) |

The `cloud_functions` output includes all five functions: three producers,
`stage_analytics_data` and `check_analytics_delivery`.

## Application and service ownership

Terraform selects immutable, checksum-named source ZIPs and exact GCS generations
for **all five functions**. The deployment workflow uploads those archives,
updates the matching selector, reviews/applies the plan and verifies the serving
archive members. No function-source ignore remains. The files are application
artifacts, not Terraform-managed bucket objects. Keep the prior generations for
rollback. Google may refresh managed source-copy generations; verify member bytes
against the reviewed artifact rather than assuming a clean plan proves source
identity. See [application deployment](../../docs/operations/application-deployment.md).

SQL migrations/routines/views, warehouse data and models, catalog descriptions,
Airflow DAGs/images/systemd configuration and VM filesystem contents are deployed
or restored separately. Secret values, backup contents, source archives and
Looker Studio configuration also remain outside Terraform. Gen2 owns generated
Cloud Run services, Eventarc triggers and service-managed build/storage resources;
Terraform owns explicit invocation grants and imported transport policies.

Three intentional ignore boundaries preserve external ownership:

- Dataset `access`: default/human access; application grants are additive.
- VM `metadata`: live SSH/bootstrap settings. The creation-time seed only enables
  OS Config/SSH; it does not install Airflow. Installed runtime setup is separate.
- Imported Eventarc subscription `push_config` and `labels`: generated routing.

A no-change plan does not validate these ignored settings or the separately
installed application. See the [ownership map](../../docs/infrastructure/gcp-inventory.md)
and [technical reference](../../docs/infrastructure/terraform.md).

## Reconstruction boundary

This configuration manages the existing deployment; it is not a one-command
fresh-project bootstrap. Backend storage, default network, core APIs/service
agents, retained function sources/repository, secrets and operator access are
prerequisites. Three selected API services are managed with disable-on-destroy
off; general project API enablement remains separate. Imported Eventarc transport
names are specific to this deployment and need reconciliation after replacement.

Rebuilding a working system also requires application deployment and restoration
of data/models/runtime state from retained artifacts. The [runtime restore](../../docs/operations/runtime-backup-restore.md)
is tested; complete environment reconstruction has not been demonstrated. No
resources were rebuilt for this alignment. Commit configuration and lockfiles
before using the Git-pinned application release builder; keep state, plans,
private tfvars and secret values outside Git.
