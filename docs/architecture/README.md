# Architecture and design decisions

The [root README](../../README.md#architecture-and-tradeoffs) contains the
current Mermaid flow and design tradeoffs. Superseded diagram exports were
removed; earlier versions remain in Git history.

## Engineering boundaries

The analytical sequence is visible in the SQL folder structure:

[Curated data](../../sql/01_curated_data/README.md) ->
[feature engineering](../../sql/02_feature_engineering/README.md) ->
[model training](../../sql/03_model_training/README.md) ->
[prediction](../../sql/04_prediction/README.md) ->
[backtesting / evaluation](../../sql/05_evaluation/README.md).

Each stage documents its input/output contract and links directly to the
implementing statements. One canonical procedure retains the execution order.

- Separate historical bootstrap from daily operations. Protected snapshots and
  a provenance manifest make historical processing recoverable without claiming
  that the original acquisition was automated.
- Keep producer deployments self-contained while maintaining one editable Avro
  schema per feed. Generated schemas are copies, not independently edited contracts.
- Use Pub/Sub between producers and consumers. Consumers write staging; SQL
  owns deduplication/MERGE into curated history.
- Orchestrate source triggers, staging progress and SQL in Airflow. Authenticated
  Pub/Sub push invokes bounded Cloud Run staging consumers independently of the
  VM; Cloud Scheduler owns the orchestration VM operating window.
- Keep source layout independent of installed filenames. Daily staging uses
  the managed consumer; Beam is retained for historical backfills. Disabled old
  VM streaming copies are recovery material, not current deployment inputs.
- Terraform owns infrastructure and verified function source selectors; secret
  payloads and SQL-created application objects retain separate ownership.
- Distinguish training/forecasting from evaluation. Current historical
  predictions and MAPE are not a chronological out-of-sample backtest.

The [retry/delivery receipt](../operations/retry-delivery.md) records the five
verified dead-letter forwarding routes. Current DAG source and the
[runtime layout](../operations/runtime-layout.md) describe supported execution.

See [GCP ownership](../infrastructure/gcp-inventory.md),
[feature definitions](../feature-engineering/README.md),
[runtime mappings](../operations/runtime-layout.md), and the
[maintenance and extension roadmap](../operations/roadmap.md).
