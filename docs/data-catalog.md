# Cocoa data catalog

Public index of the principal data assets, their meaning and declared lineage.
The repository owner, Isaac, is the accountable operator under the
[service contract](operations/service-contract.md). Schema definitions and SQL
remain authoritative. The [machine-readable catalog](../data/catalog.json) records
234 top-level column definitions and declared dependencies across 26 core assets.

## Native catalog and metadata coverage

On December 9, 2026, the existing native catalog contained 153 automatically
indexed BigQuery entries before this change. Its 25 audited core assets had only
2 asset descriptions and 22 column descriptions. Curation now covers **26 assets
and all 234 top-level columns**, including the new source-profile view. Native
BigQuery metadata was checked against the versioned catalog after application;
the native index then contained 154 entries and reflected all 26 asset and 234
column descriptions.
Descriptions include owner, logical keys, refresh, definition references, units
and interpretation. Logical keys are application contracts, not enforced
BigQuery primary keys.

The catalog is owned by Isaac. Source/SQL definition hashes make unreviewed
lineage changes fail local/CI contract tests. The metadata checker rejects
unexpected columns/types/modes and uses etags to prevent concurrent overwrites.
It patches descriptions only; it does not rewrite measurements or view queries.

## Sources and measurement contracts

| Source | Meaning and units | Archive and current-data contract |
| --- | --- | --- |
| [ICCO](https://www.icco.org/) | Cocoa price, EUR per metric tonne; publisher observation date | [Historical manifest](../data/historical_manifest.yaml), [producer](../functions/cocoa/main.py), [Avro schema](../schemas/cocoa_schema.avsc) |
| [EIA RBRTE](https://www.eia.gov/dnav/pet/hist/RBRTED.htm) | Europe Brent spot price, USD per barrel; the legacy name `brent_price_eu` denotes Europe, not EUR | [Source authority](../data/README.md), [API/table corroboration](../functions/oil/main.py), [Avro schema](../schemas/oil_schema.avsc) |
| [NASA POWER](https://power.larc.nasa.gov/) | Daily precipitation, mm/day; dimensionless root-zone wetness at latitude 4.745, longitude -6.635 | [Historical manifest](../data/historical_manifest.yaml), [producer](../functions/weather/main.py), [Avro schema](../schemas/weather_schema.avsc) |

The retained bootstrap snapshots contain 3,020 cocoa, 3,249 oil and 4,290 weather
records. These are archive counts, not current warehouse totals. Daily source
acquisition is scheduled on weekdays; publication requires eligible current-run
receipts for all three feeds. Supplier publication can lag acquisition. Maximum
measurement ages are 7/14/7/7 days for cocoa/oil/precipitation/wetness.
Unknown historical publication/acquisition times remain unknown.

## Core asset index

Names below omit the common project prefix `cocoa-prices-430315`.

| Asset | Grain and role | Definition / interpretation |
| --- | --- | --- |
| `stream_staging.cocoa_prices` | Append-only cocoa delivery attempts | [Consumer](../functions/ingestion/README.md); acquisition/observation/delivery IDs distinguish logical records from redelivery |
| `stream_staging.oil_prices` | Append-only oil delivery attempts | Same identity contract; source prices remain USD/barrel |
| `stream_staging.precipitation_moisture` | Append-only weather delivery attempts | Precipitation and wetness have independent missingness and age |
| `cocoa_related.cocoa` | Published observation per source date; `Date`, `Euro_Price` | [Revision selection](../sql/01_curated_data/select_revisions.sql) |
| `cocoa_related.brent_prices` | Published oil observation per date; `brent_price_eu` | Source-specific units above; missing revisions preserve known values |
| `cocoa_related.precipitation` | Published weather observations per date | Missing source measurements remain explicit |
| `cocoa_related.joined_daily_cocoa_oil_weather` | One analytical calendar row per date | [Bounded carry](../sql/01_curated_data/bounded_join.sql); source dates and measurement ages remain distinguishable |
| `cocoa_related.forecast_40d` | One published forecast for business date +40 calendar days | [Product definition](operations/forecast-product.md); a target point, not a 40-row forecast curve |
| `cocoa_related.pred_hist_40d` | Historical model scores by origin/target date | Fitted-model rescores, distinct from chronological or original issued-forecast evaluation |
| Six matching tables in `analytics_delivery` | Retained versions of the six published tables above, keyed additionally by release/business date | [Release schema](../sql/migrations/020_atomic_delivery.sql); filter by release and business date for a reproducible snapshot |
| `analytics_delivery.features` | One feature row per release, business date and calendar date | [Feature contract](feature-engineering/README.md) and [release procedure](../sql/procedures/run_analytics_release.sql) |
| `analytics_delivery.frozen_inputs` | Release-bound baseline/current source facts and approved repairs | Exact acquisition/revision IDs, timestamps and cutoff; [repair freeze](../sql/01_curated_data/freeze_historical_repairs.sql) |
| `analytics_delivery.release_runs` | Registry row per logical release | Model/code/source identities, input cutoff, quality results, status and publication time |
| `analytics_delivery.active_release` | Singleton accepted-release pointer | Moves atomically with all six serving tables; [publication and rollback](operations/atomic-analytics-release.md) |
| `analytics_delivery.run_manifests` | Snapshot per summary attempt of an orchestration run | Includes failed pre-publication runs; [manifest contract](operations/run-manifests.md) |
| `analytics_delivery.model_policy` | Singleton reviewed-model selection | [Manual model policy](operations/manual-model-policy.md); new runs freeze the selected model |
| `analytics_delivery.historical_repairs` | Approved repair plan and application state per repair ID | [Safe historical repair](operations/safe-backfill-repair.md) |
| `cocoa_related_studio.ls_series_quality` | Active calendar date and measurement | Values, source/measurement age, imputation and missingness; [view](../sql/serving/imputation.sql) |
| `cocoa_related_studio.product_delivery_status` | Status per core/forecast/BI product | Accepted business date and weekday deadline status; [view](../sql/serving/product_delivery_status.sql) |
| `cocoa_related_studio.operational_status` | Accepted-release context plus latest non-engineering run | Separate accepted and latest-candidate quality/error fields; [view](../sql/serving/operational_status.sql) |

The grouped six retained tables count as six assets. The new
`cocoa_related_studio.source_quality_profiles` adds a 26th asset: acquired-window
volume, missingness, quantiles and recent distinct-value counts per release and
measurement. See the [advisory policy](operations/source-quality-monitoring.md). Additional models, routines, review ledgers, BI and evaluation views
are present in the native catalog or [SQL documentation](../sql/README.md).

## Declared lineage

```mermaid
flowchart TD
    Publishers[ICCO / EIA / NASA POWER] --> Producers[Producer functions and immutable input archives]
    Producers --> PubSub[Pub/Sub Avro deliveries]
    PubSub --> Staging[Cloud Run consumer / BigQuery staging]
    Staging --> Gates[Exact receipt, revision inventory and freshness gates]
    Gates --> Freeze[Frozen release inputs]
    Baseline[Previous accepted source facts] --> Freeze
    Repairs[Held archives / isolated Beam candidates / approved repair ledger] --> Freeze
    Freeze --> Facts[Resolved source facts and bounded calendar join]
    Facts --> Features[Features and labels]
    Model[Reviewed model frozen for this release] --> Predictions[Forecast and historical scores]
    Features --> Predictions
    Facts --> Quality[Independent input and output checks]
    Predictions --> Quality
    Quality --> Publish[Atomic six-table publication and active marker]
    Publish --> BI[Serving views and dashboard]
    Freeze --> Registry[Release registry and run manifests]
    Quality --> Registry
    Publish --> Registry
```

The [catalog JSON](../data/catalog.json) supplies declared top-level column
lineage, source/model/control roots and versioned SQL/Python definitions for all
26 core assets. Trace upstream dependencies or downstream impact locally:

```powershell
.build/python311-dev/Scripts/python.exe scripts/operations/curate_catalog.py --column cocoa_related.brent_prices.brent_price_eu --direction upstream
```

Use `--direction downstream` for impact analysis. Baseline/active-marker cycles
represent earlier release versions. Dependencies conservatively include shared
unioned measurement columns; the linked SQL defines row filters and joins.
JSON internals, ancillary assets and model-internal feature attribution are
outside the declared graph. Run manifests supply actual release-specific IDs.
Native automatic lineage collection remains disabled; this graph has no separate
cloud collector or lineage-processing service.

## Keeping the catalog accurate

- Change the canonical schema/SQL and relevant contract together.
- Keep source units, observation time, acquisition time and publication time distinct.
- Record missingness and source-age limits rather than implying full historical coverage.
- Promote reviewed artifact/routine versions and retain the evidence needed for replay.
- Run the native drift check after deployment; it exits nonzero on description
  differences and rejects schema drift before writes:

```powershell
.build/python311-ops/Scripts/python.exe scripts/operations/curate_catalog.py --output .build/catalog-check.json
```

To apply reviewed descriptions, use `--apply` and a new receipt path. Update the
catalog's dependencies and definition hashes only after reviewing the changed
SQL/Python. The [quality audit](operations/data-quality-audit.md) retains the
remaining external-truth and long-term evidence limits.
