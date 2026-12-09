-- Advisory profiles of exact acquired inputs, never forward-filled values.
-- Calendar overlap between acquisitions is deliberate: compare acquired windows,
-- not independent samples or an asserted publisher trading calendar.
CREATE OR REPLACE VIEW `${project}.${studio}.source_quality_profiles` AS
WITH eligible AS (
  SELECT r.release_id,r.business_date,r.status,r.created_at
  FROM `${project}.${delivery}.release_runs` r
  WHERE r.business_date BETWEEN DATE_SUB(CURRENT_DATE('Europe/Berlin'),INTERVAL 28 DAY)
    AND CURRENT_DATE('Europe/Berlin')
    AND EXISTS (
      SELECT 1 FROM `${project}.${delivery}.run_manifests` m
      WHERE m.business_date BETWEEN DATE_SUB(CURRENT_DATE('Europe/Berlin'),INTERVAL 28 DAY)
        AND CURRENT_DATE('Europe/Berlin')
        AND m.business_date=r.business_date AND m.dag_run_id=r.dag_run_id
        AND JSON_VALUE(m.manifest,'$.run_scope.engineering_validation') IS DISTINCT FROM 'true'
    )
), measurements AS (
  SELECT e.*,f.date,m.measurement,m.value
  FROM `${project}.${delivery}.frozen_inputs` f JOIN eligible e USING(release_id,business_date)
  CROSS JOIN UNNEST([
    STRUCT('cocoa_price' AS measurement,IF(f.feed='cocoa',f.price,NULL) AS value),
    STRUCT('oil_price',IF(f.feed='oil',f.price,NULL)),
    STRUCT('precipitation',NULLIF(f.precipitation,-999.0)),
    STRUCT('soil_moisture',NULLIF(f.soil_moisture,-999.0))
  ]) m
  WHERE f.business_date BETWEEN DATE_SUB(CURRENT_DATE('Europe/Berlin'),INTERVAL 28 DAY)
    AND CURRENT_DATE('Europe/Berlin') AND f.kind='stage'
    AND ((f.feed='cocoa' AND m.measurement='cocoa_price')
      OR (f.feed='oil' AND m.measurement='oil_price')
      OR (f.feed='weather' AND m.measurement IN ('precipitation','soil_moisture')))
)
SELECT release_id,business_date,status,created_at,measurement,
  COUNT(*) AS observation_count,COUNTIF(value IS NULL) AS missing_count,
  COUNT(DISTINCT date) AS distinct_dates,MIN(date) AS first_date,MAX(date) AS last_date,
  COUNT(DISTINCT IF(date>=DATE_SUB(business_date,INTERVAL 14 DAY),date,NULL)) AS recent_dates,
  COUNT(DISTINCT IF(date>=DATE_SUB(business_date,INTERVAL 14 DAY) AND value IS NOT NULL,date,NULL)) AS recent_nonnull_dates,
  COUNT(DISTINCT IF(date>=DATE_SUB(business_date,INTERVAL 14 DAY),value,NULL)) AS recent_distinct_values,
  APPROX_QUANTILES(IF(IS_NAN(value) OR IS_INF(value),NULL,value),4)[SAFE_OFFSET(1)] AS q1,
  APPROX_QUANTILES(IF(IS_NAN(value) OR IS_INF(value),NULL,value),4)[SAFE_OFFSET(2)] AS median_value,
  APPROX_QUANTILES(IF(IS_NAN(value) OR IS_INF(value),NULL,value),4)[SAFE_OFFSET(3)] AS q3
FROM measurements GROUP BY release_id,business_date,status,created_at,measurement;
