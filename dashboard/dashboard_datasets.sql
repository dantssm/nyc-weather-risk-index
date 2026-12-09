-- Datasets for the AI/BI dashboard "NYC Weather Risk Index".
-- In the dashboard: Data tab -> "+ Create from SQL" -> paste ONE query -> Run -> rename the dataset to the name below.
-- Needs: notebooks 06_risk_index and 07_injury_model run at least once.

-- ============ Page "Overview" ============

-- dataset: kpi
SELECT count(*)                          AS crashes,
       avg(cast(has_injury AS int))      AS injury_share,
       sum(coalesce(number_of_persons_injured, 0)) AS persons_injured,
       max(crash_date)                   AS last_day
FROM nyc_weather_risk.gold.crashes_weather;

-- dataset: monthly
SELECT date_trunc('MONTH', crash_date)   AS month,
       coalesce(borough, 'UNKNOWN')      AS borough,
       count(*)                          AS crashes,
       count_if(has_injury)              AS injury_crashes
FROM nyc_weather_risk.gold.crashes_weather
WHERE crash_date >= '2016-01-01'
GROUP BY ALL;

-- ============ Page "Map" ============

-- dataset: crash_map  (coordinates rounded to ~100 m so the map stays fast)
SELECT round(latitude, 3)                AS lat,
       round(longitude, 3)               AS lon,
       coalesce(borough, 'UNKNOWN')      AS borough,
       condition,
       date_trunc('MONTH', crash_date)   AS month,
       count(*)                          AS crashes,
       avg(cast(has_injury AS int))      AS injury_share
FROM nyc_weather_risk.gold.crashes_weather
WHERE latitude IS NOT NULL AND crash_date >= '2016-01-01'
GROUP BY ALL;

-- ============ Page "Risk index" ============

-- dataset: risk_citywide  (headline bar chart: all NYC, all day)
SELECT condition, borough_hours, crashes, injury_crashes,
       round(injury_risk_index, 2)      AS injury_risk_vs_dry,
       round(injury_risk_index_low, 2)  AS ci_low,
       round(injury_risk_index_high, 2) AS ci_high,
       round(frequency_index, 2)        AS crash_freq_vs_dry,
       round(severity_index, 2)         AS severity_vs_dry
FROM nyc_weather_risk.gold.risk_index
WHERE borough = 'ALL NYC' AND time_of_day = '0 All day'
ORDER BY injury_risk_index DESC;

-- dataset: risk_heatmap  (time of day x weather, filter by borough; ALL NYC = whole city)
SELECT borough, time_of_day, condition,
       round(injury_risk_index, 2) AS injury_risk_vs_dry,
       crashes
FROM nyc_weather_risk.gold.risk_index
WHERE time_of_day <> '0 All day' AND NOT low_exposure;

-- dataset: risk_lookup  ("calculator": pick borough, time of day, weather)
SELECT borough, time_of_day, condition, borough_hours, crashes,
       round(injury_risk_index, 2)      AS injury_risk_vs_dry,
       round(injury_risk_index_low, 2)  AS ci_low,
       round(injury_risk_index_high, 2) AS ci_high,
       round(frequency_index, 2)        AS crash_freq_vs_dry,
       round(severity_index, 2)         AS severity_vs_dry,
       round(injury_share, 3)           AS injury_share,
       low_exposure
FROM nyc_weather_risk.gold.risk_index;

-- ============ Page "Model" ============

-- dataset: model_metrics
SELECT model, split, metric, round(value, 4) AS value, model_version, run_at
FROM nyc_weather_risk.gold.model_metrics;

-- dataset: model_test_kpi  (counters for the chosen model on the test period)
SELECT max(CASE WHEN metric = 'roc_auc'   THEN value END) AS roc_auc,
       max(CASE WHEN metric = 'pr_auc'    THEN value END) AS pr_auc,
       max(CASE WHEN metric = 'brier'     THEN value END) AS brier,
       max(CASE WHEN metric = 'base_rate' THEN value END) AS base_rate,
       max(CASE WHEN metric = 'accuracy'  THEN value END) AS accuracy,
       max(CASE WHEN metric = 'naive_accuracy' THEN value END) AS naive_accuracy,
       max(model)                                         AS model,
       max(model_version)                                 AS model_version
FROM nyc_weather_risk.gold.model_metrics
WHERE split = 'test' AND model <> 'dummy_prior';

-- dataset: model_lift  (calibration + lift by decile of predicted risk)
SELECT decile, crashes, round(avg_pred, 4) AS avg_pred, round(injury_share, 4) AS injury_share, round(lift, 2) AS lift
FROM nyc_weather_risk.gold.model_lift;

-- dataset: feature_importance
SELECT feature, round(importance, 4) AS importance, round(std, 4) AS std
FROM nyc_weather_risk.gold.model_feature_importance;

-- dataset: pred_segments  (predicted vs actual injury share, test period; condition = weather of the hour before)
SELECT borough, condition, count(*) AS crashes,
       round(avg(p_injury), 3) AS predicted, round(avg(label), 3) AS actual
FROM nyc_weather_risk.gold.injury_predictions
GROUP BY ALL;

-- ============ Page "Data quality" ============

-- dataset: quality  (latest result of each check)
SELECT `check`, passed, run_at
FROM nyc_weather_risk.logs.quality_checks
QUALIFY row_number() OVER (PARTITION BY `check` ORDER BY run_at DESC) = 1;

-- dataset: pipeline_runs
SELECT run_at, downloaded, silver_rows, status
FROM nyc_weather_risk.logs.pipeline_runs;

-- =====================================================================
-- EXTRA CHARTS (added after the first version)
-- =====================================================================

-- ============ Page "Data overview" ============

-- dataset: by_year  (crashes and injury share per full year: shows the reporting change after 2020)
SELECT year(crash_date) AS year, count(*) AS crashes, avg(cast(has_injury AS int)) AS injury_share
FROM nyc_weather_risk.gold.crashes_weather
WHERE crash_date >= '2013-01-01' AND crash_date < date_trunc('YEAR', current_date())
GROUP BY ALL;

-- dataset: week_hour  (when crashes happen: day of week x hour, 2021+, without the 00:00 placeholder)
SELECT concat(dayofweek(crash_date), ' ', day_of_week) AS day, hour_of_day, count(*) AS crashes
FROM nyc_weather_risk.gold.crashes_weather
WHERE crash_date >= '2021-01-01' AND trim(crash_time) NOT IN ('0:00', '00:00')
GROUP BY ALL;

-- dataset: factors  (top contributing factors, 2021+)
SELECT contributing_factor_vehicle_1 AS factor, count(*) AS crashes, avg(cast(has_injury AS int)) AS injury_share
FROM nyc_weather_risk.gold.crashes_weather
WHERE crash_date >= '2021-01-01'
  AND contributing_factor_vehicle_1 IS NOT NULL AND contributing_factor_vehicle_1 <> 'Unspecified'
GROUP BY ALL
ORDER BY crashes DESC
LIMIT 12;

-- ============ Page "Weather risk analysis" ============

-- dataset: risk_measures  (three indexes side by side per weather: frequency vs injuries vs severity)
SELECT condition, measure, value FROM (
  SELECT condition,
         round(frequency_index, 2)   AS `Crashes per hour`,
         round(injury_risk_index, 2) AS `Injury crashes per hour`,
         round(severity_index, 2)    AS `Severity of a crash`
  FROM nyc_weather_risk.gold.risk_index
  WHERE borough = 'ALL NYC' AND time_of_day = '0 All day' AND condition <> 'dry'
) UNPIVOT (value FOR measure IN (`Crashes per hour`, `Injury crashes per hour`, `Severity of a crash`));

-- dataset: risk_by_borough  (injury-crash risk vs dry weather in each borough)
SELECT borough, condition, round(injury_risk_index, 2) AS injury_risk_vs_dry
FROM nyc_weather_risk.gold.risk_index
WHERE time_of_day = '0 All day' AND borough <> 'ALL NYC' AND condition <> 'dry' AND NOT low_exposure;

-- dataset: road_users  (who gets injured in each weather, 2021+)
SELECT condition, road_user, injured FROM (
  SELECT condition,
         sum(coalesce(number_of_pedestrians_injured, 0)) AS pedestrians,
         sum(coalesce(number_of_cyclist_injured, 0))     AS cyclists,
         sum(coalesce(number_of_motorist_injured, 0))    AS motorists
  FROM nyc_weather_risk.gold.crashes_weather
  WHERE crash_date >= '2021-01-01' AND condition IS NOT NULL
  GROUP BY condition
) UNPIVOT (injured FOR road_user IN (pedestrians, cyclists, motorists));

-- ============ Page "Injury model" ============

-- dataset: model_vs_baseline  (model vs naive baseline on the test period)
SELECT model, metric, round(value, 4) AS value
FROM nyc_weather_risk.gold.model_metrics
WHERE split = 'test' AND metric IN ('roc_auc', 'pr_auc', 'accuracy', 'naive_accuracy');

-- dataset: roc_curve  (ROC curve of the model on the test period + the random-guess diagonal)
WITH b AS (
  SELECT floor(p_injury * 100) / 100 AS threshold, count_if(label = 1) AS pos, count_if(label = 0) AS neg
  FROM nyc_weather_risk.gold.injury_predictions
  GROUP BY 1
),
c AS (
  SELECT threshold,
         sum(pos) OVER (ORDER BY threshold DESC ROWS UNBOUNDED PRECEDING) AS tp,
         sum(neg) OVER (ORDER BY threshold DESC ROWS UNBOUNDED PRECEDING) AS fp,
         sum(pos) OVER () AS p, sum(neg) OVER () AS n
  FROM b
)
SELECT 'model' AS series, fp / n AS false_positive_rate, tp / p AS true_positive_rate FROM c
UNION ALL SELECT 'model', 0, 0
UNION ALL SELECT 'random guess', 0, 0
UNION ALL SELECT 'random guess', 1, 1;

-- dataset: pred_distribution  (how predicted probabilities differ for crashes with and without injuries)
SELECT round(p_injury, 2) AS predicted_probability,
       CASE WHEN label = 1 THEN 'injury' ELSE 'no injury' END AS outcome,
       count(*) AS crashes
FROM nyc_weather_risk.gold.injury_predictions
GROUP BY ALL;

-- dataset: pred_by_hour  (predicted vs actual injury share by hour of day, test period)
SELECT cast(hour_of_day AS int) AS hour_of_day, avg(p_injury) AS predicted, avg(label) AS actual, count(*) AS crashes
FROM nyc_weather_risk.gold.injury_predictions
WHERE hour_of_day IS NOT NULL
GROUP BY ALL;

-- dataset: pred_by_condition  (predicted vs actual injury share by weather of the previous hour, test period)
SELECT condition, measure, value FROM (
  SELECT condition, avg(p_injury) AS predicted, avg(label) AS actual
  FROM nyc_weather_risk.gold.injury_predictions
  WHERE condition IS NOT NULL
  GROUP BY condition
) UNPIVOT (value FOR measure IN (predicted, actual));
