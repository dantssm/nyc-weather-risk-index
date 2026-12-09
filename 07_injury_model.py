# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # Baseline model: probability that a crash has injuries
# MAGIC
# MAGIC Reads `gold.crashes_weather` only (does not change any existing table).
# MAGIC Writes its own tables: `gold.injury_predictions`, `gold.model_metrics`, `gold.model_lift`,
# MAGIC `gold.model_feature_importance`. The model is logged in MLflow and, if allowed, registered as `workspace.default.injury_model`.
# MAGIC Safe to re-run: every output table is overwritten.

# COMMAND ----------

# 1. Check inputs: stop cleanly if the gold table is missing or empty
CATALOG = "nyc_weather_risk"
SOURCE = f"{CATALOG}.gold.crashes_weather"
if not spark.catalog.tableExists(SOURCE) or spark.table(SOURCE).limit(1).count() == 0:
    dbutils.notebook.exit(f"Skipped: {SOURCE} is missing or empty. Run 05_weather_initial first.")
print("Inputs OK")

# COMMAND ----------

# 2. Imports and settings
import numpy as np, pandas as pd, mlflow
from mlflow.models import infer_signature
from mlflow.tracking import MlflowClient
from pyspark.sql import functions as F
from sklearn.compose import ColumnTransformer
from sklearn.pipeline import Pipeline
from sklearn.preprocessing import OneHotEncoder, OrdinalEncoder, StandardScaler
from sklearn.impute import SimpleImputer
from sklearn.linear_model import LogisticRegression
from sklearn.ensemble import HistGradientBoostingClassifier
from sklearn.dummy import DummyClassifier
from sklearn.metrics import roc_auc_score, average_precision_score, log_loss, brier_score_loss, accuracy_score
from sklearn.inspection import permutation_importance
from sklearn.base import BaseEstimator, ClassifierMixin

MODEL_NAME = "workspace.default.injury_model"   # own schema: no CREATE MODEL grant on gold needed
REGISTER = True   # set False to only log the model in the MLflow experiment
# The injury share grows strongly over the years (2016 ≠ 2024), so train on recent years only.
# The chosen model is refit on train + valid before the test, the years closest to the test period.
TRAIN_FROM, VALID_FROM, TEST_FROM = "2021-01-01", "2023-01-01", "2024-01-01"
TRAIN_SAMPLE = 1.0   # share of training rows loaded into memory (must be a float); lower to 0.5 if toPandas runs out of memory
SEED = 42
RECENT_MONTHS = 3   # level calibration: match the injury share of the last months before the test period

# Only what is known BEFORE the crash (EDA, Viktoria T.): time and place are the strongest signals;
# weather: heavy rain, snow, heat from 25 C and sharp temperature changes help; wind, frost, humidity, fog do not.
# Weather of the PREVIOUS hour (*_prev_hour) = entirely before the crash. One column from each duplicate pair.
# No year (it mostly reflects the change in police reporting after 2020).
# No number_of_*, contributing_factor_*, vehicle_type_* (known only after the crash = target leakage).
CAT_FEATURES = ["borough", "cell_id", "day_of_week", "condition_prev_hour"]
NUM_FEATURES = ["hour_of_day", "month", "temperature_2m_prev_hour", "precip_3h_prev_hour",
                "snowfall_prev_hour", "temp_change_3h_prev_hour"]
BOOL_FEATURES = ["is_hot", "is_temp_jump"]
FEATURES = CAT_FEATURES + NUM_FEATURES + BOOL_FEATURES

mlflow.sklearn.autolog(disable=True)   # we log by hand

# COMMAND ----------

# 3. Data and a time-based split (train on the past, test on the future)
# temp_change_3h of the hour BEFORE the crash's hour (gold.crashes_weather has no *_prev_hour version of it):
# same one-hour shift as src/gold.py uses for the other *_prev_hour columns
prev_tc = (spark.table(f"{CATALOG}.gold.weather_hourly")
           .select("cell_id", (F.col("time_utc") + F.expr("INTERVAL 1 HOUR")).alias("weather_hour_utc"),
                   F.col("temp_change_3h").alias("temp_change_3h_prev_hour")))
src = (spark.table(SOURCE).join(prev_tc, ["cell_id", "weather_hour_utc"], "left")
       .filter(F.col("crash_date") >= TRAIN_FROM)
       .filter(F.col("crash_date") < F.date_sub(F.current_date(), 7))   # recent weather is still revised
       .filter(F.col("dst_note").isNull() & F.col("temperature_2m_prev_hour").isNotNull())
       # 00:00 is often a placeholder for an unknown time (EDA: midnight peak), so drop exact midnight
       .filter(~F.trim(F.col("crash_time")).isin("0:00", "00:00"))
       .withColumn("month", F.month("crash_date"))
       .withColumn("is_hot", (F.col("temperature_2m_prev_hour") >= 25).cast("int"))
       .withColumn("is_temp_jump", (F.abs(F.col("temp_change_3h_prev_hour")) >= 3).cast("int"))
       .withColumn("borough", F.coalesce(F.col("borough"), F.lit("UNKNOWN")))
       .withColumn("cell_id", F.col("cell_id").cast("string"))
       .withColumn("label", F.col("has_injury").cast("int")))
src = src.select("collision_id", "crash_date", *FEATURES, "label")

train_sdf = src.filter(F.col("crash_date") < VALID_FROM)
if TRAIN_SAMPLE < 1:
    train_sdf = train_sdf.sample(fraction=float(TRAIN_SAMPLE), seed=SEED)
valid_sdf = src.filter((F.col("crash_date") >= VALID_FROM) & (F.col("crash_date") < TEST_FROM))
test_sdf = src.filter(F.col("crash_date") >= TEST_FROM)

train, valid, test = train_sdf.toPandas(), valid_sdf.toPandas(), test_sdf.toPandas()
for d in (train, valid, test):
    d[CAT_FEATURES] = d[CAT_FEATURES].fillna("UNKNOWN").astype(str)
    d[NUM_FEATURES + BOOL_FEATURES] = d[NUM_FEATURES + BOOL_FEATURES].astype("float64")

if min(len(train), len(valid), len(test)) == 0:
    dbutils.notebook.exit(f"Skipped: empty split train={len(train)} valid={len(valid)} test={len(test)}")
for name, d in [("train", train), ("valid", valid), ("test", test)]:
    print(f"{name}: {len(d):,} rows, injury share {d['label'].mean():.3f}")

# COMMAND ----------

# 4. Three candidates: constant baseline, logistic regression, gradient boosting
def make_dummy():
    return DummyClassifier(strategy="prior")

def make_logreg():
    cat = CAT_FEATURES + ["hour_of_day", "month"]   # hour and month as categories (effect is not linear)
    num = [c for c in NUM_FEATURES + BOOL_FEATURES if c not in ("hour_of_day", "month")]
    pre = ColumnTransformer([
        ("cat", Pipeline([("imp", SimpleImputer(strategy="most_frequent")),
                          ("ohe", OneHotEncoder(handle_unknown="ignore", min_frequency=100))]), cat),
        ("num", Pipeline([("imp", SimpleImputer(strategy="median")),
                          ("sc", StandardScaler())]), num)])
    return Pipeline([("pre", pre), ("model", LogisticRegression(max_iter=1000, C=1.0))])

def make_hgb():
    pre = ColumnTransformer([
        ("cat", OrdinalEncoder(handle_unknown="use_encoded_value", unknown_value=-1,
                               encoded_missing_value=-1), CAT_FEATURES),
        ("num", "passthrough", NUM_FEATURES + BOOL_FEATURES)])
    model = HistGradientBoostingClassifier(
        learning_rate=0.05, max_iter=400, max_leaf_nodes=31, min_samples_leaf=200,
        l2_regularization=1.0, early_stopping=True, validation_fraction=0.1,
        categorical_features=list(range(len(CAT_FEATURES))), random_state=SEED)
    return Pipeline([("pre", pre), ("model", model)])

CANDIDATES = {"dummy_prior": make_dummy, "logreg": make_logreg, "hist_gbm": make_hgb}

# COMMAND ----------

# 5. Train, compare on the validation year, log to MLflow
user = spark.sql("SELECT current_user()").first()[0]
mlflow.set_experiment(f"/Users/{user}/nyc_injury_model")
mlflow.set_registry_uri("databricks-uc")

def scores(y, p):
    return {"roc_auc": roc_auc_score(y, p), "pr_auc": average_precision_score(y, p),
            "log_loss": log_loss(y, p), "brier": brier_score_loss(y, p), "base_rate": float(np.mean(y)),
            "accuracy": accuracy_score(y, (np.asarray(p) >= 0.5).astype(int)),
            "naive_accuracy": float(max(np.mean(y), 1 - np.mean(y)))}   # naive = always the majority class

X_tr, y_tr = train[FEATURES], train["label"]
X_va, y_va = valid[FEATURES], valid["label"]
results, fitted, run_ids = {}, {}, {}

for name, make in CANDIDATES.items():
    with mlflow.start_run(run_name=name) as run:
        pipe = make().fit(X_tr, y_tr)
        m = scores(y_va, pipe.predict_proba(X_va)[:, 1])
        mlflow.log_params({"model": name, "train_from": TRAIN_FROM, "valid_from": VALID_FROM,
                           "test_from": TEST_FROM, "train_rows": len(train), "features": ",".join(FEATURES)})
        mlflow.log_metrics({f"valid_{k}": v for k, v in m.items()})
        results[name], fitted[name], run_ids[name] = m, pipe, run.info.run_id
        print(f"{name:12s}", {k: round(v, 4) for k, v in m.items()})

best = max((n for n in results if n != "dummy_prior"), key=lambda n: results[n]["roc_auc"])
print("best:", best)

# COMMAND ----------

# 6. Refit the chosen model on train + valid (closest to test), test once, try to register
X_full = pd.concat([X_tr, X_va]); y_full = pd.concat([y_tr, y_va])
base_model = CANDIDATES[best]().fit(X_full, y_full)

# Level calibration (prior shift). The injury share keeps rising (reporting change), so the model trained on
# 2021-2023 predicts the level of those years. Shift all log-odds by one constant so that the mean prediction
# equals the injury share of the last RECENT_MONTHS. Within a month the ranking does not change.
class ShiftedModel(BaseEstimator, ClassifierMixin):
    def __init__(self, base=None, shift=0.0):
        self.base, self.shift = base, shift
    def fit(self, X, y=None):
        self.classes_ = np.array([0, 1])
        return self
    def predict_proba(self, X):
        p = np.clip(self.base.predict_proba(X)[:, 1], 1e-6, 1 - 1e-6)
        q = 1 / (1 + np.exp(-(np.log(p / (1 - p)) + self.shift)))
        return np.column_stack([1 - q, q])
    def predict(self, X):
        return (self.predict_proba(X)[:, 1] >= 0.5).astype(int)

def fit_shift(p, target):
    """Log-odds shift so that the mean shifted prediction equals target (bisection)."""
    z = np.log(p / (1 - p))
    lo, hi = -3.0, 3.0
    for _ in range(60):
        mid = (lo + hi) / 2
        if np.mean(1 / (1 + np.exp(-(z + mid)))) < target:
            lo = mid
        else:
            hi = mid
    return (lo + hi) / 2

def base_proba(X):
    return np.clip(base_model.predict_proba(X)[:, 1], 1e-6, 1 - 1e-6)

# Walk-forward evaluation, as the product would run: each test month is recalibrated on the RECENT_MONTHS before it.
# Only labels from earlier months are used (known by then); the model itself is not refit.
hist = pd.concat([valid, test])[["crash_date", "label"]].copy()
hist["month"] = pd.to_datetime(hist["crash_date"]).dt.to_period("M")
hist["p_base"] = base_proba(pd.concat([valid, test])[FEATURES])
test_month = pd.to_datetime(test["crash_date"]).dt.to_period("M").values
p_base_test = base_proba(test[FEATURES])
p_test, p_naive = np.empty(len(test)), np.empty(len(test))
shifts = {}
for m in sorted(set(test_month)):
    win = hist[(hist["month"] >= m - RECENT_MONTHS) & (hist["month"] < m)]
    s_m = fit_shift(win["p_base"].values, win["label"].mean())
    idx = test_month == m
    p_test[idx] = 1 / (1 + np.exp(-(np.log(p_base_test[idx] / (1 - p_base_test[idx])) + s_m)))
    p_naive[idx] = win["label"].mean()      # fair naive baseline: the same recent injury share, as a constant
    shifts[str(m)] = round(s_m, 3)
print("monthly log-odds shifts:", shifts)

# The model saved for future scoring uses the shift of the most recent RECENT_MONTHS of data
last = hist[hist["month"] > hist["month"].max() - RECENT_MONTHS]
shift = fit_shift(last["p_base"].values, last["label"].mean())
target_rate, recent_from = last["label"].mean(), str(last["month"].min())
model = ShiftedModel(base_model, shift).fit(X_full, y_full)
print(f"saved model: recent injury share {target_rate:.3f} (from {recent_from}), log-odds shift {shift:+.3f}")

test_m = scores(test["label"], p_test)
dummy_test_m = scores(test["label"], p_naive)
print("test model:", {k: round(v, 4) for k, v in test_m.items()})
print("test dummy:", {k: round(v, 4) for k, v in dummy_test_m.items()})

sample = X_tr.head(1000)
signature = infer_signature(sample, model.predict_proba(sample))
with mlflow.start_run(run_id=run_ids[best]):
    mlflow.log_params({"final_fit": "train+valid", "level_shift": round(shift, 4),
                       "level_target_rate": round(float(target_rate), 4), "level_window_from": str(recent_from),
                       "evaluation": "walk-forward monthly recalibration"})
    mlflow.log_metrics({f"test_{k}": v for k, v in test_m.items()})
    mlflow.log_metrics({f"test_dummy_{k}": v for k, v in dummy_test_m.items()})
    info = mlflow.sklearn.log_model(model, name="model", signature=signature,
                                    input_example=X_tr.head(5), pyfunc_predict_fn="predict_proba")

version = "not_registered"
if REGISTER:
    try:
        client = MlflowClient()
        version = str(mlflow.register_model(info.model_uri, MODEL_NAME).version)
        try:
            champ = client.get_model_version_by_alias(MODEL_NAME, "champion")
            champ_auc = client.get_run(champ.run_id).data.metrics.get("test_roc_auc", -1)
        except Exception:
            champ_auc = -1   # no champion yet
        if test_m["roc_auc"] >= champ_auc - 0.005:
            client.set_registered_model_alias(MODEL_NAME, "champion", version)
        print("registered version", version)
    except Exception as e:
        version = "not_registered"
        print("Model NOT registered, result tables will still be written:", str(e)[:200])
print("model uri:", info.model_uri)

# COMMAND ----------

# 7. Result tables for the dashboard (overwritten on every run)
run_at = pd.Timestamp.now()

def save(pdf, table):
    (spark.createDataFrame(pdf).write.mode("overwrite").option("overwriteSchema", "true")
          .saveAsTable(f"{CATALOG}.gold.{table}"))

pred = test[["collision_id", "crash_date", "borough", "hour_of_day", "day_of_week", "label"]].copy()
pred["condition"] = test["condition_prev_hour"]   # weather of the hour before the crash
pred["p_injury"] = p_test
pred["model_version"] = str(version)
save(pred, "injury_predictions")

rows = [(n, "valid", k, float(v)) for n, m in results.items() for k, v in m.items()]
rows += [(best, "test", k, float(v)) for k, v in test_m.items()]
rows += [("dummy_prior", "test", k, float(v)) for k, v in dummy_test_m.items()]
metrics = pd.DataFrame(rows, columns=["model", "split", "metric", "value"])
metrics["model_version"], metrics["run_at"] = str(version), run_at
save(metrics, "model_metrics")

pred["decile"] = pd.qcut(pred["p_injury"].rank(method="first"), 10, labels=False) + 1
lift = (pred.groupby("decile")
            .agg(crashes=("label", "size"), avg_pred=("p_injury", "mean"), injury_share=("label", "mean"))
            .reset_index())
lift["lift"] = lift["injury_share"] / pred["label"].mean()
save(lift, "model_lift")

va = valid.sample(n=min(30_000, len(valid)), random_state=SEED)
imp = permutation_importance(base_model, va[FEATURES], va["label"], scoring="roc_auc", n_repeats=3, random_state=SEED)
fi = (pd.DataFrame({"feature": FEATURES, "importance": imp.importances_mean, "std": imp.importances_std})
        .sort_values("importance", ascending=False))
save(fi, "model_feature_importance")
display(fi)

# COMMAND ----------

# 8. Check that the model loads
uri = f"models:/{MODEL_NAME}@champion" if version != "not_registered" else info.model_uri
loaded = mlflow.pyfunc.load_model(uri)
print(loaded.predict(test[FEATURES].head(5)))   # 2 columns: P(no injury), P(injury)