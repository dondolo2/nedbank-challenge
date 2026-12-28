"""Publish aggregates only (no row-level data) plus a 30-day forecast."""
import glob, json, datetime as dt, numpy as np, pandas as pd
O = "/data/output"
def gold(t): return pd.concat(pd.read_parquet(f) for f in glob.glob(f"{O}/gold/{t}/*.parquet"))
tx = gold("fact_transactions")
daily = tx.assign(a=tx.amount.astype(float), d=pd.to_datetime(tx.transaction_date)).groupby("d").a.sum().asfreq("D", fill_value=0)
def X(i, days): return np.column_stack([i] + [(days.dayofweek == k).astype(float) for k in range(7)])
def fit(y): return np.linalg.lstsq(X(np.arange(len(y)), y.index), y.values, rcond=None)[0]
def predict(c, start, days): return X(np.arange(start, start+len(days)), days) @ c
train, test = daily[:-14], daily[-14:]
err = lambda p: float(np.mean(np.abs(test.values - p) / np.maximum(test.values, 1)) * 100)
c = fit(daily); future = pd.date_range(daily.index[-1] + pd.Timedelta(days=1), periods=30)
sd = float(np.std(daily.values - predict(c, 0, daily.index)))
json.dump({"run": dt.datetime.utcnow().isoformat(timespec="minutes")+"Z",
  "dq": json.load(open(f"{O}/dq_report.json")), "contract": json.load(open(f"{O}/contract.json")),
  "history": [[str(d.date()), round(v)] for d, v in daily[-90:].items()],
  "forecast": [[str(d.date()), round(v), round(max(v-1.96*sd,0)), round(v+1.96*sd)] for d, v in zip(future, predict(c, len(daily), future))],
  "model_error": round(err(predict(fit(train), len(train), test.index)), 1),
  "naive_error": round(err(np.resize(train[-7:].values, 14)), 1)}, open(f"{O}/data.json","w"))
