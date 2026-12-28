"""Contract gate: bring unexpected input shapes to the expected schema, or stop loudly."""
import json, pathlib, pandas as pd
raw, out = pathlib.Path("/data/raw"), pathlib.Path("/data/input"); 
ALIASES = {"cust_id":"customer_id", "acc_id":"account_id", "account_number":"account_id", "txn_id":"transaction_id",
           "txn_amount":"amount", "date_of_birth":"dob", "customer_reference":"customer_ref"}
REQUIRED = {"customers":["customer_id","province","dob"], "accounts":["account_id","customer_ref"],
            "transactions":["transaction_id","account_id","amount","transaction_date"]}
notes, bad = [], 0
def clean(c):
    k = c.strip().lower().replace(" ","_"); new = ALIASES.get(k, k)
    if new != c: notes.append(f"Renamed column {c} to {new}")
    return new
def check(name, cols):
    missing = set(REQUIRED[name]) - set(cols)
    if missing: raise SystemExit(f"CONTRACT FAILED: {name} is missing {sorted(missing)}")
for name in ("customers","accounts"):
    df = pd.read_csv(raw/f"{name}.csv", sep=None, engine="python", dtype=str, encoding="utf-8-sig")
    df.columns = [clean(c) for c in df.columns]; check(name, df.columns)
    df.to_csv(out/f"{name}.csv", index=False)
seen, rows = set(), []
for line in open(raw/"transactions.jsonl", encoding="utf-8-sig"):
    try:
        r = json.loads(line)
        r = {ALIASES.get(k.lower(), k.lower()): v for k, v in r.items()}
        if "province" in r: r["location"] = {"province": r.pop("province")}
        seen.update(r); rows.append(json.dumps(r))
    except (ValueError, AttributeError): bad += 1
check("transactions", seen)
(out/"transactions.jsonl").write_text("\n".join(rows))
json.dump({"notes": sorted(set(notes)), "rejected_lines": bad, "accepted_lines": len(rows)}, open("/data/output/contract.json","w"))
