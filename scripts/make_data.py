"""Synthetic, deliberately messy source data. No real customers."""
import csv, json, random, datetime as dt, pathlib
random.seed()
out = pathlib.Path("test_data/raw"); out.mkdir(parents=True, exist_ok=True)
P = ["Gauteng","Western Cape","KwaZulu-Natal","Eastern Cape","Free State","Limpopo","Mpumalanga","North West","Northern Cape"]
pick = random.choice
def table(name, rows):
    with open(out/name, "w", newline="") as f:
        w = csv.DictWriter(f, rows[0].keys()); w.writeheader(); w.writerows(rows)
table("customers.csv", [dict(customer_id=f"C{i}", gender=pick("MF"), Province=pick(P), income_band=pick(["LOW","MID","HIGH"]),
    segment="RETAIL", risk_score=random.randint(1,10), kyc_status="VERIFIED", dob=f"{random.randint(1955,2005)}-0{random.randint(1,9)}-15") for i in range(500)])
table("accounts.csv", [dict(account_id=f"A{i}", customer_ref=f"C{i%500}", account_type="SAVINGS", account_status="ACTIVE", open_date="2022-03-01",
    product_tier="BASIC", digital_channel="APP", credit_limit=5000, current_balance=random.randint(0,90000), last_activity_date="01/06/2026") for i in range(700)])
end, n, lines = dt.date.today(), 0, []
for d in range(180):
    day = end - dt.timedelta(180 - d)
    for _ in range(int((90 + d*0.3) * (1.35 if day.weekday() in (4,5) else 1) * random.uniform(.9,1.1))):
        n += 1
        t = dict(transaction_id=f"T{n}", account_id=f"A{random.randrange(700)}", transaction_date=str(day), transaction_time="12:30:00",
            transaction_type=pick(["DEBIT","CREDIT","FEE","REVERSAL"]), merchant_category="GROCERY", amount=round(random.lognormvariate(5.5,.6),2),
            currency=pick(["ZAR"]*18+["R","710"]), channel=pick(["POS","APP","ATM","EFT"]), location={"province":pick(P)})
        r = random.random()
        if r < .01: t["account_id"] = "UNKNOWN"
        elif r < .02: t["amount"] = str(t["amount"])
        lines.append(json.dumps(t))
        if r > .98: lines.append(lines[-1])
        elif r > .977: lines.append('{"broken": ')
(out/"transactions.jsonl").write_text("\n".join(lines))
