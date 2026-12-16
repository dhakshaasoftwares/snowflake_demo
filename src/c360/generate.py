"""Synthetic telco source systems for the DXP / C360 reference pipeline.

Each function emulates one *source system* and one *ingestion pattern*:

| Source system            | Landing format                  | Ingestion pattern       |
|--------------------------|---------------------------------|-------------------------|
| CRM (customers)          | Debezium-style change events    | CDC                     |
| Billing (invoices)       | Monthly CSV drops               | File                    |
| Network mediation (CDRs) | JSON-lines micro-batches        | Streaming               |
| Product catalogue (API)  | Paged JSON with updated_at      | Batch / incremental API |
| Care (support tickets)   | Paged JSON with updated_at      | Batch / incremental API |

The data is deliberately "dirty" so the paved-road controls have something to do:
duplicate and late usage events, contract-violating billing rows, a customer whose
identity only matches across systems on email/phone, and so on.
"""
from __future__ import annotations

import csv
import json
import random
from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

from c360.config import Paths

FIRST = ["Wei", "Siti", "Arjun", "Mei", "Ravi", "Nur", "Jun", "Priya", "Hui", "Ahmad",
         "Li", "Kumar", "Aisha", "Jia", "Rahul", "Farah", "Ming", "Devi", "Hafiz", "Xin"]
LAST = ["Tan", "Lim", "Ng", "Lee", "Wong", "Kumar", "Abdullah", "Chen", "Goh", "Rahman",
        "Teo", "Singh", "Ismail", "Ong", "Koh", "Nair", "Yeo", "Ho", "Chua", "Pillai"]
CITIES = ["Singapore", "Singapore", "Singapore", "Johor Bahru", "Kuala Lumpur"]
PLANS = [
    # plan_code, name, monthly_fee_sgd, data_gb, is_5g
    ("MOB-LITE", "Mobile Lite", 15.0, 10, False),
    ("MOB-PLUS", "Mobile Plus", 30.0, 50, True),
    ("MOB-MAX", "Mobile Max", 55.0, 200, True),
    ("SME-PRO", "Business Pro", 80.0, 300, True),
]
EPOCH = datetime(2026, 7, 1, tzinfo=timezone.utc)
MONTHS = [date(2026, m, 1) for m in (7, 8, 9, 10, 11)]


@dataclass
class Customer:
    customer_id: str
    first: str
    last: str
    email: str
    phone: str
    nric: str
    dob: date
    segment: str
    city: str
    plan_code: str
    msisdn: str
    billing_account_id: str
    churn: bool
    billing_email: str = ""


def _nric(rng: random.Random) -> str:
    # Synthetic NRIC-shaped string. Not a real identifier; checksum not computed.
    return f"S{rng.randint(1000000, 9999999)}{rng.choice('ABCDEFGHIZJ')}"


def _customers(rng: random.Random, n: int) -> list[Customer]:
    out = []
    for i in range(1, n + 1):
        first, last = rng.choice(FIRST), rng.choice(LAST)
        segment = "SME" if rng.random() < 0.12 else "CONSUMER"
        plan = "SME-PRO" if segment == "SME" else rng.choices(
            ["MOB-LITE", "MOB-PLUS", "MOB-MAX"], weights=[5, 4, 1])[0]
        churn_p = {"MOB-LITE": 0.28, "MOB-PLUS": 0.15, "MOB-MAX": 0.08, "SME-PRO": 0.10}[plan]
        msisdn = f"659{rng.randint(1000000, 9999999)}"
        email = f"{first}.{last}{i}@example.com".lower()
        # 3% of billing accounts registered with a different email: identity must fall back to MSISDN.
        billing_email = f"{first}{i}@othermail.example".lower() if rng.random() < 0.03 else email
        out.append(Customer(
            customer_id=f"CRM{i:06d}",
            first=first, last=last,
            email=email,
            phone=f"+65 {msisdn[2:]}",
            nric=_nric(rng),
            dob=date(1960, 1, 1) + timedelta(days=rng.randint(0, 365 * 45)),
            segment=segment,
            city=rng.choice(CITIES),
            plan_code=plan,
            msisdn=msisdn,
            billing_account_id=f"BA{100000 + i}",
            churn=rng.random() < churn_p,
            billing_email=billing_email,
        ))
    return out


def _write_jsonl(path: Path, rows: list[dict]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w") as f:
        for r in rows:
            f.write(json.dumps(r, default=str) + "\n")


# ---------------------------------------------------------------- CRM (CDC)
def gen_crm_cdc(rng: random.Random, customers: list[Customer], p: Paths) -> int:
    """Debezium-style envelopes: op in {r (snapshot), c, u, d}, before/after, ts_ms, lsn."""
    events: list[dict] = []
    lsn = 1000

    def row(c: Customer, status: str, **over) -> dict:
        base = {
            "customer_id": c.customer_id, "first_name": c.first, "last_name": c.last,
            "email": c.email, "phone": c.phone, "nric": c.nric, "date_of_birth": c.dob.isoformat(),
            "segment": c.segment, "city": c.city, "status": status,
        }
        base.update(over)
        return base

    for c in customers:
        lsn += 1
        ts = EPOCH - timedelta(days=rng.randint(30, 900))
        events.append({"op": "r", "before": None, "after": row(c, "ACTIVE"),
                       "ts_ms": int(ts.timestamp() * 1000), "lsn": lsn,
                       "source": {"db": "crm", "table": "customers"}})

    # Updates (address moves) and terminations over the observation window.
    for c in customers:
        if rng.random() < 0.15:
            lsn += 1
            new_city = rng.choice([x for x in CITIES if x != c.city])
            ts = EPOCH + timedelta(days=rng.randint(1, 120))
            events.append({"op": "u", "before": row(c, "ACTIVE"),
                           "after": row(c, "ACTIVE", city=new_city),
                           "ts_ms": int(ts.timestamp() * 1000), "lsn": lsn,
                           "source": {"db": "crm", "table": "customers"}})
            c.city = new_city
        if c.churn:
            lsn += 1
            ts = EPOCH + timedelta(days=rng.randint(125, 150))
            events.append({"op": "u", "before": row(c, "ACTIVE"),
                           "after": row(c, "TERMINATED"),
                           "ts_ms": int(ts.timestamp() * 1000), "lsn": lsn,
                           "source": {"db": "crm", "table": "customers"}})

    # A late-arriving, older update must NOT overwrite newer state (ordering by lsn/ts).
    c0 = customers[0]
    events.append({"op": "u", "before": None, "after": row(c0, "ACTIVE", city="STALE-CITY"),
                   "ts_ms": int((EPOCH - timedelta(days=1000)).timestamp() * 1000), "lsn": 1,
                   "source": {"db": "crm", "table": "customers"}})

    rng.shuffle(events)  # CDC topics are only ordered per key; landing order is arbitrary.
    half = len(events) // 2
    _write_jsonl(p.landing / "crm_cdc" / "crm_customers_0001.jsonl", events[:half])
    _write_jsonl(p.landing / "crm_cdc" / "crm_customers_0002.jsonl", events[half:])
    return len(events)


# ---------------------------------------------------------------- Billing (files)
def gen_billing_files(rng: random.Random, customers: list[Customer], p: Paths) -> int:
    fee = {pc: f for pc, _, f, _, _ in PLANS}
    n = 0
    for m in MONTHS:
        path = p.landing / "billing" / f"invoices_{m:%Y%m}.csv"
        path.parent.mkdir(parents=True, exist_ok=True)
        with path.open("w", newline="") as f:
            w = csv.writer(f)
            w.writerow(["invoice_id", "billing_account_id", "msisdn", "email", "plan_code",
                        "invoice_month", "amount_sgd", "due_date", "paid_date"])
            for c in customers:
                if c.churn and m >= MONTHS[-1]:
                    continue  # terminated before the last cycle
                late_payer = c.churn and rng.random() < 0.6
                amt = round(fee[c.plan_code] * rng.uniform(0.95, 1.4), 2)
                due = m + timedelta(days=24)
                paid = None
                if rng.random() > (0.25 if late_payer else 0.03):
                    paid = due + timedelta(days=rng.randint(10, 40) if late_payer else rng.randint(-10, 2))
                w.writerow([f"INV{m:%Y%m}{c.billing_account_id}", c.billing_account_id, c.msisdn,
                            c.billing_email.upper(),  # billing stores email upper-case: identity rules must normalise
                            c.plan_code, m.isoformat(), amt, due.isoformat(),
                            paid.isoformat() if paid else ""])
                n += 1
            if m == MONTHS[2]:
                # Contract violations to exercise quarantine: negative amount, bad plan code, missing key.
                w.writerow(["INVBAD1", "BA999999", "6590000000", "x@example.com", "MOB-PLUS",
                            m.isoformat(), -12.5, (m + timedelta(days=24)).isoformat(), ""])
                w.writerow(["INVBAD2", "BA999998", "6590000001", "y@example.com", "NOT-A-PLAN",
                            m.isoformat(), 20, (m + timedelta(days=24)).isoformat(), ""])
                w.writerow(["", "BA999997", "6590000002", "z@example.com", "MOB-LITE",
                            m.isoformat(), 20, (m + timedelta(days=24)).isoformat(), ""])
    return n


# ---------------------------------------------------------------- Usage (stream)
def gen_usage_stream(rng: random.Random, customers: list[Customer], p: Paths,
                     batches: int = 6) -> int:
    rows: list[dict] = []
    eid = 0
    window_days = 150
    for c in customers:
        base = {"MOB-LITE": 4, "MOB-PLUS": 7, "MOB-MAX": 10, "SME-PRO": 9}[c.plan_code]
        n_events = max(1, int(rng.gauss(base * 5, base)))
        for _ in range(n_events):
            day = rng.randint(0, window_days - 1)
            if c.churn and day > 110 and rng.random() < 0.8:
                day = rng.randint(0, 110)  # usage decays ahead of churn
            ts = EPOCH + timedelta(days=day, seconds=rng.randint(0, 86399))
            et = rng.choices(["DATA", "VOICE", "SMS", "ROAMING_DATA"], weights=[6, 3, 1, 0.3])[0]
            eid += 1
            rows.append({
                "event_id": f"EV{eid:09d}", "msisdn": c.msisdn, "event_type": et,
                "event_ts": ts.isoformat(),
                "volume_mb": round(rng.expovariate(1 / 350), 2) if "DATA" in et else 0.0,
                "duration_s": rng.randint(5, 1800) if et == "VOICE" else 0,
                "cell_id": f"CELL-{rng.randint(1, 400):04d}",
            })
    rows.sort(key=lambda r: r["event_ts"])
    # At-least-once delivery: ~2% duplicates; plus a few late events appended to the last batch.
    dups = rng.sample(rows, k=len(rows) // 50)
    late = [r for r in rng.sample(rows, k=25)]
    size = len(rows) // batches + 1
    for b in range(batches):
        chunk = rows[b * size:(b + 1) * size]
        chunk += [d for d in dups if chunk and chunk[0]["event_ts"] <= d["event_ts"] <= chunk[-1]["event_ts"]]
        if b == batches - 1:
            chunk += late
        if b == 2:  # contract violations: unknown event type, negative volume
            chunk += [{**chunk[0], "event_id": "EVBAD0001", "event_type": "UNKNOWN"},
                      {**chunk[1], "event_id": "EVBAD0002", "volume_mb": -5.0}]
        _write_jsonl(p.landing / "usage_stream" / f"usage_{b:04d}.jsonl", chunk)
    return len(rows)


# ---------------------------------------------------------------- APIs (batch incremental)
def gen_api_sources(rng: random.Random, customers: list[Customer], p: Paths) -> int:
    plans = [{"plan_code": pc, "plan_name": nm, "monthly_fee_sgd": fee, "data_allowance_gb": gb,
              "is_5g": g5, "updated_at": (EPOCH - timedelta(days=200)).isoformat()}
             for pc, nm, fee, gb, g5 in PLANS]
    # Price change later in the window -> exercises the incremental cursor.
    plans.append({**plans[0], "monthly_fee_sgd": 16.0,
                  "updated_at": (EPOCH + timedelta(days=60)).isoformat()})
    _write_api_pages(p.landing / "api" / "plans", plans, page_size=3)

    tickets = []
    tid = 0
    for c in customers:
        n = rng.choices([0, 1, 2, 3, 5], weights=[50, 25, 12, 8, 5])[0]
        if c.churn:
            n += rng.randint(1, 4)
        for _ in range(n):
            tid += 1
            opened = EPOCH + timedelta(days=rng.randint(0, 140), hours=rng.randint(0, 23))
            resolved = opened + timedelta(hours=rng.randint(1, 240)) if rng.random() < 0.85 else None
            tickets.append({
                "ticket_id": f"TCK{tid:07d}", "customer_id": c.customer_id,
                "category": rng.choice(["BILLING", "NETWORK", "DEVICE", "PLAN_CHANGE", "ROAMING"]),
                "channel": rng.choice(["APP", "CALL", "STORE", "CHAT"]),
                "opened_at": opened.isoformat(),
                "resolved_at": resolved.isoformat() if resolved else None,
                "csat": rng.randint(1, 3) if c.churn else rng.randint(3, 5),
                "updated_at": (resolved or opened).isoformat(),
            })
    tickets.sort(key=lambda t: t["updated_at"])
    _write_api_pages(p.landing / "api" / "tickets", tickets, page_size=500)
    return len(plans) + len(tickets)


def _write_api_pages(folder: Path, records: list[dict], page_size: int) -> None:
    folder.mkdir(parents=True, exist_ok=True)
    for i in range(0, len(records), page_size):
        page = {"page": i // page_size, "records": records[i:i + page_size]}
        (folder / f"page_{i // page_size:04d}.json").write_text(json.dumps(page))


def generate_all(p: Paths, n_customers: int = 2000, seed: int = 42) -> dict[str, int]:
    rng = random.Random(seed)
    customers = _customers(rng, n_customers)
    return {
        "crm_cdc_events": gen_crm_cdc(rng, customers, p),
        "billing_rows": gen_billing_files(rng, customers, p),
        "usage_events": gen_usage_stream(rng, customers, p),
        "api_records": gen_api_sources(rng, customers, p),
    }
