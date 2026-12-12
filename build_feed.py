#!/usr/bin/env python3
"""Build the public OUSD dashboard feed (ousd-dashboard.json) from Snowflake.

Stopgap feed for the website dashboard. Totals only: no wallet addresses or
organization names ever leave Snowflake, because every query aggregates there.

Source: OZARK_CHAIN.OUSD (Ozark pipeline) via the read-only OZARK_CLAUDE_TAG
identity on warehouse OZARK_CLAUDE_WH. The session proxy adds credentials.

Usage:  python3 build_feed.py <output.json>
"""
import datetime as dt
import json
import subprocess
import sys

ACCOUNT_URL = "https://akwuwjo-aj81767.snowflakecomputing.com/api/v2/statements"
WAREHOUSE = "OZARK_CLAUDE_WH"
CHAINS = ["base", "ethereum", "solana", "tempo"]
SCHEMA_VERSION = 1


def run_sql(sql):
    """Run one read-only statement and return a list of dict rows."""
    head = sql.lstrip().split(None, 1)[0].upper()
    if head not in ("SELECT", "WITH"):
        raise SystemExit("refusing non-SELECT statement")
    body = json.dumps({"statement": sql, "timeout": 300, "warehouse": WAREHOUSE})
    out = subprocess.run(
        ["curl", "-sS", "-X", "POST", ACCOUNT_URL,
         "-H", "Content-Type: application/json", "-H", "Accept: application/json",
         "-d", body],
        capture_output=True, text=True, check=True).stdout
    r = json.loads(out)
    if "data" not in r:
        raise SystemExit("Snowflake error: " + json.dumps(r)[:500])
    meta = r["resultSetMetaData"]
    if len(meta.get("partitionInfo", [])) > 1:
        raise SystemExit("result too large for one partition; add pagination")
    cols = [c["name"].lower() for c in meta["rowType"]]
    return [dict(zip(cols, row)) for row in r["data"]]


def epoch_day_to_iso(v):
    return (dt.date(1970, 1, 1) + dt.timedelta(days=int(float(v)))).isoformat()


def main(out_path):
    # 1. The last UTC day that is complete on every chain (pipeline lags a few hours).
    rows = run_sql("""
        select chain, max(hour_start) as max_hour
        from OZARK_CHAIN.OUSD.CURRENT_HOLDER_HOURS group by chain""")
    last_full = []
    for r in rows:
        max_hour = dt.datetime.fromtimestamp(float(r["max_hour"]), dt.timezone.utc)
        last_full.append((max_hour + dt.timedelta(hours=1)).date() - dt.timedelta(days=1))
    yesterday = dt.datetime.now(dt.timezone.utc).date() - dt.timedelta(days=1)
    cutoff = min(min(last_full), yesterday).isoformat()

    # 2. End-of-day supply per chain.
    supply = run_sql(f"""
        select to_date(hour_start) as d, chain,
               max_by(supply_atomic::number(38,0), hour_start) / 1e6 as supply
        from OZARK_CHAIN.OUSD.CURRENT_HOLDER_HOURS
        where to_date(hour_start) <= '{cutoff}'
        group by 1, 2""")

    # 3. Transfers per chain per day (mints and burns excluded).
    transfers = run_sql(f"""
        select to_date(block_timestamp) as d, chain,
               sum(amount_atomic::number(38,0)) / 1e6 as volume, count(*) as n
        from OZARK_CHAIN.OUSD.CURRENT_MOVEMENTS
        where movement_kind = 'transfer' and to_date(block_timestamp) <= '{cutoff}'
        group by 1, 2""")

    # 4. Active wallets: distinct addresses that sent or received, across all chains,
    #    for the day and the trailing 7 and 30 days. Counted inside Snowflake.
    active = run_sql(f"""
        with a as (
          select distinct to_date(block_timestamp) as d, chain || ':' || addr as w from (
            select block_timestamp, chain, from_address as addr
              from OZARK_CHAIN.OUSD.CURRENT_MOVEMENTS
              where movement_kind = 'transfer' and to_date(block_timestamp) <= '{cutoff}'
            union all
            select block_timestamp, chain, to_address
              from OZARK_CHAIN.OUSD.CURRENT_MOVEMENTS
              where movement_kind = 'transfer' and to_date(block_timestamp) <= '{cutoff}')
          where addr is not null),
        days as (select distinct d from a)
        select days.d as d,
          (select count(distinct w) from a where a.d = days.d) as a1,
          (select count(distinct w) from a where a.d between dateadd(day, -6, days.d) and days.d) as a7,
          (select count(distinct w) from a where a.d between dateadd(day, -29, days.d) and days.d) as a30
        from days""")

    # Assemble one row per day, every chain present.
    by_day = {}
    def day(d):
        return by_day.setdefault(epoch_day_to_iso(d), {
            "supply": dict.fromkeys(CHAINS, 0.0), "volume": dict.fromkeys(CHAINS, 0.0),
            "transfers": dict.fromkeys(CHAINS, 0), "a1": 0, "a7": 0, "a30": 0})
    for r in supply:
        if r["chain"] in CHAINS:
            day(r["d"])["supply"][r["chain"]] = float(r["supply"])
    for r in transfers:
        if r["chain"] in CHAINS:
            x = day(r["d"]); x["volume"][r["chain"]] = float(r["volume"]); x["transfers"][r["chain"]] = int(r["n"])
    for r in active:
        x = day(r["d"]); x["a1"], x["a7"], x["a30"] = int(r["a1"]), int(r["a7"]), int(r["a30"])

    dates = sorted(by_day)
    cum = dict.fromkeys(CHAINS, 0.0)
    daily, vol_hist = [], []
    for d in dates:
        x = by_day[d]
        for c in CHAINS:
            cum[c] += x["volume"][c]
        vol_hist.append(sum(x["volume"].values()))
        total_supply = sum(x["supply"].values())
        vol7 = sum(vol_hist[-7:])
        velocity = round(vol7 / total_supply, 3) if len(vol_hist) >= 7 and total_supply > 0 else None
        daily.append({
            "date": d,
            "supply": {c: round(x["supply"][c], 2) for c in CHAINS},
            "supply_total": round(total_supply, 2),
            "volume": {c: round(x["volume"][c], 2) for c in CHAINS},
            "cumulative_volume": {c: round(cum[c], 2) for c in CHAINS},
            "cumulative_volume_total": round(sum(cum.values()), 2),
            "transfers": dict(x["transfers"]),
            "transfers_total": sum(x["transfers"].values()),
            "active_wallets_1d": x["a1"],
            "active_wallets_7d": x["a7"],
            "active_wallets_30d": x["a30"],
            "velocity_7d": velocity,
        })

    last = daily[-1]
    feed = {
        "schema_version": SCHEMA_VERSION,
        "generated_at": dt.datetime.now(dt.timezone.utc).replace(microsecond=0).isoformat().replace("+00:00", "Z"),
        "data_through": last["date"],
        "units": {"amounts": "OUSD (1 OUSD = 1 USD)", "dates": "UTC calendar days"},
        "chains": CHAINS,
        "headline": {
            "total_ousd": last["supply_total"],
            "total_ousd_by_chain": last["supply"],
            "active_wallets_30d": last["active_wallets_30d"],
            "active_wallets_7d": last["active_wallets_7d"],
            "total_volume_settled": last["cumulative_volume_total"],
            "velocity_7d": last["velocity_7d"],
        },
        "daily": daily,
        "definitions": {
            "supply": "OUSD in circulation on each chain at the end of the UTC day.",
            "volume": "Sum of OUSD transfers. Mints and burns are excluded.",
            "transfers": "Number of OUSD transfers. Mints and burns are excluded.",
            "active_wallets": "Distinct addresses that sent or received a transfer in the window (1, 7 or 30 days), counted across all chains.",
            "velocity_7d": "Transfer volume over the last 7 days divided by supply at the end of the day.",
        },
    }
    with open(out_path, "w") as f:
        json.dump(feed, f, indent=1)
    print(f"wrote {out_path}: {len(daily)} days, {dates[0]} to {last['date']}")
    print(json.dumps(feed["headline"], indent=1))


if __name__ == "__main__":
    if len(sys.argv) != 2:
        raise SystemExit(__doc__)
    main(sys.argv[1])
