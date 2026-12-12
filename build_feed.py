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
SCHEMA_VERSION = 2
WINDOWS = {"7d": 7, "30d": 30, "90d": 90, "all": None}   # None = since launch
DEFAULT_WINDOW = "30d"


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


def r2(x):
    return round(x, 2)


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

    # 4. Active wallets: distinct addresses that sent or received a transfer,
    #    counted across all chains, inside Snowflake. Per day: the day itself, the
    #    trailing 7/30/90 days, and every wallet ever active up to that day.
    wallet_cte = f"""
        with a as (
          select distinct to_date(block_timestamp) as d, chain, chain || ':' || addr as w from (
            select block_timestamp, chain, from_address as addr
              from OZARK_CHAIN.OUSD.CURRENT_MOVEMENTS
              where movement_kind = 'transfer' and to_date(block_timestamp) <= '{cutoff}'
            union all
            select block_timestamp, chain, to_address
              from OZARK_CHAIN.OUSD.CURRENT_MOVEMENTS
              where movement_kind = 'transfer' and to_date(block_timestamp) <= '{cutoff}')
          where addr is not null)"""
    active = run_sql(wallet_cte + """,
        days as (select distinct to_date(hour_start) as d from OZARK_CHAIN.OUSD.CURRENT_HOLDER_HOURS
                 where to_date(hour_start) <= '""" + cutoff + """')
        select days.d as d,
          (select count(distinct w) from a where a.d = days.d) as a1,
          (select count(distinct w) from a where a.d between dateadd(day, -6, days.d) and days.d) as a7,
          (select count(distinct w) from a where a.d between dateadd(day, -29, days.d) and days.d) as a30,
          (select count(distinct w) from a where a.d between dateadd(day, -89, days.d) and days.d) as a90,
          (select count(distinct w) from a where a.d <= days.d) as a_all
        from days""")

    # 4b. The same daily counts, per chain.
    active_chain_daily = run_sql(wallet_cte + """,
        days as (select distinct to_date(hour_start) as d, chain from OZARK_CHAIN.OUSD.CURRENT_HOLDER_HOURS
                 where to_date(hour_start) <= '""" + cutoff + """')
        select days.d as d, days.chain as chain,
          (select count(distinct w) from a where a.chain = days.chain and a.d = days.d) as a1,
          (select count(distinct w) from a where a.chain = days.chain and a.d between dateadd(day, -6, days.d) and days.d) as a7,
          (select count(distinct w) from a where a.chain = days.chain and a.d between dateadd(day, -29, days.d) and days.d) as a30,
          (select count(distinct w) from a where a.chain = days.chain and a.d between dateadd(day, -89, days.d) and days.d) as a90,
          (select count(distinct w) from a where a.chain = days.chain and a.d <= days.d) as a_all
        from days""")

    # 5. Active wallets per chain for each window ending on the cutoff day.
    active_by_chain = run_sql(wallet_cte + f"""
        select chain,
          count(distinct iff(d > dateadd(day, -7, '{cutoff}'::date), w, null)) as a7,
          count(distinct iff(d > dateadd(day, -30, '{cutoff}'::date), w, null)) as a30,
          count(distinct iff(d > dateadd(day, -90, '{cutoff}'::date), w, null)) as a90,
          count(distinct w) as a_all
        from a group by chain""")

    # Assemble one row per day, every chain present.
    by_day = {}
    def day(d):
        return by_day.setdefault(epoch_day_to_iso(d), {
            "supply": dict.fromkeys(CHAINS, 0.0), "volume": dict.fromkeys(CHAINS, 0.0),
            "transfers": dict.fromkeys(CHAINS, 0),
            "a1": 0, "a7": 0, "a30": 0, "a90": 0, "a_all": 0,
            "ac": {k: dict.fromkeys(CHAINS, 0) for k in ("a1", "a7", "a30", "a90", "a_all")}})
    for r in supply:
        if r["chain"] in CHAINS:
            day(r["d"])["supply"][r["chain"]] = float(r["supply"])
    for r in transfers:
        if r["chain"] in CHAINS:
            x = day(r["d"]); x["volume"][r["chain"]] = float(r["volume"]); x["transfers"][r["chain"]] = int(r["n"])
    for r in active:
        x = day(r["d"])
        for k in ("a1", "a7", "a30", "a90", "a_all"):
            x[k] = int(r[k])
    for r in active_chain_daily:
        if r["chain"] in CHAINS:
            x = day(r["d"])
            for k in ("a1", "a7", "a30", "a90", "a_all"):
                x["ac"][k][r["chain"]] = int(r[k])

    dates = sorted(by_day)

    tot_supply = [sum(by_day[d]["supply"].values()) for d in dates]
    tot_volume = [sum(by_day[d]["volume"].values()) for d in dates]

    def velocity(end, n):
        """Volume over the window divided by average supply over the window."""
        start = 0 if n is None else end - n + 1
        if start < 0:
            return None
        avg_supply = sum(tot_supply[start:end + 1]) / (end - start + 1)
        return round(sum(tot_volume[start:end + 1]) / avg_supply, 3) if avg_supply > 0 else None

    cum = dict.fromkeys(CHAINS, 0.0)
    daily = []
    for i, d in enumerate(dates):
        x = by_day[d]
        for c in CHAINS:
            cum[c] += x["volume"][c]
        daily.append({
            "date": d,
            "supply": {c: r2(x["supply"][c]) for c in CHAINS},
            "supply_total": r2(tot_supply[i]),
            "volume": {c: r2(x["volume"][c]) for c in CHAINS},
            "volume_total": r2(tot_volume[i]),
            "cumulative_volume": {c: r2(cum[c]) for c in CHAINS},
            "cumulative_volume_total": r2(sum(cum.values())),
            "transfers": dict(x["transfers"]),
            "transfers_total": sum(x["transfers"].values()),
            "active_wallets": {"1d": x["a1"], "7d": x["a7"], "30d": x["a30"],
                               "90d": x["a90"], "all": x["a_all"]},
            "active_wallets_by_chain": {w: dict(x["ac"][k]) for w, k in
                                        (("1d", "a1"), ("7d", "a7"), ("30d", "a30"), ("90d", "a90"), ("all", "a_all"))},
            "velocity": {w: velocity(i, n) for w, n in WINDOWS.items() if w != "all"},
        })

    # Window summaries ending on the last day.
    last_i = len(dates) - 1
    chain_active = {r["chain"]: r for r in active_by_chain}
    windows = {}
    for w, n in WINDOWS.items():
        start = 0 if n is None else max(0, last_i - n + 1)
        span = dates[start:last_i + 1]
        prev_i = None if n is None else last_i - n          # day before the window
        supply_before = (tot_supply[prev_i] if prev_i is not None and prev_i >= 0 else 0.0)
        supply_before_by_chain = (by_day[dates[prev_i]]["supply"] if prev_i is not None and prev_i >= 0
                                  else dict.fromkeys(CHAINS, 0.0))
        key = {"7d": "a7", "30d": "a30", "90d": "a90", "all": "a_all"}[w]
        windows[w] = {
            "start": span[0],
            "end": span[-1],
            "days": len(span),
            "volume": r2(sum(tot_volume[start:last_i + 1])),
            "volume_by_chain": {c: r2(sum(by_day[d]["volume"][c] for d in span)) for c in CHAINS},
            "transfers": sum(sum(by_day[d]["transfers"].values()) for d in span),
            "transfers_by_chain": {c: sum(by_day[d]["transfers"][c] for d in span) for c in CHAINS},
            "active_wallets": by_day[dates[last_i]][key],
            "active_wallets_by_chain": {c: int(chain_active[c][key]) if c in chain_active else 0 for c in CHAINS},
            "velocity": velocity(last_i, n),
            "supply_change": r2(tot_supply[last_i] - supply_before),
            "supply_change_by_chain": {c: r2(by_day[dates[last_i]]["supply"][c] - supply_before_by_chain[c]) for c in CHAINS},
            # No percentage against pre-launch test balances (under 1M OUSD).
            "supply_change_pct": (round((tot_supply[last_i] / supply_before - 1) * 100, 2)
                                  if supply_before >= 1_000_000 else None),
        }

    last = daily[-1]
    feed = {
        "schema_version": SCHEMA_VERSION,
        "generated_at": dt.datetime.now(dt.timezone.utc).replace(microsecond=0).isoformat().replace("+00:00", "Z"),
        "data_through": last["date"],
        "units": {"amounts": "OUSD (1 OUSD = 1 USD)", "dates": "UTC calendar days"},
        "chains": CHAINS,
        "default_window": DEFAULT_WINDOW,
        "headline": {
            "total_ousd": last["supply_total"],
            "total_ousd_by_chain": last["supply"],
            "active_wallets": windows[DEFAULT_WINDOW]["active_wallets"],
            "total_volume_settled": last["cumulative_volume_total"],
            "velocity": windows[DEFAULT_WINDOW]["velocity"],
        },
        "windows": windows,
        "daily": daily,
        "definitions": {
            "supply": "OUSD in circulation on each chain at the end of the UTC day.",
            "volume": "Sum of OUSD transfers. Mints and burns are excluded.",
            "transfers": "Number of OUSD transfers. Mints and burns are excluded.",
            "active_wallets": "Distinct addresses that sent or received a transfer in the window, counted across all chains. 'all' counts every address active since launch.",
            "velocity": "Transfer volume over the window divided by average daily supply over the same window. The headline uses 30 days.",
            "windows": "7d, 30d and 90d are the trailing days ending on data_through; all runs from launch. supply_change compares data_through with the day before the window starts; supply_change_pct is null when that day held under 1M OUSD (pre-launch test balances).",
        },
    }
    with open(out_path, "w") as f:
        json.dump(feed, f, indent=1)
    print(f"wrote {out_path}: {len(daily)} days, {dates[0]} to {last['date']}")
    print(json.dumps(feed["headline"], indent=1))
    print(json.dumps({w: {k: v for k, v in s.items() if not k.endswith("by_chain")} for w, s in windows.items()}, indent=1))


if __name__ == "__main__":
    if len(sys.argv) != 2:
        raise SystemExit(__doc__)
    main(sys.argv[1])
