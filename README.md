# OUSD dashboard data

Public daily data feed for the OUSD network dashboard on the Open Standard website.

**Feed:** `ousd-dashboard.json`, updated once a day at about 12:00 UTC. It covers every UTC day since launch, through the last day that is complete on every chain.

Load it from:

```
https://raw.githubusercontent.com/nosleepjon/ousd-data/main/ousd-dashboard.json
```

## What's in it

- `headline`: total OUSD in circulation (total and by chain), active wallets, total volume settled and velocity. Active wallets and velocity use the default window, 30 days.
- `windows`: one summary each for `7d`, `30d`, `90d` and `all` (since launch): volume, transfers, active wallets, velocity and supply change, each in total and by chain.
- `daily`: one entry per UTC day with supply, volume, cumulative volume and transfers (each by chain), active wallets (1, 7, 30, 90 days and all-time, in total and by chain) and velocity (7, 30 and 90 days).
- `definitions`: how each metric is calculated.

Chains: Base, Ethereum, Solana and Tempo. Amounts are in OUSD (1 OUSD = 1 USD). Totals only; the feed holds no wallet addresses.

## How it's made

`build_feed.py` runs read-only queries against Open Standard's on-chain data in Snowflake and writes the file. A scheduled job runs it daily and commits the result. This is a temporary setup until engineering replaces it.
