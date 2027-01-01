**Article:** [SQLite "database is locked" in WAL Mode: What Actually Fixes It](https://vertexfrontier.com/sqlite-database-is-locked-wal-mode/)
The scripts, the copy-paste tests and the raw logs in this repository are what produced the numbers in it.
# SQLite WAL writer contention benchmark

Scripts and raw logs behind the Vertex Frontier article "SQLite `database is locked` in WAL Mode: What Actually Fixes It" (https://vertexfrontier.com/).

The question: after switching SQLite to WAL mode, `SQLITE_BUSY` / `database is locked` still appears under concurrent writers. Three fixes circulate: raise `busy_timeout`, start writing transactions with `BEGIN IMMEDIATE`, or serialize writes through one connection. These scripts measure all three.

Everything is Python standard library. No packages, no network.

## Machine and versions

```
kernel   Linux 7.3.4 x86_64
cpu      1 vCPU
ram      2,040,784 kB
disk     ext4
python   3.10.12 (Ubuntu 22.04 LTS, python3.10 3.10.12-1~22.04.18)
sqlite   libsqlite3 3.37.2 (Ubuntu 22.04 LTS, sqlite3 3.37.2-2ubuntu0.8)
```

One core, so throughput figures are directional. The failure counts are the result; the tx/s column is a hint.

## Scripts

| File | What it does |
|---|---|
| `sqlite_concurrency_bench.py` | The main suite. N writer connections x M transactions against one WAL database, in five transaction shapes, plus a single-writer variant and a multi-process variant. Prints one JSON line per run. |
| `upgrade_vs_immediate.py` | Five two-connection probes: the deferred read-then-write upgrade against a 5 s timeout (P1), `BEGIN IMMEDIATE` protecting the writer while a zero-timeout peer is refused (P2), the same peer waiting and succeeding (P3), a writer committing with an open reader in WAL and in DELETE mode (P4), four readers against 2000 writes (P5). |
| `sync_durability.py` | 500 commits at `synchronous=FULL`, 500 at `NORMAL`, plus a 200-sample `os.fsync` calibration on the same filesystem so the commit numbers can be interpreted. |

Run them from any directory; each creates its own temporary database:

```
python3 sqlite_concurrency_bench.py deferred --writers 8 --txns 200 --timeout 0
python3 sqlite_concurrency_bench.py deferred_upgrade --writers 8 --txns 200 --timeout 5000
python3 sqlite_concurrency_bench.py immediate --writers 8 --txns 200 --timeout 5000
python3 sqlite_concurrency_bench.py serial --serial --writers 8 --txns 200 --timeout 5000
python3 sqlite_concurrency_bench.py deferred --proc --writers 8 --txns 200 --timeout 5000
python3 upgrade_vs_immediate.py
python3 sync_durability.py
```

## Copy-paste test files

These are the code blocks that appear in the article, extracted verbatim so you can run exactly what was printed.

| File | What it is |
|---|---|
| `block1.py` | Pragma baseline plus a `mark_exported()` function that opens with `BEGIN IMMEDIATE`. Needs an `events` table; the article says so. |
| `block2.py` | Single writer connection fed by a queue. Expects the caller to enqueue items and a `None` sentinel. |
| `block3.py` | The verification probe: a deferred read transaction, another writer committing, then the upgrade attempt. Prints how long the failed statement waited. |
| `run-output.log` | What each of those three printed when run here. |

## Logs

| File | What it is |
|---|---|
| `raw-benchmark.log` | Full suite, run B. The canonical run: every run 1-11 including the probes and the durability measurement. |
| `raw-benchmark-run1-superseded.log` | Full suite, run A. Kept on purpose: it is the first run, and its two-connection probes (P3, P4) had a defect that run B fixed. Its runs 1-9 are valid and are the second data point in the article's table. |
| `verification-output.log` | Python `sqlite3` default checks plus Tier A document excerpts. |
| `verification-output-run1-superseded.log` | Superseded: checks 3 and 4 shared one database and left an open transaction, which invalidated a later check. |
| `verification-output-run2-superseded.log` | Superseded: the probe database was not in WAL mode, so the upgrade test measured the wrong journal mode. |

Nothing in the logs has been edited after capture. The two "superseded" logs and the "run1-superseded" benchmark log are kept so the defect and its correction stay visible instead of being cleaned away. That is why the same test appears twice with different numbers: the failure counts move between runs because eight threads share one core, while the pattern does not.

## Reading the results

With no timeout, 1205 of 1600 transactions failed in run A and 689 in run B. With a 5 s timeout and the write first, zero failed. With the same 5 s timeout but a `SELECT` before the write, 882 and 660 failed: SQLite refuses the promotion immediately and never consults the busy handler. With `BEGIN IMMEDIATE`, zero failed in both runs.
