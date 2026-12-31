#!/usr/bin/env python3
"""Two-connection probes on one SQLite file (WAL unless stated).
P1 deferred upgrade: reader starts a deferred txn, another writer commits, then the
   reader tries to write -> is the 5s busy_timeout honoured?
P2 immediate protection: writer starts BEGIN IMMEDIATE, peer with timeout 0 tries to
   write -> peer gets BUSY, the protected writer's own INSERT still succeeds.
P3 immediate + waiting peer: same but peer has 5s timeout -> peer waits, then succeeds.
P4 open reader vs writer, WAL vs rollback journal.
P5 four readers running against 2000 writer transactions in WAL.
"""
import json, os, sqlite3, tempfile, threading, time

def setup(journal="wal"):
    db = os.path.join(tempfile.mkdtemp(), "probe.db")
    c = sqlite3.connect(db, isolation_level=None)
    c.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT)")
    c.execute(f"PRAGMA journal_mode={journal}")
    c.execute("PRAGMA synchronous=NORMAL")
    c.execute("INSERT INTO t(v) VALUES('seed')")
    c.close()
    return db

def conn(db, timeout_ms):
    c = sqlite3.connect(db, timeout=timeout_ms/1000.0, isolation_level=None)
    c.execute(f"PRAGMA busy_timeout={timeout_ms}")
    return c

def step(con, sql, t0):
    try:
        con.execute(sql)
        return dict(sql=sql, ok=True, at_ms=round((time.perf_counter()-t0)*1000, 2))
    except sqlite3.OperationalError as e:
        return dict(sql=sql, ok=False, error=str(e), at_ms=round((time.perf_counter()-t0)*1000, 2))

out = {}

# P1 deferred upgrade
db = setup(); a = conn(db, 5000); b = conn(db, 5000)
out["journal_mode"] = a.execute("PRAGMA journal_mode").fetchone()[0]
a.execute("BEGIN"); a.execute("SELECT count(*) FROM t").fetchone()
b.execute("BEGIN IMMEDIATE"); b.execute("INSERT INTO t(v) VALUES('other')"); b.execute("COMMIT")
t0 = time.perf_counter()
out["P1_deferred_upgrade"] = dict(busy_timeout_ms=5000, result=step(a, "INSERT INTO t(v) VALUES('mine')", t0))
a.close(); b.close()

# P2 immediate protection, peer timeout 0
db = setup(); a = conn(db, 5000); b = conn(db, 0)
a.execute("BEGIN IMMEDIATE"); a.execute("SELECT count(*) FROM t").fetchone()
t0 = time.perf_counter()
peer = step(b, "BEGIN IMMEDIATE", t0)
own1 = step(a, "INSERT INTO t(v) VALUES('mine')", t0)
own2 = step(a, "COMMIT", t0)
out["P2_immediate_protected"] = dict(peer_timeout_ms=0, peer=peer, own_insert=own1, own_commit=own2)
a.close(); b.close()

# P3 immediate with waiting peer (5s timeout)
db = setup(); a = conn(db, 5000)
a.execute("BEGIN IMMEDIATE"); a.execute("SELECT count(*) FROM t").fetchone()
res = {}
def peer_later():
    bb = conn(db, 5000)
    time.sleep(0.20)
    try:
        bb.execute("BEGIN IMMEDIATE"); bb.execute("INSERT INTO t(v) VALUES('peer')"); bb.execute("COMMIT")
        res["peer_ok"] = True
    except sqlite3.OperationalError as e:
        res["peer_error"] = str(e)
    bb.close()
th = threading.Thread(target=peer_later); t0 = time.perf_counter(); th.start()
a.execute("INSERT INTO t(v) VALUES('mine')"); a.execute("COMMIT")
th.join(); res["total_ms"] = round((time.perf_counter()-t0)*1000, 2)
out["P3_immediate_waiting_peer"] = res
a.close()

# P4 open reader vs writer: full write+commit while a read transaction is open
for journal in ("wal", "delete"):
    db = setup(journal); r = conn(db, 5000); w = conn(db, 0)
    mode = r.execute("PRAGMA journal_mode").fetchone()[0]
    r.execute("BEGIN"); r.execute("SELECT count(*) FROM t").fetchone()
    t0 = time.perf_counter()
    steps = [step(w, "BEGIN IMMEDIATE", t0), step(w, "INSERT INTO t(v) VALUES('w')", t0), step(w, "COMMIT", t0)]
    out[f"P4_writer_with_open_reader_{journal}"] = dict(journal_mode=mode, steps=steps)
    try: r.execute("COMMIT")
    except Exception: pass
    r.close(); w.close()

# P5 readers during writes (WAL)
db = setup(); stop = {"v": False}; counts = []
def reader():
    c = conn(db, 5000); n = 0
    while not stop["v"]:
        n += len(c.execute("SELECT * FROM t").fetchall())
    counts.append(n); c.close()
ths = [threading.Thread(target=reader) for _ in range(4)]
for t in ths: t.start()
w = conn(db, 5000); busy = 0; t0 = time.perf_counter()
for i in range(2000):
    try:
        w.execute("BEGIN IMMEDIATE"); w.execute("INSERT INTO t(v) VALUES(?)", ("x"*64,)); w.execute("COMMIT")
    except sqlite3.OperationalError:
        busy += 1
el = time.perf_counter()-t0; stop["v"] = True
for t in ths: t.join()
out["P5_wal_4_readers_2000_writes"] = dict(writer_busy_errors=busy, write_txn_per_s=round(2000/el, 1), reader_rows_per_thread=counts)
w.close()
print(json.dumps(out, indent=1))
