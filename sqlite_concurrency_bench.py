#!/usr/bin/env python3
"""Vertex Frontier Track A benchmark: SQLite writer contention modes.
Pure stdlib. Each writer connection runs its own transactions against one DB file.
Usage: python3 sqlite_concurrency_bench.py <mode> [--writers N] [--txns N] [--timeout MS] [--journal wal|delete] [--sync FULL|NORMAL]
"""
import argparse, json, os, sqlite3, sys, tempfile, threading, time, multiprocessing as mp

DDL = "CREATE TABLE IF NOT EXISTS events (id INTEGER PRIMARY KEY, writer INTEGER, seq INTEGER, ts REAL, payload TEXT)"

def connect(db, timeout_ms, journal, sync):
    con = sqlite3.connect(db, timeout=timeout_ms/1000.0, isolation_level=None)
    con.execute(f"PRAGMA journal_mode={journal}")
    con.execute(f"PRAGMA synchronous={sync}")
    con.execute(f"PRAGMA busy_timeout={timeout_ms}")
    return con

def writer(db, wid, txns, mode, timeout_ms, journal, sync, results, idx):
    con = connect(db, timeout_ms, journal, sync)
    busy = other = 0
    t0 = time.perf_counter()
    for i in range(txns):
        try:
            if mode.startswith("immediate"):
                con.execute("BEGIN IMMEDIATE")
            else:
                con.execute("BEGIN")            # deferred: no lock until first statement
            if mode in ("deferred_upgrade", "immediate_upgrade"):
                con.execute("SELECT count(*) FROM events WHERE writer=?", (wid,))  # read first -> read lock
            con.execute("INSERT INTO events(writer,seq,ts,payload) VALUES(?,?,?,?)",
                        (wid, i, time.time(), "x"*64))
            con.execute("COMMIT")
        except sqlite3.OperationalError as e:
            msg = str(e)
            try: con.execute("ROLLBACK")
            except Exception: pass
            if "locked" in msg or "busy" in msg: busy += 1
            else: other += 1
    results[idx] = dict(writer=wid, busy=busy, other=other, elapsed=time.perf_counter()-t0)

def _mp_writer(args):
    db, wid, txns, mode, timeout_ms, journal, sync, q = args
    res = {}
    writer(db, wid, txns, mode, timeout_ms, journal, sync, res, 0)
    q.put(res[0])

def run_threads(db, writers, txns, mode, timeout_ms, journal, sync):
    results = [None]*writers
    th = [threading.Thread(target=writer, args=(db,i,txns,mode,timeout_ms,journal,sync,results,i)) for i in range(writers)]
    t0=time.perf_counter()
    for t in th: t.start()
    for t in th: t.join()
    return results, time.perf_counter()-t0

def run_processes(db, writers, txns, mode, timeout_ms, journal, sync):
    q = mp.Queue()
    ps=[mp.Process(target=_mp_writer,args=((db,i,txns,mode,timeout_ms,journal,sync,q),)) for i in range(writers)]
    t0=time.perf_counter()
    for p in ps: p.start()
    for p in ps: p.join()
    res=[q.get() for _ in range(writers)]
    return res, time.perf_counter()-t0

def run_single_writer(db, writers, txns, timeout_ms, journal, sync):
    """One writer connection; producers hand work to it through a queue."""
    import queue as Q
    work=Q.Queue(maxsize=1000); stop=object(); stats={"ok":0,"busy":0,"other":0}
    def consume():
        con=connect(db,timeout_ms,journal,sync)
        while True:
            item=work.get()
            if item is stop: break
            try:
                con.execute("BEGIN IMMEDIATE")
                con.execute("INSERT INTO events(writer,seq,ts,payload) VALUES(?,?,?,?)",item)
                con.execute("COMMIT"); stats["ok"]+=1
            except sqlite3.OperationalError as e:
                try: con.execute("ROLLBACK")
                except Exception: pass
                stats["busy" if "locked" in str(e) else "other"]+=1
    th=threading.Thread(target=consume); t0=time.perf_counter(); th.start()
    def produce(wid):
        for i in range(txns): work.put((wid,i,time.time(),"x"*64))
    prods=[threading.Thread(target=produce,args=(w,)) for w in range(writers)]
    for p in prods: p.start()
    for p in prods: p.join()
    work.put(stop); th.join()
    return stats, time.perf_counter()-t0

def commit_latency(db, n, timeout_ms, journal, sync):
    con=connect(db,timeout_ms,journal,sync); lat=[]
    for i in range(n):
        t0=time.perf_counter()
        con.execute("BEGIN IMMEDIATE"); con.execute("INSERT INTO events(writer,seq,ts,payload) VALUES(-1,?,?,?)",(i,time.time(),"y"*64)); con.execute("COMMIT")
        lat.append((time.perf_counter()-t0)*1000)
    lat.sort(); return dict(n=n, p50_ms=round(lat[len(lat)//2],3), p95_ms=round(lat[int(len(lat)*0.95)],3), max_ms=round(lat[-1],3), total_ms=round(sum(lat),1))

def main():
    ap=argparse.ArgumentParser()
    ap.add_argument("mode"); ap.add_argument("--writers",type=int,default=8); ap.add_argument("--txns",type=int,default=200)
    ap.add_argument("--timeout",type=int,default=5000); ap.add_argument("--journal",default="wal"); ap.add_argument("--sync",default="NORMAL")
    ap.add_argument("--proc",action="store_true"); ap.add_argument("--serial",action="store_true"); ap.add_argument("--latency",action="store_true")
    a=ap.parse_args()
    d=tempfile.mkdtemp(); db=os.path.join(d,"bench.db")
    con=sqlite3.connect(db); con.execute(DDL); con.execute("PRAGMA journal_mode=%s"%a.journal); con.commit()
    # confirm effective pragmas
    chk=connect(db,a.timeout,a.journal,a.sync)
    eff=dict(journal_mode=chk.execute("PRAGMA journal_mode").fetchone()[0],
             busy_timeout=chk.execute("PRAGMA busy_timeout").fetchone()[0],
             synchronous=chk.execute("PRAGMA synchronous").fetchone()[0]); chk.close()
    out=dict(mode=a.mode, writers=a.writers, txns_per_writer=a.txns, requested_timeout_ms=a.timeout,
             journal=a.journal, sync=a.sync, effective=eff)
    if a.latency:
        out["latency"]=commit_latency(db, a.txns, a.timeout, a.journal, a.sync)
    elif a.serial:
        stats,el=run_single_writer(db,a.writers,a.txns,a.timeout,a.journal,a.sync)
        out.update(stats); out["wall_s"]=round(el,3); out["txn_per_s"]=round(stats["ok"]/el,1)
    else:
        fn = run_processes if a.proc else run_threads
        res,el=fn(db,a.writers,a.txns,a.mode,a.timeout,a.journal,a.sync)
        busy=sum(r["busy"] for r in res); other=sum(r["other"] for r in res); ok=a.writers*a.txns-busy-other
        out.update(busy_errors=busy, other_errors=other, ok=ok, wall_s=round(el,3), txn_per_s=round(ok/el,1),
                   per_writer_busy=[r["busy"] for r in res])
    print(json.dumps(out))
if __name__=="__main__": main()
