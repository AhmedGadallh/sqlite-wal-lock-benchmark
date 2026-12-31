#!/usr/bin/env python3
"""Commit latency by synchronous level in WAL mode (durability trade-off measurement)."""
import json, os, sqlite3, tempfile, time
res={}
for sync in ("FULL","NORMAL"):
    db=os.path.join(tempfile.mkdtemp(),"d.db")
    c=sqlite3.connect(db,isolation_level=None)
    c.execute("PRAGMA journal_mode=WAL"); c.execute(f"PRAGMA synchronous={sync}")
    c.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT)")
    eff=c.execute("PRAGMA synchronous").fetchone()[0]
    lat=[]
    for i in range(500):
        t0=time.perf_counter()
        c.execute("BEGIN IMMEDIATE"); c.execute("INSERT INTO t(v) VALUES(?)",("x"*128,)); c.execute("COMMIT")
        lat.append((time.perf_counter()-t0)*1000)
    lat.sort()
    res[sync]=dict(effective_pragma=eff, p50_ms=round(lat[250],3), p95_ms=round(lat[475],3),
                   max_ms=round(lat[-1],3), mean_ms=round(sum(lat)/len(lat),3))
    c.close()
import os
# calibration: cost of a real fsync on this host's filesystem
cal=os.path.join(tempfile.mkdtemp(),"cal.bin"); lat=[]
with open(cal,"wb") as f:
    for i in range(200):
        f.write(b"z"*4096); f.flush()
        t0=time.perf_counter(); os.fsync(f.fileno()); lat.append((time.perf_counter()-t0)*1000)
lat.sort()
res["fsync_calibration"]=dict(p50_ms=round(lat[100],4), p95_ms=round(lat[190],4), note="os.fsync on a 4KB write, 200 samples")
print(json.dumps(res,indent=1))
