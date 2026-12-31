import sqlite3, tempfile, os, time

db = os.path.join(tempfile.mkdtemp(), "probe.db")
setup = sqlite3.connect(db, isolation_level=None)
setup.execute("PRAGMA journal_mode=WAL")
setup.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT)")
setup.close()

a = sqlite3.connect(db, isolation_level=None); a.execute("PRAGMA busy_timeout=5000")
b = sqlite3.connect(db, isolation_level=None); b.execute("PRAGMA busy_timeout=5000")

a.execute("BEGIN"); a.execute("SELECT count(*) FROM t").fetchone()   # reader
b.execute("BEGIN IMMEDIATE"); b.execute("INSERT INTO t(v) VALUES('x')"); b.execute("COMMIT")

t0 = time.perf_counter()
try:
    a.execute("INSERT INTO t(v) VALUES('y')"); a.execute("COMMIT")
    print("committed")
except sqlite3.OperationalError as e:
    print(f"{e} after {(time.perf_counter()-t0)*1000:.2f} ms")
