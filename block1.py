import sqlite3

con = sqlite3.connect("app.db", isolation_level=None, timeout=5.0)
con.execute("PRAGMA journal_mode=WAL")
con.execute("PRAGMA busy_timeout=5000")

def mark_exported(batch_id):
    con.execute("BEGIN IMMEDIATE")          # takes the writer slot here
    try:
        rows = con.execute(
            "SELECT id FROM events WHERE batch=? AND exported=0", (batch_id,)
        ).fetchall()
        con.executemany("UPDATE events SET exported=1 WHERE id=?", rows)
        con.execute("COMMIT")
    except Exception:
        con.execute("ROLLBACK")
        raise
