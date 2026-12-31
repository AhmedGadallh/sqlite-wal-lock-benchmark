import queue, threading, sqlite3

work = queue.Queue(maxsize=1000)

def writer_loop():
    con = sqlite3.connect("app.db", isolation_level=None, timeout=5.0)
    con.execute("PRAGMA journal_mode=WAL")
    con.execute("PRAGMA busy_timeout=5000")
    while True:
        item = work.get()
        if item is None:
            return
        con.execute("BEGIN IMMEDIATE")
        con.execute("INSERT INTO events(writer, seq, payload) VALUES(?,?,?)", item)
        con.execute("COMMIT")
