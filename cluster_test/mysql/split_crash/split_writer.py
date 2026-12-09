#!/usr/bin/env python3
"""Sequential-id insert writer for the split crash test.

split_crash_test.sh starts it. THREADS connections insert rows
id = START + t + i * THREADS into splittest.t (autocommit, one row per
statement), so the table's last range keeps growing and splitting while new
rows keep landing in the newest range. Every id is appended to STATE/acked.<t>
only after its INSERT returned OK: those rows are acknowledged and must
survive a crash. STATE/ackts.<t> gets "id unix_time" for the same ids, so lost
rows can be placed against server timestamps (split_lossmap.py). A thread
exits at its first error (the server was killed).

The login comes from SQL_USER and SQL_PASSWORD in the environment.

Usage: python3 -I split_writer.py HOST PORT THREADS START STATE
"""
import os
import sys
import threading
import time

import mysql.connector

host, port, threads, start, state = (sys.argv[1], int(sys.argv[2]),
                                     int(sys.argv[3]), int(sys.argv[4]),
                                     sys.argv[5])
PAD = "x" * 200


def connect():
    """Open an autocommit connection to the splittest database.

    @return the connection.
    """
    return mysql.connector.connect(
        host=host, port=port, user=os.environ.get("SQL_USER", "root"),
        password=os.environ.get("SQL_PASSWORD", ""), database="splittest",
        autocommit=True, connection_timeout=10)


def writer(t):
    """Insert this thread's id stripe until the first error.

    @param t thread index; its ids are START + t + i * THREADS.
    """
    conn = connect()
    cur = conn.cursor()
    i = 0
    with open(f"{state}/acked.{t}", "a", buffering=1) as acked, \
            open(f"{state}/ackts.{t}", "a", buffering=1) as ackts:
        while True:
            rid = start + t + i * threads
            try:
                cur.execute("INSERT INTO t (id, k, pad) VALUES (%s, %s, %s)",
                            (rid, rid, PAD))
            except Exception as e:  # server killed or connection lost
                print(f"writer {t}: stopped at id {rid}: {e}", flush=True)
                return
            now = time.time()
            acked.write(f"{rid}\n")
            ackts.write(f"{rid} {now:.6f}\n")
            i += 1


ts = [threading.Thread(target=writer, args=(t,)) for t in range(threads)]
for th in ts:
    th.start()
for th in ts:
    th.join()
print("WRITERS_DONE", flush=True)
