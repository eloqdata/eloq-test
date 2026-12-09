#!/usr/bin/env python3
"""Range holder for the split crash test.

Keeps a transaction open that has read the last range of splittest.t, so a
range split of that range has to wait for it at its lock steps: the split then
lasts seconds instead of about 0.2 s, and a checkpoint round (rounds start at
least 5 s apart) can begin while it is in progress.

Loop: start a transaction; SELECT MAX(id) FROM t (reads the last range); hold
HOLD_S seconds; commit; pause GAP_S seconds so a waiting split can take its
lock. Runs until the server goes away. Prints one line per hold.

The login comes from SQL_USER and SQL_PASSWORD in the environment.

Usage: python3 -I split_holder.py HOST PORT HOLD_S GAP_S
"""
import os
import sys
import time

import mysql.connector

host, port, hold_s, gap_s = (sys.argv[1], int(sys.argv[2]),
                             float(sys.argv[3]), float(sys.argv[4]))
conn = mysql.connector.connect(
    host=host, port=port, user=os.environ.get("SQL_USER", "root"),
    password=os.environ.get("SQL_PASSWORD", ""), database="splittest",
    autocommit=False, connection_timeout=10)
cur = conn.cursor()
n = 0
while True:
    try:
        conn.start_transaction()
        cur.execute("SELECT MAX(id) FROM t")
        tail = cur.fetchone()[0]
        time.sleep(hold_s)
        conn.commit()
    except Exception as e:  # server killed or connection lost
        print(f"holder: stopped after {n} holds: {e}", flush=True)
        break
    n += 1
    print(f"hold {n}: last id {tail} held {hold_s}s", flush=True)
    time.sleep(gap_s)
