#!/usr/bin/env python3
"""Checks that every acknowledged id survived a crash and recovery.

Reads STATE/acked.* (ids whose INSERT returned OK, written by
split_writer.py) and looks each one up in splittest.t twice: by primary key
and through the secondary index k (FORCE INDEX). Prints the counts, the first
missing ids, and RESULT ok|missing.

The login comes from SQL_USER and SQL_PASSWORD in the environment.

Usage: python3 -I split_verify.py HOST PORT STATE
"""
import glob
import os
import sys

import mysql.connector

host, port, state = sys.argv[1], int(sys.argv[2]), sys.argv[3]
acked = set()
for path in glob.glob(f"{state}/acked.*"):
    with open(path) as f:
        acked.update(int(line) for line in f if line.strip())

conn = mysql.connector.connect(
    host=host, port=port, user=os.environ.get("SQL_USER", "root"),
    password=os.environ.get("SQL_PASSWORD", ""), database="splittest",
    autocommit=True, connection_timeout=30)
cur = conn.cursor()


def present(sql_fmt, ids):
    """Return the ids among ``ids`` that a lookup query finds.

    @param sql_fmt query with one ``{}`` for the comma-separated id list.
    @param ids ids to look up.
    @return set of ids found.
    """
    found = set()
    ids = sorted(ids)
    for i in range(0, len(ids), 1000):
        chunk = ids[i:i + 1000]
        cur.execute(sql_fmt.format(",".join(map(str, chunk))))
        found.update(r[0] for r in cur.fetchall())
    return found


by_pk = present("SELECT id FROM t WHERE id IN ({})", acked)
by_idx = present("SELECT k FROM t FORCE INDEX(k) WHERE k IN ({})", acked)
miss_pk = sorted(acked - by_pk)
miss_idx = sorted(acked - by_idx)
cur.execute("SELECT COUNT(*), MAX(id) FROM t")
rows, max_id = cur.fetchone()
print(f"acked {len(acked)} (max {max(acked) if acked else 0}), table rows "
      f"{rows} (max id {max_id}); missing by primary key {len(miss_pk)}, "
      f"through index k {len(miss_idx)}")
if miss_pk:
    print("first missing by primary key:", miss_pk[:20])
if miss_idx:
    print("first missing through index k:", miss_idx[:20])
print("RESULT", "missing" if miss_pk or miss_idx else "ok")
