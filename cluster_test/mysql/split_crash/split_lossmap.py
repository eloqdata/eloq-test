#!/usr/bin/env python3
"""Places acknowledged-but-lost rows of a split crash test on the time axis.

A diagnosis aid for a failed iteration. Reads STATE/ackts.* ("id unix_time",
written by split_writer.py when the INSERT returned OK), looks the last 3000
ids of each writer thread up in splittest.t by primary key and through index
k, and prints per thread the last ack time, the earliest lost ack time and the
latest surviving ack time, then the overall cutoff. With CUT_US (a server
timestamp in microseconds, e.g. the split's commit timestamp from the
iteration's events.txt) it also counts the acks after it, so "the lost rows
are exactly those acknowledged after the split's commit timestamp" can be
checked directly.

The login comes from SQL_USER and SQL_PASSWORD in the environment.

Usage: python3 -I split_lossmap.py HOST PORT STATE [CUT_US]
"""
import glob
import os
import sys

import mysql.connector

host, port, state = sys.argv[1], int(sys.argv[2]), sys.argv[3]
cut = int(sys.argv[4]) / 1e6 if len(sys.argv) > 4 else None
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
        cur.execute(sql_fmt.format(",".join(map(str, ids[i:i + 1000]))))
        found.update(r[0] for r in cur.fetchall())
    return found


lost_ts, kept_ts, idx_lost = [], [], 0
for path in sorted(glob.glob(f"{state}/ackts.*"),
                   key=lambda p: int(p.rsplit(".", 1)[1])):
    rows = []
    with open(path) as f:
        for line in f:
            p = line.split()
            if len(p) == 2:
                rows.append((int(p[0]), float(p[1])))
    if not rows:
        continue
    tail = rows[-3000:]
    ids = [r for r, _ in tail]
    pk = present("SELECT id FROM t WHERE id IN ({})", ids)
    ix = present("SELECT k FROM t FORCE INDEX(k) WHERE k IN ({})", ids)
    idx_lost += len(set(ids) - ix)
    lost = [(r, t) for r, t in tail if r not in pk]
    kept = [(r, t) for r, t in tail if r in pk]
    lost_ts += [t for _, t in lost]
    kept_ts += [t for _, t in kept]
    th = path.rsplit(".", 1)[1]
    print(f"t{th:<2} acks {len(rows)} lost {len(lost)} "
          f"last_ack {rows[-1][1]:.3f} "
          f"first_lost {min((t for _, t in lost), default=0):.3f} "
          f"last_kept {max((t for _, t in kept), default=0):.3f}")
print(f"lost {len(lost_ts)}; earliest lost ack {min(lost_ts, default=0):.6f}; "
      f"latest kept ack {max(kept_ts, default=0):.6f}; "
      f"missing through index k {idx_lost}")
if cut is not None:
    after = sum(1 for t in lost_ts + kept_ts if t > cut)
    lost_after = sum(1 for t in lost_ts if t > cut)
    print(f"cut {cut:.6f}: acked after cut {after}, of them lost {lost_after}; "
          f"lost at or before cut {len(lost_ts) - lost_after}")
