#!/usr/bin/env bash
# Crash test of range splits and checkpoints in EloqSQL: can a checkpoint
# truncate the log past writes that were forwarded to a new range's core
# during a range split, before the split committed, when the new range lands
# on the SAME node group as the old range (on a different core)?
#
# There the node owns the splitting range, so the checkpoint's data sync takes
# the owner branch, while the rule "the new range is on this node group, so do
# not truncate" lives only in the non-owner branch. A checkpoint round that
# starts during the split waits behind it (the split holds the range's
# data-sync slot), flushes only the shrunk old range, and truncates the log to
# its checkpoint timestamp. Forwarded writes on the new range's core, with a
# commit timestamp between the split's data-sync timestamp and that checkpoint
# timestamp, may not be in the data store yet.
#
# Setup (see split_crash.conf.example): one EloqSQL node, so every split's new
# range stays on it (and usually on another core), one log replica, 16 MB
# ranges, a checkpoint every second.
#
# Each iteration: THREADS writers insert sequential ids (split_writer.py), so
# the table's last range keeps splitting and new rows land in the newest
# range; split_holder.py keeps a transaction that read the last range open for
# HOLD_S seconds at a time, so splits last seconds and checkpoint rounds can
# start inside one. A watcher on the node follows the server's error log and
# kill -9s the server at the target moment (MODE below). Then the server
# restarts (log replay) and split_verify.py looks up every acknowledged id by
# primary key and through the secondary index. Stops at the first missing id.
#
# MODE=truncate (default): a checkpoint round BEGINS during a same-node split,
#   the split succeeds, and the kill comes at the first log truncation after
#   it, the earliest point at which forwarded writes could be lost.
# MODE=midsplit: kill KILL_DELAY_S (1) s after a same-node split entered its
#   commit acquire-all, i.e. after its prepare log fixed the commit timestamp
#   and writes to the new range are being forwarded, before the commit log.
#
# Usage: [CONF=split_crash.conf] [MODE=truncate|midsplit] [ITER=8] ./split_crash_test.sh
# Ends with SPLIT_CRASH_PASS <iterations> or SPLIT_CRASH_FAIL <why>, followed
# by the results directory.
set -uo pipefail
HERE=$(cd "$(dirname "$0")" && pwd); cd "$HERE" || exit 2
CONF=${CONF:-$HERE/split_crash.conf}
[ -f "$CONF" ] || { echo "no config $CONF: copy split_crash.conf.example and edit it"; exit 2; }
# shellcheck source=split_crash.conf.example
. "$CONF"
read -r -a S <<<"${SSH_OPTS:-}"
# The Python scripts take the login from the environment, not the command line.
export SQL_HOST SQL_PORT SQL_USER SQL_PASSWORD
ITER=${ITER:-8}; THREADS=${THREADS:-16}; WATCH_S=${WATCH_S:-300}
# The holder keeps a transaction that read the last range open HOLD_S (7) s,
# then pauses GAP_S (1) s, so splits outlast the >= 5 s spacing of checkpoint
# rounds.
HOLD_S=${HOLD_S:-7}; GAP_S=${GAP_S:-1}
MODE=${MODE:-truncate}; KILL_DELAY_S=${KILL_DELAY_S:-1}
case $MODE in truncate | midsplit) ;; *) echo "MODE must be truncate or midsplit"; exit 2 ;; esac
OUT=$HERE/results/split-crash-$MODE-$(date +%Y%m%d-%H%M%S)
mkdir -p "$OUT"
rsh() { local h=$1; shift; ssh "${S[@]}" "$h" "$@"; }
fail() { echo "SPLIT_CRASH_FAIL $* $OUT"; exit 1; }

# 1. Fresh single-node cluster.
cluster_fresh > "$OUT/fresh.txt" 2>&1 || { tail -15 "$OUT/fresh.txt"; fail "cluster_fresh"; }

# 2. Schema.
python3 -I - <<'PY' || fail "schema"
import os
import mysql.connector
conn = mysql.connector.connect(
    host=os.environ["SQL_HOST"], port=int(os.environ["SQL_PORT"]),
    user=os.environ.get("SQL_USER", "root"),
    password=os.environ.get("SQL_PASSWORD", ""), autocommit=True)
cur = conn.cursor()
cur.execute("DROP DATABASE IF EXISTS splittest")
cur.execute("CREATE DATABASE splittest")
cur.execute("CREATE TABLE splittest.t (id BIGINT NOT NULL PRIMARY KEY, "
            "k BIGINT, pad CHAR(200), KEY(k)) ENGINE=ELOQ")
PY

# The watchers run on the node and read the error log from its current end.
# Arguments: $1 timeout (s), $2 error log, $3 server process, $4 kill delay.
# They print the lines they act on, KILLED_<time> after the kill, and
# WATCH_END. tail is stopped as soon as awk exits, so a quiet log after the
# kill does not keep the watcher alive until the timeout.
#
# truncate: a same-node split of range R is in progress (its upload line with
# new_range_owner:0 was seen, its success line not yet); a checkpoint round
# BEGINS during it, so its data sync of R queues behind the split; R's split
# succeeds; that round then finishes. That round fails on a range version
# mismatch (a result code, no truncation), so the first truncation after the
# split comes from a later round: kill at that "succeeded with timestamp"
# line. A truncation that lands while another same-node split is in flight is
# skipped: that is MODE=midsplit.
read -r -d '' WATCH_TRUNCATE <<'EOF'
exec 3< <(exec timeout "$1" tail -n 0 -F "$2"); tp=$!
awk -v proc="$3" '
  function inflight(   r) { for (r in pend) return 1; return 0 }
  /Begin upload new range slices and records to future owner/ && /new_range_owner:0/ {
    if (match($0, /future owner, range#[0-9]+/)) { r = substr($0, RSTART + 20, RLENGTH - 20); pend[r] = 1; print; fflush() }
    next }
  /Begin checkpoint of node group #0 with timestamp: / {
    if (inflight() && match($0, /timestamp: [0-9]+/)) { cand[substr($0, RSTART + 11, RLENGTH - 11)] = 1; print; fflush() }
    next }
  /Split range on table/ && /succeeded/ {
    for (r in pend) if (index($0, "partition " r " succeeded")) { delete pend[r]; for (t in cand) armed = 1; print; fflush() }
    next }
  /Checkpoint of node group #0 finished with timestamp: .* result code/ {
    if (match($0, /timestamp: [0-9]+/) && (substr($0, RSTART + 11, RLENGTH - 11) in cand)) { failed = 1; print; fflush() }
    next }
  /Checkpoint of node group #0 succeeded with timestamp: / {
    if (match($0, /timestamp: [0-9]+/)) {
      t = substr($0, RSTART + 11, RLENGTH - 11)
      if (armed && failed && !(t in cand) && !inflight()) { print; fflush(); system("pkill -9 -x " proc "; date +KILLED_%T.%N"); exit }
      delete cand[t] }
    next }
' <&3
kill "$tp" 2>/dev/null
echo WATCH_END
EOF

read -r -d '' WATCH_MIDSPLIT <<'EOF'
exec 3< <(exec timeout "$1" tail -n 0 -F "$2"); tp=$!
awk -v proc="$3" -v delay="$4" '
  /Begin upload new range slices and records to future owner/ && /new_range_owner:0/ {
    if (match($0, /future owner, range#[0-9]+/)) { r = substr($0, RSTART + 20, RLENGTH - 20); pend[r] = 1; print; fflush() }
    next }
  /Split Flush transaction (write prepare log|commit acqurie all), range id / {
    if (match($0, /range id [0-9]+/)) {
      r = substr($0, RSTART + 9, RLENGTH - 9); print; fflush()
      if ((r in pend) && /commit acqurie all/) { system("sleep " delay "; pkill -9 -x " proc "; date +KILLED_%T.%N"); exit } }
    next }
' <&3
kill "$tp" 2>/dev/null
echo WATCH_END
EOF
WATCH=$WATCH_TRUNCATE
[ "$MODE" = midsplit ] && WATCH=$WATCH_MIDSPLIT

next=1
for it in $(seq 1 "$ITER"); do
  D=$OUT/it$it; mkdir -p "$D"
  L0=$(rsh "$SQL_NODE" "grep -c '' $SERVER_ERR_LOG" < /dev/null)
  rsh "$SQL_NODE" "bash -s $WATCH_S $SERVER_ERR_LOG $SERVER_PROC $KILL_DELAY_S" <<<"$WATCH" > "$D/watch.txt" 2>&1 &
  WPID=$!
  sleep 2
  python3 -I split_writer.py "$SQL_HOST" "$SQL_PORT" "$THREADS" "$next" "$D" > "$D/writer.txt" 2>&1 &
  CPID=$!
  sleep 3
  python3 -I split_holder.py "$SQL_HOST" "$SQL_PORT" "$HOLD_S" "$GAP_S" > "$D/holder.txt" 2>&1 &
  HPID=$!
  wait "$WPID"
  if ! grep -q '^KILLED_' "$D/watch.txt"; then
    kill "$CPID" "$HPID" 2>/dev/null; wait "$CPID" "$HPID" 2>/dev/null
    echo "iteration $it: no target sequence within ${WATCH_S}s; $(cat "$D"/acked.* 2>/dev/null | wc -l) rows"
    fail "iteration $it: the watcher saw no target sequence"
  fi
  for i in $(seq 1 60); do kill -0 "$CPID" 2>/dev/null || break; sleep 1; done
  kill "$CPID" "$HPID" 2>/dev/null; wait "$CPID" "$HPID" 2>/dev/null
  n=$(cat "$D"/acked.* | wc -l); mx=$(cat "$D"/acked.* | sort -n | tail -1)
  echo "iteration $it: $(grep -c 'Begin upload' "$D/watch.txt") same-node split(s) watched, $(grep '^KILLED_' "$D/watch.txt"), $n acknowledged ids up to $mx"
  rsh "$SQL_NODE" "tail -n +$L0 $SERVER_ERR_LOG | grep -aE 'Splitting table|Begin upload|Split range on table|Split Flush transaction (write prepare log|commit acqurie all|write commit log|kickout|post all)|Checkpoint of node group|Unable to truncate'" < /dev/null > "$D/events.txt"
  cluster_stop > "$D/stop.txt" 2>&1
  cluster_start > "$D/start.txt" 2>&1 || { tail -15 "$D/start.txt"; fail "iteration $it: cluster_start"; }
  python3 -I split_verify.py "$SQL_HOST" "$SQL_PORT" "$D" > "$D/verify.txt" 2>&1
  cat "$D/verify.txt"
  grep -q '^RESULT ok' "$D/verify.txt" || fail "iteration $it: acknowledged rows missing after recovery"
  next=$((mx + THREADS + 1))
done
echo "SPLIT_CRASH_PASS $ITER $OUT"
