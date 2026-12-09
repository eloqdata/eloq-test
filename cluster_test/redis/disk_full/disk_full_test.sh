#!/usr/bin/env bash
# Full-disk test of the EloqKV log service. While crash_writer.py records every
# acknowledged SET, a ballast file fills the filesystem that holds the log
# service's data on the target log nodes, leaving MARGIN_MB free; the writes
# use up the rest. The rule under test: once the log cannot store more, writes
# must stop (fail or wait), never be acknowledged without being stored.
#
# Modes (the filesystem to fill):
#   raft   the one holding the raft log (RAFT_DIR)
#   state  the one holding the local RocksDB log state (LOG_STATE_DIR), the
#          case where RocksDB, not braft, runs out of space first. Identical
#          to raft when both directories share a filesystem.
# TARGET picks the log nodes to fill: all (default; the whole log group must
# stall), leader, or follower (one replica only; the group keeps a majority).
#
# Sequence:
#   1. cluster_fresh; the writer runs WARMUP_S (15) s.
#   2. Fill. For HOLD_S (60) s, every 5 s: acknowledged SETs, error replies,
#      and per filled node the free space, raft state and the count of
#      space/IO error lines in the log service log.
#   3. Remove the ballast. For RESUME_S (30) s, check whether acknowledgements
#      resume without a restart (reported, not a pass/fail criterion).
#   4. Stop the writer. Take a raft snapshot on every log node (braft_cli), so
#      the raft log no longer holds the entries a replica applied: recovery
#      must come from the log state itself. A restart without this re-applies
#      the raft log and would hide an entry the log state never stored.
#   5. kill -9 EloqKV on every KV node, kv_start (recovery from the log), and
#      crash_verify.py: every acknowledged SET must be readable.
#
# The cluster definition is the crash test's config (../crash/crash.conf by
# default); MODE=state also needs LOG_STATE_DIR there. Filling needs
# passwordless sudo on the log nodes. The script refuses to fill a node's root
# filesystem unless ALLOW_ROOT_FS=1, and always removes the ballast on exit.
#
# Usage: [CONF=...] [TARGET=all|leader|follower] ./disk_full_test.sh raft|state
# Ends with DISK_FULL_TEST_PASS or DISK_FULL_TEST_FAIL, followed by the results
# directory.
set -uo pipefail
HERE=$(cd "$(dirname "$0")" && pwd); cd "$HERE" || exit 2
MODE=${1:-}
case $MODE in raft | state) ;; *) echo "usage: $0 raft|state"; exit 2 ;; esac
CRASH=$HERE/../crash
CONF=${CONF:-$CRASH/crash.conf}
[ -f "$CONF" ] || { echo "no config $CONF: copy $CRASH/crash.conf.example and edit it"; exit 2; }
# shellcheck source=../crash/crash.conf.example
. "$CONF"
TARGET=${TARGET:-all}
case $TARGET in all | leader | follower) ;; *) echo "TARGET must be all, leader or follower"; exit 2 ;; esac
WARMUP_S=${WARMUP_S:-15}; HOLD_S=${HOLD_S:-60}; RESUME_S=${RESUME_S:-30}
MARGIN_MB=${MARGIN_MB:-64}
if [ "$MODE" = raft ]; then FILL_DIR=$RAFT_DIR
else FILL_DIR=${LOG_STATE_DIR:?set LOG_STATE_DIR in the config: the log state RocksDB directory on the log nodes}; fi
read -r -a KVS <<<"$KV_NODES"
read -r -a LOGS <<<"$LOG_NODES"
read -r -a S <<<"${SSH_OPTS:-}"
NODE_IP=${LOG_NODE_IP_CMD:-'$(hostname -I | cut -d" " -f1)'}
R=/tmp/disk-full-test   # work directory on the client node
BALLAST=.eloq_disk_full_ballast
OUT=$HERE/results/disk-full-$MODE-$TARGET-$(date +%Y%m%d-%H%M%S)
mkdir -p "$OUT"

rsh() { local h=$1; shift; ssh "${S[@]}" "$h" "$@" < /dev/null; }
raft_state() { rsh "$1" "curl -s -m 2 http://$NODE_IP:$RAFT_PORT/raft_stat" | grep -o -m1 -E "state: [A-Z_]+" | cut -d" " -f2; }
record() { rsh "$CLIENT_NODE" "python3 -c 'import json; r=json.load(open(\"$R/crash.json\")); print(sum(r[\"acked_max\"]), sum(len(f) for f in r[\"failed\"]))' 2>/dev/null"; }
avail_mb() { rsh "$1" "df --output=avail -BM '$FILL_DIR' | tail -1 | tr -dc 0-9"; }
space_errors() { rsh "$1" "f=$LOGGER_LOG; grep -c -i -E 'no space|nospace|ENOSPC|IO error|background error' \$f"; }

declare -A MNT
FILLED=()
cleanup() {
  for n in "${FILLED[@]}"; do
    timeout 30 ssh "${S[@]}" "$n" "sudo rm -f '${MNT[$n]}/$BALLAST'" < /dev/null && echo "ballast removed on $n"
  done
  FILLED=()
}
trap cleanup EXIT

echo "=== fresh cluster"
cluster_fresh > "$OUT/fresh.log" 2>&1 || { tail -20 "$OUT/fresh.log"; echo "DISK_FULL_TEST_FAIL $OUT (cluster_fresh)"; exit 1; }

# The nodes to fill and their filesystems.
targets=()
for n in "${LOGS[@]}"; do
  st=$(raft_state "$n")
  case $TARGET in
    all) targets+=("$n") ;;
    leader) [ "$st" = LEADER ] && targets+=("$n") ;;
    follower) [ "$st" = FOLLOWER ] && [ ${#targets[@]} = 0 ] && targets+=("$n") ;;
  esac
done
[ ${#targets[@]} -gt 0 ] || { echo "DISK_FULL_TEST_FAIL $OUT (no $TARGET log node found)"; exit 1; }
for n in "${targets[@]}"; do
  MNT[$n]=$(rsh "$n" "df --output=target '$FILL_DIR' | tail -1")
  [ -n "${MNT[$n]}" ] || { echo "DISK_FULL_TEST_FAIL $OUT ($FILL_DIR not found on $n)"; exit 1; }
  if [ "${MNT[$n]}" = / ] && [ "${ALLOW_ROOT_FS:-0}" != 1 ]; then
    echo "DISK_FULL_TEST_FAIL $OUT ($FILL_DIR is on the root filesystem of $n; set ALLOW_ROOT_FS=1 to fill it anyway)"; exit 1
  fi
  if [ "$MODE" = state ] && [ -n "${RAFT_DIR:-}" ]; then
    [ "$(rsh "$n" "df --output=target '$RAFT_DIR' | tail -1")" = "${MNT[$n]}" ] &&
      echo "note: on $n the raft log and the log state share ${MNT[$n]}, so MODE=state fills both"
  fi
done
echo "fill $MODE ($FILL_DIR) on ${targets[*]}: $(for n in "${targets[@]}"; do printf '%s %s MB free; ' "${MNT[$n]}" "$(avail_mb "$n")"; done)"

echo "=== load: crash_writer ($WRITER_CONNS connections) on $CLIENT_NODE"
rsh "$CLIENT_NODE" "rm -rf $R && mkdir -p $R"
scp -q "${S[@]}" "$CRASH/crash_writer.py" "$CRASH/crash_verify.py" "$CLIENT_NODE:$R/"
background_load_start
ssh "${S[@]}" -f "$CLIENT_NODE" "setsid python3 $R/crash_writer.py $KV_HOST $KV_PORT $WRITER_CONNS $R/crash.json > $R/writer.out 2>&1 < /dev/null &"
sleep "$WARMUP_S"
read -r ack0 err0 <<<"$(record)"
declare -A E0
for n in "${targets[@]}"; do E0[$n]=$(space_errors "$n"); done
echo "  ${WARMUP_S}s: ${ack0:-?} acknowledged, ${err0:-?} error replies"

echo "=== fill at $(date +%T), leaving $MARGIN_MB MB free"
for n in "${targets[@]}"; do
  FILLED+=("$n")
  rsh "$n" "a=\$(df --output=avail -B1 '$FILL_DIR' | tail -1 | tr -dc 0-9); s=\$((a - $MARGIN_MB * 1048576)); [ \$s -gt 0 ] && sudo fallocate -l \$s '${MNT[$n]}/$BALLAST'" ||
    { echo "DISK_FULL_TEST_FAIL $OUT (fallocate on $n)"; exit 1; }
done
ack_prev=$ack0
for t in $(seq 5 5 "$HOLD_S"); do
  sleep 5
  read -r ack err <<<"$(record)"
  line="  +${t}s: ${ack:-?} acknowledged (+$(( ${ack:-0} - ${ack_prev:-0} ))), ${err:-?} error replies"
  for n in "${targets[@]}"; do
    line+="; $n $(avail_mb "$n") MB free, $(raft_state "$n"), $(( $(space_errors "$n") - ${E0[$n]:-0} )) space/IO error lines"
  done
  echo "$line" | tee -a "$OUT/full.txt"
  ack_prev=$ack
done
read -r ack_full err_full <<<"$(record)"
echo "  while full: $(( ack_full - ack0 )) SETs acknowledged, $(( err_full - err0 )) error replies"

echo "=== free the space at $(date +%T)"
cleanup
sleep "$RESUME_S"
read -r ack_res err_res <<<"$(record)"
echo "  ${RESUME_S}s later: $(( ack_res - ack_full )) more acknowledged ($([ $(( ack_res - ack_full )) -gt 0 ] && echo "writes resumed without a restart" || echo "writes did NOT resume without a restart"))" | tee "$OUT/resume.txt"

rsh "$CLIENT_NODE" "pkill -TERM -f '[c]rash_writer.py'; sleep 3; cat $R/writer.out" | sed 's/^/writer: /'
background_load_stop
scp -q "${S[@]}" "$CLIENT_NODE:$R/crash.json" "$OUT/crash.json"

echo "=== raft snapshot on every log node, so recovery must use the log state"
for n in "${LOGS[@]}"; do
  ip=$(rsh "$n" "echo $NODE_IP")
  echo "  $n: $(rsh "$n" "$BRAFT_CLI snapshot --group=$LOG_GROUP --peer=$ip:$RAFT_PORT:0:0 2>&1 | grep -v '^\$' | tail -1 | cut -c1-120")"
done

echo "=== kill -9 $KV_PROC and restart it (recovers from its checkpoint and the log)"
for n in "${KVS[@]}"; do rsh "$n" "pkill -9 -x $KV_PROC" & done
wait
kv_start > "$OUT/restart.log" 2>&1 || { tail -20 "$OUT/restart.log"; echo "DISK_FULL_TEST_FAIL $OUT (kv_start)"; exit 1; }

echo "=== verify every acknowledged SET"
rsh "$CLIENT_NODE" "python3 $R/crash_verify.py $KV_HOST $KV_PORT $R/crash.json" | tee "$OUT/verify.txt"
rc=${PIPESTATUS[0]}
if [ "$rc" = 0 ]; then echo "DISK_FULL_TEST_PASS $OUT"; else echo "DISK_FULL_TEST_FAIL $OUT"; fi
