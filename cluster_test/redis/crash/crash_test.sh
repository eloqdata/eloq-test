#!/usr/bin/env bash
# Crash test of the EloqKV log service. A writer records every acknowledged
# SET while the crash hits; after recovery every acknowledged SET must be
# readable. Every mode kill -9s EloqKV on all KV nodes at the crash, and the
# cluster runs with no checkpoint during the test, so acknowledged writes can
# only come back from the log:
#   eloqkv    only that (control: the log service keeps running)
#   kill      also kill -9 every log service process (process crash: written
#             data stays in the page cache)
#   reboot    also hard-reboot every log node at once (sysrq-b: OS crash, the
#             page cache is lost; unsynced files come back empty or torn)
#   stepdown  the log service keeps running, but right after the EloqKV kill
#             the log leader loses its quorum (both followers SIGSTOPped)
#             until it steps down; then one follower resumes with its outgoing
#             raft requests dropped, so it can vote but not campaign, and the
#             old leader is elected again without following anyone
#   transfer  right after the EloqKV kill the leader is asked to transfer
#             leadership to a follower that was just SIGSTOPped: the transfer
#             times out and braft resumes the old leader in the same term
#             (leader -> stop -> start, never following). The target stays
#             stopped until the verification is done.
#   bounce    right after the EloqKV kill the leadership goes A -> B -> A
#             within one snapshot interval, so that A's in-memory queue is the
#             only copy of the items since its last snapshot:
#               1. SIGSTOP the leader A; its memtable holds every item since
#                  its last snapshot.
#               2. B wins the next term, opens its DB from A's manifest
#                  (without that memtable) and dumps its queue into it.
#               3. SIGCONT A: it steps down, flushes its memtable to an SST
#                  that B's DB never sees, rebuilds its queue from it, and
#                  follows B. bounce_watch.sh on B SIGSTOPs B once A holds
#                  B's entries, before A's transfer-back request (5 s) could
#                  flush B's DB.
#               4. A wins the next term with C's vote. C's outgoing raft
#                  requests are dropped from step 3 until A leads, so it
#                  votes but cannot campaign.
#             B stays stopped until the verification is done.
# stepdown, transfer and bounce target the RocksDB Cloud log state's
# leadership handoff; each prints whether the run exercised its case.
#
# Usage: [CONF=crash.conf] ./crash_test.sh eloqkv|kill|reboot|stepdown|transfer|bounce
# Ends with CRASH_TEST_PASS, CRASH_TEST_FAIL or CRASH_TEST_INCONCLUSIVE (the
# verification passed, but the run did not exercise the mode's case), followed
# by the results directory.
set -uo pipefail
HERE=$(cd "$(dirname "$0")" && pwd); cd "$HERE" || exit 2
MODE=${1:-}
case $MODE in
  eloqkv | kill | reboot | stepdown | transfer | bounce) ;;
  *) echo "usage: $0 eloqkv|kill|reboot|stepdown|transfer|bounce"; exit 2 ;;
esac
CONF=${CONF:-$HERE/crash.conf}
[ -f "$CONF" ] || { echo "no config $CONF: copy crash.conf.example and edit it"; exit 2; }
# shellcheck source=crash.conf.example
. "$CONF"
read -r -a KVS <<<"$KV_NODES"
read -r -a LOGS <<<"$LOG_NODES"
[ ${#LOGS[@]} = 3 ] || { echo "LOG_NODES must name exactly three log nodes"; exit 2; }
read -r -a S <<<"${SSH_OPTS:-}"
# The address a log node serves raft on, evaluated on that node.
NODE_IP=${LOG_NODE_IP_CMD:-'$(hostname -I | cut -d" " -f1)'}
R=/tmp/crash-test   # work directory on the client node
OUT=$HERE/results/crash-$MODE-$(date +%Y%m%d-%H%M%S)
mkdir -p "$OUT"

rsh() { local h=$1; shift; ssh "${S[@]}" "$h" "$@" < /dev/null; }
raft_stat() { rsh "$1" "curl -s -m 2 http://$NODE_IP:$RAFT_PORT/raft_stat"; }
raft_state() { raft_stat "$1" | grep -o -m1 -E "state: [A-Z_]+" | cut -d" " -f2; }
raft_term() { raft_stat "$1" | grep -o -m1 -E "^term: [0-9]+" | cut -d" " -f2; }
raft_last_index() { raft_stat "$1" | grep -o -m1 -E "last_log_id: \(index=[0-9]+" | grep -o -E "[0-9]+$"; }
node_ip() { rsh "$1" "echo $NODE_IP"; }
# Greps the newest log service log on node $1 with grep options $2 for pattern $3.
logger_grep() { rsh "$1" "f=$LOGGER_LOG; grep $2 -E '$3' \$f"; }
# Times the log state dumped its in-memory queue into a newly opened DB.
dumps() { logger_grep "$1" -c "in memory log items into RocksDB Cloud"; }
acked() { rsh "$CLIENT_NODE" "python3 -c 'import json; print(sum(json.load(open(\"$R/crash.json\"))[\"acked_max\"]))' 2>/dev/null"; }
shorten() { sed -E "s/^\[[^ ]+ ([^ ]+) [^]]*\] /  \1 /" | cut -c1-170; }

# Whatever happens, leave no log service process stopped and no DROP rule
# behind.
DROP_ON=""
cleanup() {
  [ -n "$DROP_ON" ] && rsh "$DROP_ON" "sudo iptables -D OUTPUT -p tcp --dport $RAFT_PORT -j DROP" 2>/dev/null
  for n in "${LOGS[@]}"; do timeout 15 ssh "${S[@]}" "$n" "pkill -CONT -x $LOGGER_PROC" < /dev/null 2>/dev/null; done
}
trap cleanup EXIT
drop_raft_out() { rsh "$1" "sudo iptables -I OUTPUT -p tcp --dport $RAFT_PORT -j DROP" && DROP_ON=$1; }
# Removes the rule and prints how many such rules are left (0 expected). The
# caller clears DROP_ON: this runs in a command substitution.
undrop_raft_out() {
  rsh "$1" "sudo iptables -D OUTPUT -p tcp --dport $RAFT_PORT -j DROP; sudo iptables -S OUTPUT | grep -c 'dport $RAFT_PORT .*DROP'"
}
leader_and_others() {
  LEADER=""; OTHERS=()
  for n in "${LOGS[@]}"; do
    if [ "$(raft_state "$n")" = LEADER ]; then LEADER=$n; else OTHERS+=("$n"); fi
  done
}
EXERCISED=1   # stepdown, transfer and bounce clear it when the case was missed

echo "=== fresh cluster"
cluster_fresh > "$OUT/fresh.log" 2>&1 || { tail -20 "$OUT/fresh.log"; echo "CRASH_TEST_FAIL $OUT (cluster_fresh)"; exit 1; }
rsh "$CLIENT_NODE" "rm -rf $R && mkdir -p $R"
scp -q "${S[@]}" crash_writer.py crash_verify.py "$CLIENT_NODE:$R/"

echo "=== load: crash_writer ($WRITER_CONNS connections) on $CLIENT_NODE"
background_load_start
ssh "${S[@]}" -f "$CLIENT_NODE" "setsid python3 $R/crash_writer.py $KV_HOST $KV_PORT $WRITER_CONNS $R/crash.json > $R/writer.out 2>&1 < /dev/null &"
for t in 5 10 15 20; do sleep 5; echo "  ${t}s: $(acked) acknowledged"; done

echo "=== crash ($MODE) at $(date +%T): kill -9 $KV_PROC$([ "$MODE" != eloqkv ] && echo ", log service: $MODE")"
for n in "${KVS[@]}"; do rsh "$n" "pkill -9 -x $KV_PROC" & done
for n in "${LOGS[@]}"; do
  if [ "$MODE" = kill ]; then
    rsh "$n" "pkill -9 -x $LOGGER_PROC" &
  elif [ "$MODE" = reboot ]; then
    timeout 15 ssh "${S[@]}" -o ConnectTimeout=5 "$n" "sudo sh -c 'echo b > /proc/sysrq-trigger'" < /dev/null > /dev/null 2>&1 &
  fi
done
wait

if [ "$MODE" = stepdown ]; then
  leader_and_others
  [ -n "$LEADER" ] || { echo "no leader found"; echo "CRASH_TEST_FAIL $OUT (no leader)"; exit 1; }
  echo "=== force a step-down: leader $LEADER, SIGSTOP ${OTHERS[*]}"
  for f in "${OTHERS[@]}"; do rsh "$f" "pkill -STOP -x $LOGGER_PROC"; done
  for i in $(seq 1 20); do sleep 1; s=$(raft_state "$LEADER"); [ "$s" != LEADER ] && break; done
  echo "  after ${i}s the leader is $s"
  # A follower resumed from SIGSTOP campaigns at once (its election timer
  # expired while it was stopped) and wins. So resume one follower with its
  # outgoing raft requests dropped: it answers the old leader's (pre-)votes
  # but cannot campaign, and the old leader wins with it.
  f1=${OTHERS[0]}; f2=${OTHERS[1]}
  drop_raft_out "$f1" && rsh "$f1" "pkill -CONT -x $LOGGER_PROC"
  now=""
  for i in $(seq 1 30); do
    sleep 1; for n in "${LOGS[@]}"; do [ "$(raft_state "$n")" = LEADER ] && now=$n; done
    [ -n "$now" ] && break
  done
  rules=$(undrop_raft_out "$f1"); DROP_ON=""
  [ "$rules" = 0 ] || echo "  WARNING: $f1 still has $rules DROP rules for port $RAFT_PORT"
  rsh "$f2" "pkill -CONT -x $LOGGER_PROC"
  if [ "$now" = "$LEADER" ]; then echo "  ${i}s after SIGCONT $LEADER leads again: the case under test"
  else echo "  ${i}s after SIGCONT the leader is ${now:-none}: the case is NOT exercised"; EXERCISED=0; fi
  sleep 5
  logger_grep "$LEADER" "" "become leader|becomes the leader|stops being the leader|becomes the follower|Refill in memory state form|No need to refill|Dump .* in memory" | tail -6 | shorten | tee "$OUT/stepdown.txt"
fi

if [ "$MODE" = transfer ]; then
  leader_and_others
  [ -n "$LEADER" ] || { echo "no leader found"; echo "CRASH_TEST_FAIL $OUT (no leader)"; exit 1; }
  target=${OTHERS[0]}
  lip=$(node_ip "$LEADER"); tip=$(node_ip "$target")
  term0=$(raft_term "$LEADER")
  echo "=== failed leadership transfer: leader $LEADER (term $term0) -> $target (SIGSTOPped)"
  # Stop the target and request the transfer in one command on the target:
  # the leader accepts a transfer only while the target has no failed RPC,
  # and the first heartbeat to a stopped node fails after 500 ms. The target
  # never answers TimeoutNow, so the transfer times out after the leader's
  # election timeout and braft resumes the old leader in the same term
  # (on_leader_stop, then on_leader_start; no on_start_following). --conf
  # names only the leader, so braft_cli never waits on the target.
  rsh "$target" "pkill -STOP -x $LOGGER_PROC && $BRAFT_CLI transfer_leader --group=$LOG_GROUP --conf=$lip:$RAFT_PORT:0:0 --peer=$tip:$RAFT_PORT:0:0 2>&1 | grep -v '^\$' | tail -1 | cut -c1-150"
  for i in $(seq 1 20); do sleep 1; [ "$(raft_state "$LEADER")" = LEADER ] && [ "$i" -ge 3 ] && break; done
  term1=$(raft_term "$LEADER")
  logger_grep "$LEADER" "" "starts to transfer leadership|failed to transfer leadership|becomes the leader|stops being the leader|becomes the follower|Refill in memory state form|No need to refill|Latest RocksDB Cloud Manifest|Dump .* in memory" | tail -8 | shorten | tee "$OUT/transfer.txt"
  if [ "$term1" = "$term0" ] && grep -q "failed to transfer leadership" "$OUT/transfer.txt"; then
    echo "  after ${i}s $LEADER is $(raft_state "$LEADER") in the same term $term1 after a failed transfer: the case under test"
  else
    echo "  after ${i}s $LEADER is $(raft_state "$LEADER") in term $term1: the case is NOT exercised"; EXERCISED=0
  fi
  echo "  $target stays SIGSTOPped until the verification is done"
fi

if [ "$MODE" = bounce ]; then
  leader_and_others
  A=$LEADER
  [ -n "$A" ] || { echo "no leader found"; echo "CRASH_TEST_FAIL $OUT (no leader)"; exit 1; }
  termA0=$(raft_term "$A"); aip=$(node_ip "$A")
  dA0=$(dumps "$A"); dB0=(); for o in "${OTHERS[@]}"; do dB0+=("$(dumps "$o")"); done
  echo "=== bounce the leadership: A = $A (term $termA0)"
  echo "  A's snapshot boundaries (last 4): $(logger_grep "$A" -o "Update max_sst_file_num to [0-9]+" | tail -4 | grep -o -E "[0-9]+$" | tr "\n" " ")"
  # 1. Freeze A while it leads: its memtable holds every item since its last
  # snapshot, and nothing has flushed it.
  rsh "$A" "pkill -STOP -x $LOGGER_PROC"
  B=""
  for i in $(seq 1 30); do
    sleep 1; for o in "${OTHERS[@]}"; do [ "$(raft_state "$o")" = LEADER ] && B=$o; done
    [ -n "$B" ] && break
  done
  [ -n "$B" ] || { echo "  no new leader 30 s after freezing A"; echo "CRASH_TEST_FAIL $OUT (no new leader)"; exit 1; }
  if [ "$B" = "${OTHERS[0]}" ]; then C=${OTHERS[1]}; dBbefore=${dB0[0]}; else C=${OTHERS[0]}; dBbefore=${dB0[1]}; fi
  termB=$(raft_term "$B")
  echo "  1. A frozen; after ${i}s B = $B leads term $termB"
  # 2. B's DB open ends with the dump of its queue. A must not flush before
  # that, or B's DB would contain A's SST.
  for i in $(seq 1 60); do sleep 1; [ "$(dumps "$B")" -gt "$dBbefore" ] && break; done
  idxB=$(raft_last_index "$B")
  logger_grep "$B" "" "Latest RocksDB Cloud Manifest|in memory log items into RocksDB Cloud" | tail -2 | shorten
  echo "  2. B opened its DB after ${i}s; B's last log index $idxB"
  # 3. Keep C from campaigning once B stops (it still answers A's votes on
  # A's connections), arm the watcher on B, then resume A.
  drop_raft_out "$C"
  scp -q "${S[@]}" bounce_watch.sh "$B:/tmp/bounce_watch.sh"
  rsh "$B" "rm -f /tmp/bounce_watch.out; setsid bash /tmp/bounce_watch.sh $aip $termB $idxB $RAFT_PORT $LOGGER_PROC > /tmp/bounce_watch.out 2>&1 < /dev/null &"
  rsh "$A" "pkill -CONT -x $LOGGER_PROC"
  w=""
  for i in $(seq 1 40); do sleep 1; w=$(rsh "$B" "cat /tmp/bounce_watch.out"); [ -n "$w" ] && break; done
  echo "  3. A resumed. $w"
  # 4. A wins the next term with C's vote.
  for i in $(seq 1 30); do sleep 1; [ "$(raft_state "$A")" = LEADER ] && break; done
  rules=$(undrop_raft_out "$C"); DROP_ON=""
  [ "$rules" = 0 ] || echo "  WARNING: $C still has $rules DROP rules for port $RAFT_PORT"
  termA1=$(raft_term "$A")
  for j in $(seq 1 60); do [ "$(dumps "$A")" -gt "$dA0" ] && break; sleep 1; done
  echo "  4. after ${i}s A is $(raft_state "$A") in term $termA1; C = $C is $(raft_state "$C")"
  echo "  A's log:"
  logger_grep "$A" "" "becomes the leader|become leader|stops being the leader|becomes the follower|max_sst_file_num: |Refill in memory state form|No need to refill|Latest RocksDB Cloud Manifest|in memory log items into RocksDB Cloud|Request transfer leader" | tail -9 | shorten | tee "$OUT/bounce.txt"
  nB=$(logger_grep "$B" -o "Dump [0-9]+ in memory" | tail -1 | grep -o -E "[0-9]+")
  nA=$(grep -o -E "Dump [0-9]+ in memory" "$OUT/bounce.txt" | tail -1 | grep -o -E "[0-9]+")
  read -r mx pv <<<"$(grep -o -E "max_sst_file_num: [0-9]+, prev_max_sst_file_num: [0-9]+" "$OUT/bounce.txt" | tail -1 | grep -o -E "[0-9]+" | tr "\n" " ")"
  echo "  items since the last snapshot: B dumped ${nB:-?} in term $termB, A dumped ${nA:-?} in term $termA1"
  echo "  A's rebuild range (prev, max] = (${pv:-?}, ${mx:-?}]: $(( ${mx:-0} - ${pv:-0} )) file numbers (1 = only the step-down SST; 0 = the first SST after the snapshot was skipped; more = a regular flush came first)"
  ok=1
  [ "$termA1" -gt "$termB" ] && [ "$termB" -gt "$termA0" ] && [ "$(raft_state "$A")" = LEADER ] || ok=0
  [[ $w == "B stopped"* ]] || ok=0
  [ "${nB:-0}" -gt 0 ] || ok=0
  if [ $ok = 1 ]; then echo "  A -> B -> A completed: the case under test (check the range above)"
  else echo "  the case is NOT exercised"; EXERCISED=0; fi
  echo "  $B stays SIGSTOPped until the verification is done"
fi

sleep 5
rsh "$CLIENT_NODE" "pkill -TERM -f '[c]rash_writer.py'; sleep 3; cat $R/writer.out" | sed 's/^/writer: /'
background_load_stop
scp -q "${S[@]}" "$CLIENT_NODE:$R/crash.json" "$OUT/crash.json"

if [ "$MODE" = reboot ]; then
  echo "=== waiting for the log nodes"
  for i in $(seq 1 40); do
    up=0; for n in "${LOGS[@]}"; do ssh "${S[@]}" -o ConnectTimeout=5 "$n" true < /dev/null 2>/dev/null && up=$((up + 1)); done
    echo "  $(date +%T) $up/3 back"; [ $up = 3 ] && break; sleep 10
  done
  for n in "${LOGS[@]}"; do
    after_reboot "$n"
    rsh "$n" "echo \"\$(hostname): booted \$(uptime -s), raft log files: \$(ls $RAFT_DIR/log 2>/dev/null | wc -l)\""
  done
fi

if [ "$MODE" = kill ] || [ "$MODE" = reboot ]; then
  echo "=== restart the log service on its raft logs"
  for j in 1 2 3; do logger_start "$j" 2>&1 | cut -c1-100 | sed "s/^/${LOGS[j - 1]}: /"; done
  sleep 20
  for n in "${LOGS[@]}"; do
    rsh "$n" "f=$LOGGER_LOG; IP=$NODE_IP
      echo \"\$(hostname): \$(grep -c 'truncate last uncompleted write entry' \$f) tail truncations, \$(grep -c 'bad body' \$f) torn entries cut, \$(grep -c -E 'Found corrupted|Fail to load|data lost|garbage' \$f) load errors; \$(curl -s http://\$IP:$RAFT_PORT/raft_stat | grep -o -E 'state: [A-Z]+|last_log_index: [0-9]+|committed_index: [0-9]+' | tr '\n' ' ')\"
      echo \"  snapshot: \$(ls $RAFT_DIR/snapshot 2>/dev/null | grep -v temp | sed 's/^snapshot_0*//' | tr '\n' ' ')(\$(find $RAFT_DIR/snapshot -type f -size 0 2>/dev/null | wc -l) empty files, \$(grep -c 'snapshot_load_done' \$f) loaded, \$(grep -c 'Fail to load snapshot' \$f) load failures), first log index \$(ls $RAFT_DIR/log | grep -m1 -o '^log_0*[0-9]*' | sed 's/^log_0*//')\"
      grep -h -E 'truncate last uncompleted|bad body|Found corrupted' \$f | sed -E 's/^[^]]*\] //' | head -3"
  done | tee "$OUT/recovery.txt"
fi

echo "=== restart EloqKV (recovers from its checkpoint and the log)"
kv_start > "$OUT/restart.log" 2>&1 || { tail -20 "$OUT/restart.log"; echo "CRASH_TEST_FAIL $OUT (kv_start)"; exit 1; }

echo "=== verify every acknowledged SET"
rsh "$CLIENT_NODE" "python3 $R/crash_verify.py $KV_HOST $KV_PORT $R/crash.json" | tee "$OUT/verify.txt"
rc=${PIPESTATUS[0]}
# cleanup (the EXIT trap) resumes the transfer target and B.
if [ "$rc" != 0 ]; then echo "CRASH_TEST_FAIL $OUT"
elif [ "$EXERCISED" = 1 ]; then echo "CRASH_TEST_PASS $OUT"
else echo "CRASH_TEST_INCONCLUSIVE $OUT"; fi
