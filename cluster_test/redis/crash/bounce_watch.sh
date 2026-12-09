#!/usr/bin/env bash
# Runs on B's log node for crash_test.sh bounce (crash_test.sh copies it
# there). SIGSTOPs this node's log service as soon as A is a follower whose
# log has reached B's last entry, so A can win the next election with C's
# vote. It must act within 5 s: that long after on_start_following, the
# preferred node asks the leader to transfer leadership back, and that
# transfer would flush B's DB before A opens it.
# Usage: bounce_watch.sh <a_ip> <b_term> <b_last_index> [raft_port] [logger_proc]
# Prints one line: "B stopped ..." or "watcher gave up ...".
aurl=http://$1:${4:-9000}/raft_stat; want_term=$2; want_index=$3
proc=${5:-launch_sv}
for k in $(seq 1 600); do
  s=$(curl -s -m 1 "$aurl")
  if [[ $s == *"state: FOLLOWER"* && $s =~ last_log_id:\ \(index=([0-9]+),term=([0-9]+)\) ]] &&
    [ "${BASH_REMATCH[2]}" = "$want_term" ] && [ "${BASH_REMATCH[1]}" -ge "$want_index" ]; then
    pkill -STOP -x "$proc"
    echo "B stopped at $(date +%T.%N | cut -c1-12) (poll $k): A follows with last_log_id (index=${BASH_REMATCH[1]},term=${BASH_REMATCH[2]})"
    exit 0
  fi
  sleep 0.05
done
echo "watcher gave up: A never followed B up to index $want_index of term $want_term"
exit 1
