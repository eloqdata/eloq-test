# EloqKV log-service crash test

Checks that every write EloqKV acknowledged survives a crash of the log
service. `crash_writer.py` sends `SET crash:<c>:<n> <n>` on many connections,
one at a time, and records which ones were acknowledged. The crash hits, the
cluster recovers, and `crash_verify.py` reads every acknowledged key back. One
missing or wrong key fails the test.

Not run by CI (see [../../README.md](../../README.md)).

## Cluster

- EloqKV on one or more KV nodes, with a **standalone log service**: one log
  group of **three replicas on three log nodes**.
- **No checkpoint during a run**, e.g. `--checkpointer_interval=300`. EloqKV is
  killed in every mode, so acknowledged writes can only come back from the
  log. A checkpoint just before the crash would bring them back from the data
  store instead and hide log-state bugs.
- The stepdown, transfer and bounce modes target the **RocksDB Cloud log
  state** (`WITH_LOG_STATE=ROCKSDB_CLOUD_S3` or `_GCS`). The other modes work
  with any log state.
- A control machine that reaches every node by passwordless `ssh`, and a
  client node with `python3`.
- On the log nodes: `curl`, and braft's `/raft_stat` page on the raft port.
  - `reboot` needs passwordless `sudo` and SysRq enabled (`kernel.sysrq` = 1,
    or 128 for reboot only).
  - `stepdown` and `bounce` need passwordless `sudo iptables`.
  - `transfer` needs `braft_cli`.

## Modes

| Mode | What crashes | What it targets |
|---|---|---|
| `eloqkv` | EloqKV only | Control: the log keeps running. |
| `kill` | EloqKV and every log service process (`kill -9`) | Recovery from the raft log after a process crash; the page cache survives. |
| `reboot` | EloqKV, then a hard reboot of all three log nodes at once | Durability on disk: the page cache is lost, so anything the log service did not fsync (raft log, snapshot files) is lost or torn. |
| `stepdown` | EloqKV; the log leader loses its quorum, steps down and is elected again without following anyone | The leader's in-memory state is rebuilt on every exit from leadership, not only when it starts following. |
| `transfer` | EloqKV; a leadership transfer to a stopped follower times out and the leader resumes in the same term | Reopening this term's RocksDB Cloud state after a failed transfer. |
| `bounce` | EloqKV; leadership goes A -> B -> A within one snapshot interval | The step-down rebuild reads every SST file written since the last snapshot, including the first. |

The stepdown, transfer and bounce sequences depend on timing. Each prints
whether the run actually exercised its case; a run that verified clean
without exercising it ends with `CRASH_TEST_INCONCLUSIVE`, not
`CRASH_TEST_PASS`. Run each a few times.

## Run

```bash
cp crash.conf.example crash.conf   # then edit hosts, paths and the hooks
./crash_test.sh reboot             # or: eloqkv kill stepdown transfer bounce
```

`CONF=/path/to/other.conf ./crash_test.sh kill` selects another config. The
hooks in the config start a fresh cluster, start EloqKV on its existing
data, and start the log service on one log node on its existing raft log;
`crash_test.sh` does the rest:

1. `cluster_fresh`, then 20 s of load from `crash_writer.py` (and the
   optional background load).
2. The crash for the mode.
3. The writer stops and its record of acknowledged SETs is copied back.
4. For `kill` and `reboot`: wait for the log nodes, `after_reboot`,
   `logger_start` on each, then a recovery report per node (truncated tail
   entries, load errors, snapshot files, empty snapshot files).
5. `kv_start`, then `crash_verify.py`.

A stopped log service process and the temporary `iptables` rule are always
undone when the script exits, even after a failure.

## Results

Each run writes `results/crash-<mode>-<timestamp>/`:

| File | Content |
|---|---|
| `fresh.log`, `restart.log` | Hook output. |
| `crash.json` | The writer's record: highest acknowledged `n` per connection, error replies, writes in flight at the stop. |
| `recovery.txt` | `kill`/`reboot`: per log node, recovery counters and the snapshot directory. |
| `stepdown.txt`, `transfer.txt`, `bounce.txt` | The leader's log lines for the leadership sequence. |
| `verify.txt` | Checked, missing and wrong-value counts, with examples. |

The last line is `CRASH_TEST_PASS`, `CRASH_TEST_FAIL` or
`CRASH_TEST_INCONCLUSIVE`, followed by the results directory. When keys are
missing, first look for them in the raft segments on the log nodes, for
example `LC_ALL=C grep -a -o 'crash:0:6582[^0-9]' <raft dir>/log/*`. If the
entries are there, the loss is in the log state machine, not on disk.
