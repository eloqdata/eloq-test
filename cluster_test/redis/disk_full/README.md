# EloqKV log-service full-disk test

Checks what happens when the log service runs out of disk space under write
load. The rule: once the log cannot store more, writes must stop (fail or
wait); a write must never be acknowledged without being stored. After space
is freed and EloqKV recovers, every acknowledged write must be readable.

Not run by CI (see [../../README.md](../../README.md)). It uses the crash
test's cluster config, writer and verifier from [../crash](../crash/).

## How it works

1. `cluster_fresh`, then `crash_writer.py` records every acknowledged
   `SET` for `WARMUP_S` (15) s.
2. On the target log nodes, a ballast file (`fallocate`) fills the
   filesystem that holds the log service's data, leaving `MARGIN_MB` (64)
   free; the writes use up the rest. For `HOLD_S` (60) s, every 5 s, it
   prints the acknowledged SETs, error replies, and per node the free space,
   raft state and the number of space or IO error lines in the log service
   log.
3. The ballast is removed. For `RESUME_S` (30) s it checks whether writes are
   acknowledged again without a restart. This is reported, not judged.
4. The writer stops. Every log node takes a raft snapshot (`braft_cli
   snapshot`). The snapshot removes the raft log entries the replica has
   already applied, so recovery has to read them back from the log state. A
   plain restart would re-apply the raft log and hide an entry that the log
   state never stored.
5. EloqKV is killed (`kill -9`) on every KV node and restarted with
   `kv_start`, recovering from the log. `crash_verify.py` then reads every
   acknowledged `SET` back.

The verdict is `crash_verify.py`'s: `DISK_FULL_TEST_PASS` if every
acknowledged SET is readable, otherwise `DISK_FULL_TEST_FAIL`.

## Modes and targets

| `MODE` | Fills the filesystem of | Case |
|---|---|---|
| `raft` | `RAFT_DIR` | braft cannot append to its log. |
| `state` | `LOG_STATE_DIR` | The log state's RocksDB cannot flush while braft still can: applied entries may fail to be stored. Same as `raft` when both directories share a filesystem; the script says so. |

| `TARGET` | Nodes filled | Expected behavior |
|---|---|---|
| `all` (default) | all three log nodes | The log group can store nothing: writes stall. |
| `leader` | the current leader | The leader fails; the group elects another one and keeps going. |
| `follower` | one follower | The group keeps its majority and keeps going. |

## Requirements

Those of the crash test ([../crash/README.md](../crash/README.md)), plus:

- `RAFT_DIR` (for `raft`) or `LOG_STATE_DIR` (for `state`) set in the config.
- Passwordless `sudo` and `fallocate` on the log nodes.
- Those directories on a **dedicated data volume**: the test refuses to fill
  a node's root filesystem unless `ALLOW_ROOT_FS=1`. Everything else on the
  volume runs out of space too, e.g. a co-located data store.
- `braft_cli` on the log nodes (`BRAFT_CLI`), for the snapshot in step 4.

The ballast is always removed when the script exits, even after a failure.

## Run

```bash
./disk_full_test.sh raft                  # fill the raft log's filesystem on all log nodes
TARGET=follower ./disk_full_test.sh raft
./disk_full_test.sh state                 # fill the log state's filesystem
CONF=/path/to/crash.conf MARGIN_MB=16 HOLD_S=120 ./disk_full_test.sh state
```

## Results

Each run writes `results/disk-full-<mode>-<target>-<timestamp>/`:

| File | Content |
|---|---|
| `fresh.log`, `restart.log` | Hook output. |
| `full.txt` | The 5 s samples while the disk was full. |
| `resume.txt` | Whether writes resumed after the space was freed. |
| `crash.json` | The writer's record of acknowledged SETs. |
| `verify.txt` | Checked, missing and wrong-value counts, with examples. |

Read `full.txt` with the verdict: acknowledgements that keep growing long
after the free space is gone mean the log accepts writes it cannot store, even
when the verification passes.
