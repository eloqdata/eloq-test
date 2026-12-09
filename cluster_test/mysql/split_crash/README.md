# EloqSQL range-split crash test

Checks that every row EloqSQL acknowledged survives a crash while a range
split and a checkpoint overlap. Not run by CI (see
[../../README.md](../../README.md)).

## What it targets

When a range splits and the new range stays on the same node group (on a
different core), writes to the new range are forwarded to its core before the
split commits. A checkpoint round that starts during the split waits behind
it, flushes only the shrunk old range, and truncates the log to its
checkpoint timestamp. If forwarded writes between the split's data-sync
timestamp and that checkpoint timestamp are not in the data store yet, a
crash after the truncation loses them.

The test makes that interleaving likely and kills the server at the moment
it matters:

- `split_writer.py`: 16 connections insert sequential ids into
  `splittest.t` (one row per statement), so the last range keeps splitting
  and new rows land in the newest range. An id is recorded as acknowledged
  only after its `INSERT` returned OK.
- `split_holder.py`: keeps a transaction that read the last range open for 7 s
  at a time, so each split waits at its lock steps for seconds and a
  checkpoint round can start inside one.
- A watcher on the node follows the server's error log and `kill -9`s the
  server at the target moment:
  - `MODE=truncate` (default): a checkpoint round began during a same-node
    split, the split succeeded, and the log is truncated for the first time
    after it.
  - `MODE=midsplit`: 1 s (`KILL_DELAY_S`) after a same-node split entered its
    commit acquire-all, when its prepare log has fixed the commit timestamp
    and writes are being forwarded, before the commit log.
- After the restart (log replay), `split_verify.py` looks up every
  acknowledged id by primary key and through the secondary index `k`.

Each iteration continues the ids where the last one stopped; the test stops
at the first missing id.

## Cluster

- **One** EloqSQL node, so every split's new range stays on it, with **one
  log replica**, `range_max_size_mb = 16` and `checkpointer_interval = 1`
  (seconds). Set these in the config's `cluster_fresh` hook.
- A control machine with `python3` and `mysql-connector-python` (in
  `py_requirements.txt`), and passwordless `ssh` to the node, which needs
  `bash`, `awk`, `tail` and `timeout`.

## Run

```bash
cp split_crash.conf.example split_crash.conf   # then edit hosts and hooks
./split_crash_test.sh                          # MODE=truncate, 8 iterations
MODE=midsplit ITER=4 ./split_crash_test.sh
```

| Setting | Default | Meaning |
|---|---|---|
| `MODE` | `truncate` | When to kill the server (above). |
| `ITER` | 8 | Iterations. |
| `THREADS` | 16 | Writer connections. |
| `HOLD_S`, `GAP_S` | 7, 1 | The holder's transaction length and pause, in seconds. |
| `WATCH_S` | 300 | How long one iteration waits for the target sequence. |
| `KILL_DELAY_S` | 1 | `midsplit` only: delay after the commit acquire-all. |

## Results

Each run writes `results/split-crash-<mode>-<timestamp>/it<N>/`:

| File | Content |
|---|---|
| `watch.txt` | The log lines the watcher acted on, and the kill time. |
| `events.txt` | Split and checkpoint lines from the error log during the iteration. |
| `acked.<t>`, `ackts.<t>` | Acknowledged ids per writer thread, with their ack times. |
| `verify.txt` | Acknowledged ids, table rows, missing by primary key and through `k`. |

The run ends with `SPLIT_CRASH_PASS <iterations>` or
`SPLIT_CRASH_FAIL <why>`, followed by the results directory. For a failed
iteration, `split_lossmap.py HOST PORT <it dir> [CUT_US]` places the lost rows
on the time axis; pass the split's commit timestamp from `events.txt` as
`CUT_US` to check whether exactly the rows acknowledged after it were lost.
