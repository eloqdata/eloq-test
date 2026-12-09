# Cluster tests

Tests in this directory are **never run by CI**. They need a real multi-node
cluster and do things a CI runner cannot: kill and hard-reboot machines,
pause processes with `SIGSTOP`, and block raft traffic with `iptables`. Run
them by hand, or from a scheduler, on clusters set aside for them. Longer
running tests (longevity, soak) belong here too.

Nothing here is listed in `enabled_tests.yaml`, and no CI script calls these
files, so `run_tests.py` and the CI pipelines never pick them up. Keep it that
way: a test that should gate merges belongs in `redis_test/` or `mysql_test/`.

| Directory | Engine | What it checks |
|---|---|---|
| [redis/crash](redis/crash/) | EloqKV | Every acknowledged write survives crashes of the log service: process kills, a hard reboot of all log nodes, and leadership changes (step-down, failed transfer, A -> B -> A). |
| [redis/disk_full](redis/disk_full/) | EloqKV | When the log service's disk fills up, writes stop rather than being acknowledged without being stored, and every acknowledged write survives recovery. |
| [mysql/split_crash](mysql/split_crash/) | EloqSQL | Every acknowledged row survives a crash while a range split and a checkpoint overlap. |

## Conventions

- Each test reads its cluster from a config file (`*.conf`, copied from the
  `*.conf.example` next to it). The config holds host names, ports, paths and
  the hook functions that start and stop the cluster, so the test scripts
  carry no environment details. Real config files and results are not
  committed (see `.gitignore`).
- A test runs from a control machine that reaches every node by `ssh` without
  a password. Some modes need passwordless `sudo` on the nodes.
- Each run writes its evidence to a new directory under `results/` next to
  the test and ends with one marker line (`..._DONE`, `..._PASS` or
  `..._FAIL`) that a scheduler can grep for.
