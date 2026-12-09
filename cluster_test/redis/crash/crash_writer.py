#!/usr/bin/env python3
"""Durability writer for the crash test.

Each of CONNS connections sends SET crash:<c>:<n> <n> for n = 1, 2, ... one at
a time and records which n were acknowledged (+OK) and which got an error
reply. Every second, and on SIGTERM, it writes the record to OUT as JSON:
{"acked_max": [...], "failed": [[...], ...], "unacked_inflight": [...]}.
An acknowledged SET must survive any crash of the log service.

Usage: crash_writer.py <host> <port> <conns> <out.json>
"""
import asyncio
import json
import os
import signal
import sys


def resp(*args):
    """Encode one command in the Redis protocol (RESP array of bulk strings).

    @param args the command and its arguments, str or bytes.
    @return the encoded command.
    """
    out = b"*%d\r\n" % len(args)
    for a in args:
        a = a.encode() if isinstance(a, str) else a
        out += b"$%d\r\n%s\r\n" % (len(a), a)
    return out


async def main():
    """Run the writers until SIGTERM, then write the final record."""
    host, port, conns, out = sys.argv[1], int(sys.argv[2]), int(sys.argv[3]), sys.argv[4]
    acked_max = [0] * conns
    failed = [[] for _ in range(conns)]
    inflight = [0] * conns
    stop = asyncio.Event()

    def dump():
        """Write the record atomically (temp file, then rename)."""
        with open(out + ".tmp", "w") as f:
            json.dump({"acked_max": acked_max, "failed": failed,
                       "unacked_inflight": inflight}, f)
        os.replace(out + ".tmp", out)

    async def worker(c):
        """Send connection c's SETs one at a time until stopped.

        @param c connection index; its keys are crash:<c>:<n>.
        """
        reader, writer = await asyncio.open_connection(host, port)
        n = 0
        while not stop.is_set():
            n += 1
            inflight[c] = n
            writer.write(resp("SET", "crash:%d:%d" % (c, n), str(n)))
            await writer.drain()
            line = await reader.readline()
            if line.startswith(b"+OK"):
                acked_max[c] = n
                inflight[c] = 0
            elif line.startswith(b"-"):
                failed[c].append(n)
                inflight[c] = 0
            else:
                break  # connection closed

    async def dumper():
        """Write the record every second until stopped."""
        while not stop.is_set():
            dump()
            await asyncio.sleep(1)

    loop = asyncio.get_running_loop()
    loop.add_signal_handler(signal.SIGTERM, stop.set)
    tasks = [asyncio.create_task(worker(c)) for c in range(conns)]
    tasks.append(asyncio.create_task(dumper()))
    await stop.wait()
    # Replies still outstanding are not counted as acknowledged.
    dump()
    print("acked %d SETs over %d connections, %d error replies, %d in flight at stop"
          % (sum(acked_max), conns, sum(len(f) for f in failed),
             sum(1 for x in inflight if x)), flush=True)
    for t in tasks:
        t.cancel()


asyncio.run(main())
