#!/usr/bin/env python3
"""Verifier for the crash test: every SET crash_writer.py recorded as
acknowledged must be readable with its value. Reads the writer's JSON and GETs
crash:<c>:<n> for n = 1..acked_max[c], skipping n that got an error reply,
pipelined 2000 at a time.

Usage: crash_verify.py <host> <port> <record.json>
"""
import json
import socket
import sys


def resp(*args):
    """Encode one command in the Redis protocol (RESP array of bulk strings).

    @param args the command and its arguments.
    @return the encoded command.
    """
    out = b"*%d\r\n" % len(args)
    for a in args:
        a = a.encode()
        out += b"$%d\r\n%s\r\n" % (len(a), a)
    return out


def read_bulk(f):
    """Read one bulk-string reply.

    @param f the connection, as a binary file.
    @return the value, or None for a missing key.
    """
    head = f.readline()
    if head.startswith(b"$-1"):
        return None
    if not head.startswith(b"$"):
        raise RuntimeError("unexpected reply %r" % head)
    n = int(head[1:])
    data = f.read(n + 2)
    return data[:n].decode()


def main():
    """Check every acknowledged SET; exit 1 if any is missing or wrong."""
    host, port, path = sys.argv[1], int(sys.argv[2]), sys.argv[3]
    rec = json.load(open(path))
    sock = socket.create_connection((host, port))
    f = sock.makefile("rb")
    checked = missing = wrong = 0
    examples = []
    for c, top in enumerate(rec["acked_max"]):
        skip = set(rec["failed"][c])
        keys = [n for n in range(1, top + 1) if n not in skip]
        for i in range(0, len(keys), 2000):
            batch = keys[i:i + 2000]
            sock.sendall(b"".join(resp("GET", "crash:%d:%d" % (c, n)) for n in batch))
            for n in batch:
                v = read_bulk(f)
                checked += 1
                if v is None:
                    missing += 1
                    if len(examples) < 5:
                        examples.append("crash:%d:%d missing" % (c, n))
                elif v != str(n):
                    wrong += 1
                    if len(examples) < 5:
                        examples.append("crash:%d:%d = %s" % (c, n, v))
    print("verified %d acknowledged SETs: %d missing, %d wrong value%s"
          % (checked, missing, wrong, ("; e.g. " + ", ".join(examples)) if examples else ""))
    sys.exit(1 if missing or wrong else 0)


main()
