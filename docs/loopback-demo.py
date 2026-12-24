#!/usr/bin/env python3
"""Run the release binaries against a throwaway three-node loopback cluster."""

from contextlib import ExitStack
from pathlib import Path
from selectors import DefaultSelector, EVENT_READ
from subprocess import PIPE, Popen, TimeoutExpired, run
from tempfile import TemporaryDirectory

ROOT = Path(__file__).resolve().parents[1]
BIN = ROOT / "target" / "release"
HOST = "127.0.0.1"
KEY = "demo:greeting"


def stop(child):
    if child.stdin is not None:
        child.stdin.close()
    if child.poll() is None:
        try:
            child.wait(timeout=2)
        except TimeoutExpired:
            child.kill()
            child.wait(timeout=2)
    if child.stdout is not None:
        child.stdout.close()


def read_listener(child):
    with DefaultSelector() as ready:
        ready.register(child.stdout, EVENT_READ)
        if not ready.select(timeout=5):
            raise RuntimeError("The child did not report its listener")
        line = child.stdout.readline().decode().strip()
    if not line.startswith(f"listening {HOST}:"):
        raise RuntimeError(f"Expected a loopback listener, got {line!r}")
    addr = line.split()[1]
    if not 1 <= int(addr.rsplit(":", 1)[1]) <= 65535:
        raise RuntimeError(f"Missing assigned port: {addr}")
    return addr


def client(peers, *args):
    command = [str(BIN / "ballot-client"), "--nodes", peers, *args]
    result = run(command, text=True, capture_output=True, timeout=8, check=True)
    return result.stdout.strip()


def main():
    with TemporaryDirectory(prefix="ballot-loopback-") as scratch, ExitStack() as stack:
        nodes = {}
        for node_id in range(1, 4):
            child = Popen(
                [str(BIN / "ballot-node"), "--id", str(node_id),
                 "--listen", f"{HOST}:0", "--peers-stdin",
                 "--data-dir", str(Path(scratch) / f"n{node_id}")],
                stdin=PIPE, stdout=PIPE, bufsize=0,
            )
            stack.callback(stop, child)
            nodes[node_id] = (child, read_listener(child))

        peers = ",".join(f"{node_id}={addr}" for node_id, (_, addr) in nodes.items())
        for child, _ in nodes.values():
            child.stdin.write(f"peers {peers}\n".encode())
            child.stdin.flush()

        print("Ballot: three TCP nodes on loopback (OS-assigned ports)", flush=True)
        got = client(peers, "put", KEY, "hello")
        if got != "OK":
            raise RuntimeError(f"Unexpected put reply: {got!r}")
        print(f"put {KEY} hello -> {got}", flush=True)
        got = client(peers, "get", KEY)
        if got != "hello":
            raise RuntimeError(f"Unexpected get reply: {got!r}")
        print(f"get {KEY} -> {got}", flush=True)

        # Simulate one node disappearing. The retained majority can still write.
        stop(nodes[1][0])
        print("stopped n1; two of three nodes remain", flush=True)
        got = client(peers, "put", KEY, "still-here")
        if got != "OK":
            raise RuntimeError(f"Unexpected majority put reply: {got!r}")
        print(f"put {KEY} still-here -> {got}", flush=True)
        got = client(peers, "get", KEY)
        if got != "still-here":
            raise RuntimeError(f"Unexpected majority get reply: {got!r}")
        print(f"get {KEY} -> {got}", flush=True)

        print("PASS: writes and reads worked with one node stopped.", flush=True)
    print("Demo processes and temporary data are gone.", flush=True)


if __name__ == "__main__":
    main()
