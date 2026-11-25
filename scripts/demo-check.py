"""Read-only checks for scripts/demo's fixed local topology."""

import json
import os
import socket
import sys
from pathlib import Path

import cluster


DIRECTORY = cluster.ROOT / "run/demo"
INITIAL = [7000, 7001, 7002, 7003, 6379, 6380]
JOIN = 7004
HOST = "127.0.0.1"


def preflight():
    cluster.check_pidfds()
    if (DIRECTORY / ".cluster.json").exists() or any(DIRECTORY.glob("*.pid")):
        raise RuntimeError(f"Runtime state in {DIRECTORY}; inspect before explicitly stopping the demo.")
    for port in [*INITIAL, JOIN]:
        with socket.socket() as sock:
            sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
            try:
                sock.bind((HOST, port))
                sock.listen()
            except OSError as error:
                raise RuntimeError(f"Cannot use {HOST}:{port}: {error}") from error


def ready():
    if not (DIRECTORY / ".ready").is_file():
        raise RuntimeError("Start the demo cluster first.")
    config = json.loads((DIRECTORY / ".cluster.json").read_text())
    if (config["host"], config["initial_ports"], config["join_base_port"], config["vnodes"]) != (
        HOST, INITIAL, JOIN, 128
    ):
        raise RuntimeError("Cluster in run/demo uses a different topology; use its launcher directly.")
    fd = cluster.owned_pidfd(DIRECTORY / "coordinator.pid", config["owner"])
    if fd is None:
        raise RuntimeError("Demo coordinator is not running or its PID record is stale.")
    os.close(fd)


if __name__ == "__main__":
    try:
        {"preflight": preflight, "ready": ready}[sys.argv[1]]()
    except (OSError, ValueError, KeyError, RuntimeError) as error:
        sys.exit(f"demo: {error}")
