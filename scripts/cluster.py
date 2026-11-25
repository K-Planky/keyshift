#!/usr/bin/env python3
"""Single-machine demo lifecycle (Linux, Python 3.9+)."""

import argparse
from contextlib import ExitStack
import fcntl
from ipaddress import IPv4Address
import json
import os
from pathlib import Path
import select
import signal
import subprocess
import sys
import time
from uuid import uuid4


ROOT = Path(__file__).resolve().parents[1]
ROLES = ("storage-node", "coordinator", "router", "cluster-ctl")
OWNER_ENV = "KEYSHIFT_LAUNCH_OWNER"
READY_TIMEOUT = 5
STOP_TIMEOUT = 3
interrupted = False


def note_interrupt(_signal, _frame):
    # Defer cancellation until a child has been recorded; don't interrupt Popen.
    global interrupted
    interrupted = True


def check_interrupt():
    if interrupted:
        raise RuntimeError("interrupted")


def address(config, port):
    return f"{config['host']}:{port}"


def owner_tag(owner, name):
    return f"{owner}:{name}"


def owned_pidfd(path, owner):
    pid = int(path.read_text())
    if pid <= 1:
        raise ValueError(f"invalid PID in {path}")
    try:
        fd = os.pidfd_open(pid)
    except ProcessLookupError:
        return None
    try:
        env = Path(f"/proc/{pid}/environ").read_bytes().split(b"\0")
        if f"{OWNER_ENV}={owner_tag(owner, path.stem)}".encode() in env:
            return fd
    except (FileNotFoundError, ProcessLookupError, PermissionError):
        pass
    except BaseException:
        os.close(fd)
        raise
    os.close(fd)
    print(f"Ignoring stale PID {pid} in {path}", file=sys.stderr)
    return None


def send(fd, sig):
    try:
        signal.pidfd_send_signal(fd, sig)
    except ProcessLookupError:
        pass


def wait_exited(fd, deadline):
    poller = select.poll()
    poller.register(fd, select.POLLIN)
    return bool(poller.poll(max(0, int((deadline - time.monotonic()) * 1000))))


def stop_processes(paths, owner):
    with ExitStack() as stack:
        live = []
        for path in paths:
            fd = owned_pidfd(path, owner)
            if fd is None:
                path.unlink()
            else:
                stack.callback(os.close, fd)
                live.append((path, fd))
        # PID reuse cannot redirect these signals. CONT lets a paused router
        # handle its pending TERM. Stop all roles before waiting on any one.
        for _, fd in live:
            send(fd, signal.SIGTERM)
            send(fd, signal.SIGCONT)
        deadline = time.monotonic() + STOP_TIMEOUT
        pending = [(path, fd) for path, fd in live if not wait_exited(fd, deadline)]
        for path, fd in pending:
            print(f"Force-stopping {path.stem} after SIGTERM deadline", file=sys.stderr)
            send(fd, signal.SIGKILL)
        deadline = time.monotonic() + STOP_TIMEOUT
        stuck = []
        for path, fd in live:
            if wait_exited(fd, deadline):
                path.unlink()
            else:
                stuck.append(str(path))
        if stuck:
            raise RuntimeError(f"processes did not exit: {', '.join(stuck)}")


def spawn(directory, config, role, name, listen, *args):
    check_interrupt()
    pidfile = directory / f"{name}.pid"
    log = directory / f"{name}.log"
    # The runtime lock makes this check and registration exclusive.
    if pidfile.exists():
        raise RuntimeError(f"{name} is already registered in {directory}")
    child = None
    try:
        with log.open("wb") as log_output:
            child = subprocess.Popen(
                [str(Path(config["bin_dir"]) / role), "--listen", listen, *args],
                stdin=subprocess.DEVNULL,
                stdout=log_output,
                stderr=subprocess.STDOUT,
                env={**os.environ, OWNER_ENV: owner_tag(config["owner"], name)},
                start_new_session=True,
            )
        pidfile.write_text(f"{child.pid}\n")
        # Each binary emits this line only after its own startup checks;
        # unlike a TCP connect, it cannot be satisfied by an old listener.
        marker = f"{role} listening {listen}".encode()
        deadline = time.monotonic() + READY_TIMEOUT
        while time.monotonic() < deadline:
            check_interrupt()
            if child.poll() is not None:
                raise RuntimeError(f"{role} at {listen} exited {child.returncode}; see {log}")
            if marker in log.read_bytes().splitlines():
                return
            time.sleep(0.05)
        raise RuntimeError(f"{role} at {listen} not ready; see {log}")
    except BaseException:
        if child is not None:
            child.kill()
            child.wait()
        pidfile.unlink(missing_ok=True)
        raise


def start(directory, state, args):
    initial_ports = [
        args.coordinator_port,
        *range(args.node_base_port, args.node_base_port + 3),
        *range(args.router_base_port, args.router_base_port + 2),
    ]
    ports = [*initial_ports, args.join_base_port]
    if any(not 1 <= port <= 65535 for port in ports) or len(set(ports)) != len(ports):
        raise ValueError("initial ports and first join port must be distinct and in 1..65535")
    if not 1 <= args.vnodes <= 250_000:
        raise ValueError("--vnodes must be in 1..250000 for three initial nodes and a join")
    if args.host.is_unspecified or args.host.is_multicast or int(args.host) == 0xFFFFFFFF:
        raise ValueError("--host must be a reachable local IPv4 address, not wildcard or multicast")
    if state.exists() or any(directory.glob("*.pid")):
        raise RuntimeError(f"{directory} already has runtime state; stop it first")
    bin_dir = args.bin_dir.resolve()
    for role in ROLES:
        if not (bin_dir / role).is_file() or not os.access(bin_dir / role, os.X_OK):
            raise RuntimeError(f"missing executable {bin_dir / role}; build the binaries first")
    config = dict(
        owner=uuid4().hex,
        host=str(args.host),
        bin_dir=str(bin_dir),
        vnodes=args.vnodes,
        join_base_port=args.join_base_port,
        initial_ports=initial_ports,
    )
    # Write ownership before spawning anything, so an incomplete start can be stopped.
    state.write_text(json.dumps(config) + "\n")
    try:
        nodes = []
        for index, node_id in enumerate(("alpha", "beta", "gamma")):
            listen = address(config, args.node_base_port + index)
            spawn(directory, config, "storage-node", f"node-{node_id}", listen, "--id", node_id)
            nodes.extend(("--node", node_id, listen, str(args.vnodes)))
        coordinator = address(config, args.coordinator_port)
        spawn(directory, config, "coordinator", "coordinator", coordinator, *nodes)
        status = subprocess.check_output(
            [bin_dir / "cluster-ctl", "--coordinator", coordinator, "status"],
            stdin=subprocess.DEVNULL, text=True, timeout=READY_TIMEOUT,
        )
        for port in range(args.router_base_port, args.router_base_port + 2):
            spawn(directory, config, "router", f"router-{port}", address(config, port),
                  "--coordinator", coordinator)
        check_interrupt()
        (directory / ".ready").touch()
        print(status, end="")
        print(f"routers {address(config, args.router_base_port)} "
              f"{address(config, args.router_base_port + 1)}; PID files and logs: {directory}")
    except BaseException:
        stop_cluster(directory, state, config)
        raise


def start_node(directory, config):
    if not (directory / ".ready").is_file():
        raise RuntimeError(f"cluster kept in {directory} is not ready; start it first")
    seq = os.environ.get("MRC_NODE_SEQ", "1")
    if not seq.isascii() or not seq.isdecimal() or len(seq) > 5 or int(seq) < 1:
        raise ValueError("MRC_NODE_SEQ must be a positive decimal sequence number (1..65535)")
    port = config["join_base_port"] + int(seq) - 1
    if port > 65535 or port in config["initial_ports"]:
        raise ValueError(f"MRC_NODE_SEQ={seq} selects invalid or reserved port {port}")
    listen = address(config, port)
    node_id = f"extra-{int(seq)}"
    spawn(directory, config, "storage-node", f"node-{node_id}", listen,
          "--id", node_id, "--vnodes", str(config["vnodes"]))
    print(listen, flush=True)


def stop_cluster(directory, state, config):
    (directory / ".ready").unlink(missing_ok=True)
    stop_processes(sorted(directory.glob("*.pid")), config["owner"])
    state.unlink()


def check_pidfds():
    if not hasattr(os, "pidfd_open") or not hasattr(signal, "pidfd_send_signal"):
        raise RuntimeError("the demo harness requires Linux pidfds and Python 3.9+")
    fd = os.pidfd_open(os.getpid())
    try:
        signal.pidfd_send_signal(fd, 0)
    finally:
        os.close(fd)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--run-dir", type=Path, default=ROOT / "run")
    commands = parser.add_subparsers(dest="command", required=True)
    launch = commands.add_parser("start", help="start a fresh coordinator, three nodes and two routers")
    launch.add_argument("--bin-dir", type=Path, default=ROOT / "target/release")
    launch.add_argument("--host", type=IPv4Address, default="127.0.0.1")
    launch.add_argument("--coordinator-port", type=int, default=7000)
    launch.add_argument("--node-base-port", type=int, default=7001)
    launch.add_argument("--router-base-port", type=int, default=6379)
    launch.add_argument("--join-base-port", type=int, default=7004)
    launch.add_argument("--vnodes", type=int, default=128)
    commands.add_parser("start-node", help="start an empty node at join base port + MRC_NODE_SEQ - 1")
    commands.add_parser("stop", help="stop every managed process (discards all in-memory data)")
    args = parser.parse_args()
    directory = args.run_dir.resolve()
    state = directory / ".cluster.json"
    try:
        # Check support before launching processes that the harness must later stop.
        check_pidfds()
        signal.signal(signal.SIGINT, note_interrupt)
        signal.signal(signal.SIGTERM, note_interrupt)
        directory.mkdir(parents=True, exist_ok=True, mode=0o700)
        with (directory / ".lock").open("a") as lock:
            fcntl.flock(lock, fcntl.LOCK_EX)
            check_interrupt()
            if args.command == "start":
                start(directory, state, args)
            elif state.is_file():
                config = json.loads(state.read_text())
                if args.command == "start-node":
                    start_node(directory, config)
                else:
                    stop_cluster(directory, state, config)
            elif args.command == "start-node":
                raise RuntimeError(f"no managed cluster in {directory}; start it first")
    except (OSError, ValueError, RuntimeError, subprocess.SubprocessError) as error:
        print(f"{args.command}: {error}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
