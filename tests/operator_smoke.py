"""Optional Linux process smoke test; build --release and free the demo ports first."""

import os
from pathlib import Path
import select
import signal
import subprocess
import tempfile


def run(*args, **kwargs):
    result = subprocess.run(args, text=True, capture_output=True, timeout=15, **kwargs)
    assert result.returncode == 0, (args, result.stdout, result.stderr)
    return result.stdout


def redis(port, *args):
    return run("redis-cli", "-e", "--raw", "-p", str(port), *args)


def smoke(directory):
    harness = ("./scripts/cluster.py", "--run-dir", directory)
    ctl = ("./target/release/cluster-ctl", "--coordinator", "127.0.0.1:7000")
    unrelated = subprocess.Popen(["sleep", "60"])
    handles = {}
    try:
        run(*harness, "start")
        status = run(*ctl, "status")
        assert status.startswith("epoch 1\nchange idle\n")
        members = [line.split()[2:] for line in status.splitlines() if line.startswith("node ")]
        assert members == [[f"127.0.0.1:{p}", "vnodes=128", "keys=0"] for p in range(7001, 7004)]
        assert redis(6379, "PING") == "PONG\n"
        assert redis(6380, "GET", "greeting") == "\n"
        assert redis(6379, "SET", "greeting", "hello") == "OK\n"
        assert redis(6380, "RPUSH", "tasks", "first", "second") == "2\n"

        def hook(seq):
            # capture_output also verifies that the child didn't inherit stdout.
            return run(*harness, "start-node", env={**os.environ, "MRC_NODE_SEQ": str(seq)})

        assert hook(1) == "127.0.0.1:7004\n"
        assert run(*ctl, "add-node", "127.0.0.1:7004") == "added 127.0.0.1:7004 at epoch 2\n"
        assert (run(*ctl, "remove-node", "127.0.0.1:7004")
                == "removed 127.0.0.1:7004 at epoch 3\n")
        status = run(*ctl, "status")
        assert status.startswith("epoch 3\nchange idle\n") and "127.0.0.1:7004" not in status
        for port in (6379, 6380):
            assert redis(port, "GET", "greeting") == "hello\n"
            assert redis(port, "LRANGE", "tasks", "0", "-1") == "first\nsecond\n"
        assert hook(2) == "127.0.0.1:7005\n"  # never added

        for path in directory.glob("*.pid"):
            pid = int(path.read_text())
            handles[path.stem] = os.pidfd_open(pid)
            if path.stem == "router-6380":
                cmdline = Path(f"/proc/{pid}/cmdline").read_bytes().split(b"\0")
                assert b"127.0.0.1:6380" in cmdline
        assert len(handles) == 8
        signal.pidfd_send_signal(handles["router-6380"], signal.SIGSTOP)
        # A stale PID record must not cause a signal to an unrelated process.
        (directory / "stale.pid").write_text(f"{unrelated.pid}\n")
        run(*harness, "stop")
        assert unrelated.poll() is None
        for name, fd in handles.items():
            poller = select.poll()
            poller.register(fd, select.POLLIN)
            assert poller.poll(0), f"{name} is still running"
        assert not list(directory.glob("*.pid"))
    finally:
        for fd in handles.values():
            os.close(fd)
        unrelated.terminate()
        unrelated.wait(timeout=3)
        run(*harness, "stop")


if __name__ == "__main__":
    with tempfile.TemporaryDirectory() as path:
        for _ in range(2):
            smoke(Path(path))
    print("Operator smoke passed twice")
