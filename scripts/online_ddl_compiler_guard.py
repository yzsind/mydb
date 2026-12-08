"""Opt-in compiler isolation for a measurement window, with EOF recovery."""

import json
import os
from pathlib import Path
import select
import signal
import subprocess
import sys
import time


def inventory():
    output = subprocess.check_output(
        ["ps", "-ww", "-axo", "pid=,stat=,lstart=,comm="], text=True, timeout=10
    )
    result = {}
    for line in output.splitlines():
        parts = line.split(None, 7)
        if len(parts) != 8 or not parts[0].isdigit():
            continue
        result[int(parts[0])] = {
            "pid": int(parts[0]), "status": parts[1],
            "started": " ".join(parts[2:7]), "executable": parts[7],
        }
    return result


def same_process(first, second):
    return second is not None and all(
        first[key] == second[key] for key in ("pid", "started", "executable")
    )


def publish(path, state):
    temporary = path.with_suffix(".tmp")
    temporary.write_text(json.dumps(state, indent=2))
    temporary.replace(path)


def restore(records):
    current = inventory()
    for record in records:
        if same_process(record, current.get(record["pid"])):
            try:
                os.kill(record["pid"], signal.SIGCONT)
            except ProcessLookupError:
                pass


def guardian(path, maximum_seconds, allowed_pids=None):
    paused = {}
    state = {"guardian_pid": os.getpid(), "ready": False, "paused": [], "events": []}

    def terminate(_signal, _frame):
        raise SystemExit("guardian interrupted")

    signal.signal(signal.SIGTERM, terminate)
    signal.signal(signal.SIGINT, terminate)
    deadline = time.monotonic() + maximum_seconds
    try:
        while time.monotonic() < deadline:
            changed = False
            for pid, process in inventory().items():
                # Match the executable, never a shell command containing its name.
                if Path(process["executable"]).name != "rustc":
                    continue
                if allowed_pids is not None and pid not in allowed_pids:
                    continue
                if "T" in process["status"]:
                    continue
                if pid not in paused or not same_process(paused[pid], process):
                    paused[pid] = process
                    state["paused"] = list(paused.values())
                    state["events"].append({"event": "pause", "at": time.time(), **process})
                    # Persist the identity before stopping it, for parent-side recovery.
                    publish(path, state)
                try:
                    os.kill(pid, signal.SIGSTOP)
                except ProcessLookupError:
                    pass
                changed = True
            if changed or not state["ready"]:
                state["ready"] = True
                publish(path, state)
            readable, _, _ = select.select([sys.stdin.buffer], [], [], .5)
            if readable and not os.read(sys.stdin.fileno(), 1):
                state["reason"] = "measurement pipe closed"
                break
        else:
            state["reason"] = "maximum lease expired"
    finally:
        restore(paused.values())
        state.update(finished=True, finished_at=time.time(), paused=[])
        publish(path, state)


class CompilerPauseGuard:
    def __init__(self, path, maximum_seconds, allowed_pids=None):
        self.path = Path(path)
        self.maximum_seconds = maximum_seconds
        self.allowed_pids = allowed_pids
        self.process = None

    def start(self):
        scope = "all" if self.allowed_pids is None else ",".join(map(str, self.allowed_pids))
        self.path.unlink(missing_ok=True)
        with self.path.with_suffix(".log").open("wb") as log:
            self.process = subprocess.Popen(
                [sys.executable, str(Path(__file__).resolve()), str(self.path),
                 str(self.maximum_seconds), scope],
                stdin=subprocess.PIPE, stdout=log, stderr=log,
                close_fds=True, start_new_session=True,
            )
        try:
            deadline = time.monotonic() + 20
            while time.monotonic() < deadline:
                if self.process.poll() is not None:
                    raise RuntimeError("compiler guardian exited before measurement")
                if self.path.exists() and json.loads(self.path.read_text()).get("ready"):
                    return self
                time.sleep(.02)
            raise RuntimeError("compiler guardian did not become ready")
        except BaseException:
            self.close()
            raise

    def close(self):
        if self.process is None:
            return
        exited_early = self.process.poll() is not None
        try:
            self.process.stdin.close()
        except BrokenPipeError:
            pass
        try:
            self.process.wait(timeout=20)
        except subprocess.TimeoutExpired:
            # Identity checks prevent resuming a different process after PID reuse.
            if self.path.exists():
                restore(json.loads(self.path.read_text()).get("paused", []))
            self.process.terminate()
            self.process.wait(timeout=10)
        reason = None
        if self.path.exists():
            state = json.loads(self.path.read_text())
            reason = state.get("reason")
            if state.get("paused"):
                restore(state["paused"])
        returncode = self.process.returncode
        self.process = None
        if exited_early or returncode or reason != "measurement pipe closed":
            raise RuntimeError("compiler isolation ended before the measurement window closed")

    def __enter__(self):
        return self.start()

    def __exit__(self, *_error):
        self.close()


if __name__ == "__main__":
    scope = None if sys.argv[3] == "all" else set(map(int, sys.argv[3].split(",")))
    guardian(Path(sys.argv[1]), float(sys.argv[2]), scope)
