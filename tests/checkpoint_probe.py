"""Measure the running Compose stack. Worker disruption requires explicit opt-in."""
import json
import subprocess
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone


def docker(*args):
    return subprocess.check_output(["docker", *args], text=True, timeout=20).strip()


def worker():
    container = docker("compose", "ps", "-q", "spark-worker")
    if len(container.splitlines()) != 1:
        raise RuntimeError("Expected exactly one running Compose spark-worker")
    state = json.loads(docker("inspect", "--format", "{{json .State}}", container))
    if not state["Running"]:
        raise RuntimeError("Spark worker is not running")
    return container, state["StartedAt"]


def restart_worker(before):
    if worker() != before:
        raise RuntimeError("Worker changed before the recovery test")
    killed_at = datetime.now(timezone.utc).isoformat()
    try:
        docker("kill", "--signal=KILL", before[0])
    finally:
        # Also restore the service if Docker acknowledged the kill late.
        docker("compose", "start", "spark-worker")
    after = worker()
    if after[1] == before[1]:
        raise RuntimeError("No change in worker start time")
    return {"verified_utc": datetime.now(timezone.utc).isoformat(), "kill_requested_utc": killed_at, "worker_id": before[0],
            "started_before": before[1], "started_after": after[1]}


def ledger_complete(client, key, expected):
    # BITPOS without an end treats the tail as zero padding, even for 0xff.
    return client.bitcount(key) == expected and client.bitpos(key, 0) == expected


class Probe:
    def __init__(self, target):
        self.target = target
        self.duration = 600 if target == 5000 else 300
        self.samples = []
        self.future = None
        self.window = None
        self.pool = ThreadPoolExecutor(max_workers=1)
        self.before = worker() if target == 5000 else None

    def tick(self, elapsed, client, key, delivered):
        if elapsed < 30 or (self.samples and elapsed - self.samples[-1]["s"] < 10):
            return
        current = {"s": elapsed, "processed": int(client.get(key) or 0),
                   "delivered": delivered, "utc": datetime.now(timezone.utc).isoformat()}
        if self.samples:
            last = self.samples[-1]
            current["stream_eps"] = (current["processed"] - last["processed"]) / (elapsed - last["s"])
        self.samples.append(current)
        first = self.samples[0]
        span = elapsed - first["s"]
        if self.window is None and span >= self.duration:
            self.window = {"seconds": span, "target_eps": self.target,
                           "stream_eps": (current["processed"] - first["processed"]) / span,
                           "kafka_eps": (delivered - first["delivered"]) / span}
            if self.target == 5000 and self.before and min(self.window["stream_eps"], self.window["kafka_eps"]) >= self.target:
                self.future = self.pool.submit(restart_worker, self.before)

    def finish(self, result):
        result.update(samples=self.samples, steady_window=self.window)
        passed = bool(self.window and min(self.window["stream_eps"], self.window["kafka_eps"]) >= self.target)
        if self.before:
            recovered = False
            if self.future:
                try:
                    fault = self.future.result()
                    result["fault"] = fault
                    # Require new traffic and sink progress after the restart.
                    post = [s for s in self.samples if s["utc"] > fault["verified_utc"]]
                    recovered = (len(post) >= 2 and post[-1]["processed"] > post[0]["processed"]
                                 and post[-1]["delivered"] > post[0]["delivered"]
                                 and result["all_ids_seen"] and result["pipeline_pass"])
                except Exception as exc:
                    result["fault_error"] = str(exc)
            result["recovery_pass"] = recovered
            passed = passed and recovered
        result["pass"] = result["pass"] and passed


class RecoveryDiagnostic(Probe):
    """Exercise recovery separately without awarding either checkpoint."""

    def __init__(self):
        super().__init__(1000)
        self.before = worker()

    def tick(self, elapsed, client, key, delivered):
        super().tick(elapsed, client, key, delivered)
        if self.future is None and self.samples and self.samples[-1]["processed"] > 0:
            self.future = self.pool.submit(restart_worker, self.before)

    def finish(self, result):
        result.update(samples=self.samples, recovery_verified=False)
        if self.future:
            try:
                fault = self.future.result()
                result["fault"] = fault
                post = [s for s in self.samples if s["utc"] > fault["verified_utc"]]
                result["recovery_verified"] = (
                    len(post) >= 2 and post[-1]["processed"] > post[0]["processed"]
                    and post[-1]["delivered"] > post[0]["delivered"]
                    and result["all_ids_seen"] and result["processing_errors"] == 0
                    and result["delivered"] == result["processed"] == result["attempted"]
                )
            except Exception as exc:
                result["fault_error"] = str(exc)
        result["pass"] = result["pass"] and result["recovery_verified"]
