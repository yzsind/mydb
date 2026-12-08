"""Bounded-memory request telemetry for long real-protocol DDL workloads."""

from collections import Counter, defaultdict
import json
import math
import threading


class Histogram:
    def __init__(self):
        self.buckets = Counter()
        self.count = self.over_100 = self.over_1000 = 0
        self.maximum = 0

    def add(self, milliseconds):
        us = max(0, round(milliseconds * 1000))
        bucket = us if us <= 10000 else 10000 + math.ceil(math.log(us / 10000) / math.log(1.01))
        self.buckets[bucket] += 1
        self.count += 1
        self.maximum = max(self.maximum, milliseconds)
        self.over_100 += milliseconds > 100
        self.over_1000 += milliseconds > 1000

    def summary(self):
        if not self.count:
            return {"count": 0}
        result = {"count": self.count, "max_ms": round(self.maximum, 3),
                  "over_100ms": self.over_100, "over_1s": self.over_1000}
        for name, fraction in (("p50_ms", .5), ("p95_ms", .95), ("p99_ms", .99)):
            rank, seen = int((self.count - 1) * fraction) + 1, 0
            for bucket, count in sorted(self.buckets.items()):
                seen += count
                if seen >= rank:
                    upper = bucket if bucket <= 10000 else 10000 * 1.01 ** (bucket - 10000)
                    result[name] = round(upper / 1000, 3)
                    break
        result["quantile_relative_error_bound"] = .01
        return result


class RequestRecorder:
    def __init__(self, path):
        self.path = str(path)
        self.file = path.open("w", buffering=1024 * 1024)
        self.lock = threading.Lock()
        self.histograms = defaultdict(Histogram)
        self.outcomes = Counter()
        self.seconds = defaultdict(Counter)
        self.count = 0
        self.start = self.end = None
        self.progress = Counter()
        self.last = {}
        self.gaps = Counter()

    def begin_ddl(self, when):
        with self.lock:
            self.start = when

    def end_ddl(self, when):
        with self.lock:
            self.end = when
            for role in ("write", "read", "dml"):
                self.gaps[role] = max(self.gaps[role], when - self.last.get(role, self.start))

    def append(self, sample):
        with self.lock:
            self.count += 1
            phase, role = sample["phase"], sample["role"]
            dml = sample["kind"] in ("INSERT", "UPDATE", "DELETE")
            self.histograms[phase, role].add(sample["ms"])
            if dml:
                self.histograms[phase, "dml"].add(sample["ms"])
            if sample["code"] == 0:
                self.outcomes[sample["kind"]] += 1
                self.seconds[int(sample["end"])]["dml" if dml else role] += 1
                if self.start is not None and sample["start"] >= self.start and (self.end is None or sample["end"] <= self.end):
                    self.progress[role] += 1
                    if dml:
                        self.progress["dml"] += 1
                    for key in ([role, "dml"] if dml else [role]):
                        self.gaps[key] = max(self.gaps[key], sample["end"] - self.last.get(key, self.start))
                        self.last[key] = max(self.last.get(key, self.start), sample["end"])
            # Keep every slow/error request and periodic fast examples.
            # Histograms and one-second throughput cover every request.
            if sample["ms"] >= 50 or sample["code"] != 0 or self.count % 1000 == 0:
                self.file.write(json.dumps(sample) + "\n")

    def summary(self, phase, role):
        return self.histograms[phase, role].summary()

    def finish(self):
        self.file.close()
        return {"sampled_requests": self.path, "total_requests": self.count,
                "throughput_seconds": dict(self.seconds), "outcomes": dict(self.outcomes),
                "histograms": {f"{phase}/{role}": histogram.summary() for (phase, role), histogram in self.histograms.items()},
                "note": "Every slow/error request and every 1000th fast request; all requests counted in histograms."}


class ObservationRecorder:
    def __init__(self, path):
        self.path = str(path)
        self.file = path.open("w", buffering=1024 * 1024)
        self.latest = None
        self.saved = 0
        self.last_saved = 0
        self.signature = None

    def append(self, item):
        signature = (tuple((r[0], r[1], r[4]) for r in item["jobs"]),
                     tuple(sorted(set((r[0], r[2]) for r in item["mdl"]))))
        self.latest = item
        if signature != self.signature or item["at"] - self.last_saved >= 1:
            self.file.write(json.dumps(item) + "\n")
            self.signature, self.last_saved = signature, item["at"]
            self.saved += 1

    def __bool__(self):
        return self.latest is not None

    def __getitem__(self, key):
        assert key == -1
        return self.latest

    def finish(self):
        self.file.close()
        return {"observations": self.path, "saved": self.saved}
