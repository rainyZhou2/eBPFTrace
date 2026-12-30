import math
import statistics


class ScaleRun:
    def __init__(self, rows, trials, windows, *, buffered_burst=False):
        if not (2 <= rows <= 50_000 and 5 <= trials <= 200 and 1 <= windows <= min(16, rows)):
            raise ValueError("invalid scale dimensions")
        if buffered_burst and (windows != 1 or rows > 16384):
            raise ValueError("burst requires one target and at most 8192 events per sender")
        self.reference = not buffered_burst and (rows, trials, windows) == (10_000, 200, 1)
        self.trials = trials
        self.windows = windows
        self.last_end = 0
        self.retries = 0
        self.arrivals = []
        self.elapsed = []

    def record(self, begin, end, arrivals, elapsed, retries):
        if (not self.last_end <= begin < end or len(self.arrivals) >= self.trials or
                len(arrivals) != self.windows or len(elapsed) != self.windows or retries < 0):
            raise ValueError("overlapping window or invalid trial")
        if any(not 0 <= wait <= total or not math.isfinite(total) for wait, total in zip(arrivals, elapsed)):
            raise ValueError("invalid trial duration")
        self.last_end = end
        self.retries += retries
        self.arrivals.append(max(arrivals))
        self.elapsed.append(max(elapsed))

    def summary(self):
        if len(self.arrivals) != self.trials:
            raise ValueError("incomplete scale run")
        result = dict(samples=self.trials, reference_profile=self.reference, delivery_retries=self.retries)
        for prefix, durations in (("", self.arrivals), ("end_to_end_", self.elapsed)):
            ordered = sorted(durations)
            result[prefix + "median_ms"] = statistics.median(ordered)
            for p in (95, 99):
                result[f"{prefix}p{p}_ms"] = ordered[(p * self.trials - 1) // 100]
        return result
