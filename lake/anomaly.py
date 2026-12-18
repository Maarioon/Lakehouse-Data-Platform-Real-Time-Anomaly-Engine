"""Rolling z-score anomaly detection per key."""
from __future__ import annotations

import math
from collections import defaultdict, deque


class Detector:
    def __init__(self, window: int = 50, min_samples: int = 10, threshold: float = 3.0):
        self.window, self.min_samples, self.threshold = window, min_samples, threshold
        self.hist = defaultdict(lambda: deque(maxlen=window))

    def observe(self, key: str, value: float) -> bool:
        h = self.hist[key]
        flagged = False
        if len(h) >= self.min_samples:
            mean = sum(h) / len(h)
            sd = math.sqrt(sum((x - mean) ** 2 for x in h) / len(h))
            flagged = (abs(value - mean) / sd > self.threshold) if sd > 0 else value != mean
        if not flagged:          # anomalies do not pollute the baseline
            h.append(value)
        return flagged
