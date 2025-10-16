#!/usr/bin/env python3
"""
Time-Series Analytics Engine - ts_analytics.py

- Ingest streaming numeric time-series
- Windowed aggregation, rolling stats, anomaly detection (z-score)
- Simple HTTP metrics endpoint (Flask optional) — CLI demo by default

Run:
    python3 src/ts_analytics.py
"""

import time
import math
import threading
from collections import deque, defaultdict
from http.server import BaseHTTPRequestHandler, HTTPServer
import json
import random

WINDOW_MS = 60_000  # 60s windows for rolling stats

class Series:
    def __init__(self, name, window_ms=WINDOW_MS):
        self.name = name
        self.window_ms = window_ms
        self.data = deque()  # (ts_ms, value)
        self.lock = threading.Lock()

    def insert(self, ts_ms, value):
        with self.lock:
            self.data.append((ts_ms, float(value)))
            self._cleanup(ts_ms)

    def _cleanup(self, now_ms):
        cutoff = now_ms - self.window_ms
        while self.data and self.data[0][0] < cutoff:
            self.data.popleft()

    def stats(self):
        with self.lock:
            if not self.data:
                return {"count": 0}
            vals = [v for (_, v) in self.data]
            n = len(vals)
            mean = sum(vals) / n
            var = sum((x - mean) ** 2 for x in vals) / n
            std = math.sqrt(var)
            mn = min(vals); mx = max(vals)
            return {"count": n, "mean": mean, "std": std, "min": mn, "max": mx}

    def detect_anomaly(self, value, z_thresh=3.0):
        s = self.stats()
        if s.get("count", 0) < 5:
            return False, 0.0
        z = (value - s["mean"]) / (s["std"] or 1e-9)
        return abs(z) > z_thresh, z

class TSAnalytics:
    def __init__(self):
        self.series = defaultdict(Series)

    def ingest(self, name, value, ts_ms=None):
        if ts_ms is None: ts_ms = int(time.time() * 1000)
        if name not in self.series:
            self.series[name] = Series(name)
        s = self.series[name]
        s.insert(ts_ms, value)
        is_anom, z = s.detect_anomaly(value)
        if is_anom:
            print(f"[ALERT] Series={name} value={value} z={z:.2f} ts={ts_ms}")

    def snapshot(self):
        out = {}
        for name, s in self.series.items():
            out[name] = s.stats()
        return out

# Simple HTTP server to expose metrics (optional)
class MetricsHandler(BaseHTTPRequestHandler):
    engine = None
    def do_GET(self):
        if self.path != "/metrics":
            self.send_response(404); self.end_headers(); return
        out = self.engine.snapshot()
        b = json.dumps(out, indent=2).encode()
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(b)))
        self.end_headers()
        self.wfile.write(b)

def demo_stream(engine):
    # simulate two sensors, with occasional spikes
    base = {"sensor.temperature": 25.0, "sensor.load": 0.2}
    while True:
        for k, v in base.items():
            val = v + (random.random() - 0.5) * (1.0 if "temperature" in k else 0.1)
            # occasional spike
            if random.random() < 0.02:
                val += (10 if "temperature" in k else 1.0)
            engine.ingest(k, val)
        time.sleep(0.5)

def main():
    eng = TSAnalytics()
    # start demo stream in background
    t = threading.Thread(target=demo_stream, args=(eng,), daemon=True)
    t.start()
    # start HTTP metrics server
    MetricsHandler.engine = eng
    server = HTTPServer(("0.0.0.0", 8000), MetricsHandler)
    print("Metrics endpoint: http://0.0.0.0:8000/metrics")
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        print("Shutting down...")

if __name__ == "__main__":
    main()
