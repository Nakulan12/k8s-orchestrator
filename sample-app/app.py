import hashlib
import os
import time
from fastapi import FastAPI, Query
from prometheus_fastapi_instrumentator import Instrumentator

app = FastAPI(title="Cloud-Native Target Microservice")

# Expose /metrics endpoint for Prometheus scraping
Instrumentator().instrument(app).expose(app)


@app.get("/health")
def health_check():
    return {
        "status": "healthy",
        "pod": os.getenv("HOSTNAME", "local"),
        "timestamp": time.time(),
    }


@app.get("/work")
def simulate_workload(intensity: int = Query(default=15000, ge=100, le=500000)):
    start = time.perf_counter()
    digest = b"seed-payload"
    for _ in range(intensity):
        digest = hashlib.sha256(digest).digest()
    elapsed_ms = round((time.perf_counter() - start) * 1000, 2)
    return {
        "status": "ok",
        "pod": os.getenv("HOSTNAME", "local"),
        "intensity": intensity,
        "processing_ms": elapsed_ms,
    }
