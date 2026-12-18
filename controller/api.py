import sys
import os
from typing import Optional

from fastapi import FastAPI, Query
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import FileResponse
from pydantic import BaseModel

# Ensure local imports work regardless of working directory
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from orchestrator import AutonomousOrchestrator

app = FastAPI(title="K8s Carbon-Resilient Orchestrator API", version="1.0.0")

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["*"],
    allow_headers=["*"],
)

orch = AutonomousOrchestrator(min_replicas=1, max_replicas=6, dry_run=True)


class ModeConfig(BaseModel):
    dry_run: bool


@app.get("/")
def serve_dashboard():
    dashboard_path = os.path.join(
        os.path.dirname(os.path.dirname(os.path.abspath(__file__))),
        "dashboard",
        "index.html",
    )
    return FileResponse(dashboard_path)


@app.get("/api/deployments")
def get_deployments(namespace: str = Query("default")):
    return {"namespace": namespace, "deployments": orch.list_deployments(namespace)}


@app.post("/api/config/mode")
def set_mode(cfg: ModeConfig):
    orch.dry_run = cfg.dry_run
    return {"dry_run": orch.dry_run}


@app.get("/api/step")
def run_cycle(
    deployment: str = Query("sample-app"),
    namespace: str = Query("default"),
    grid_mode: str = Query("auto"),
):
    snap, dec = orch.evaluate_and_act(
        deployment_name=deployment,
        namespace=namespace,
        grid_mode=grid_mode,
    )
    return {
        "dry_run": orch.dry_run,
        "snapshot": snap.to_dict(),
        "decision": dec.to_dict(),
    }


@app.get("/api/decisions")
def get_decisions(limit: int = Query(20)):
    items = [d.to_dict() for d in orch.decision_log[-limit:]]
    items.reverse()
    return {"decisions": items}