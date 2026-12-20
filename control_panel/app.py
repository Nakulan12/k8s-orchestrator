import asyncio
import csv
import io
import json
import os
import time
import uuid
from typing import Any, Dict, List, Optional

import httpx
from fastapi import FastAPI, HTTPException, Query
from fastapi.responses import FileResponse, HTMLResponse, JSONResponse, StreamingResponse
from kubernetes import client, config
from pydantic import BaseModel

import control_panel.db as db

try:
    from controller.carbon import CarbonIntelligence
except Exception:
    CarbonIntelligence = None  # type: ignore

NAMESPACE = os.getenv("K8S_NAMESPACE", "default")
SERVICES = {
    "stable": ("stable-app-svc", 8081),
    "crash": ("crash-app-svc", 8082),
    "smart": ("smart-app-svc", 8083),
}
DEPLOYMENTS = {
    "stable": "stable-app",
    "crash": "crash-app",
    "smart": "smart-app",
}

app = FastAPI(title="Carbon-Resilience Orchestrator Control Center")

# Load Kubernetes API clients (in-cluster first, local kubeconfig fallback)
try:
    config.load_incluster_config()
except Exception:
    try:
        config.load_kube_config()
    except Exception:
        pass

apps_v1 = client.AppsV1Api()
core_v1 = client.CoreV1Api()
carbon_intel = CarbonIntelligence() if CarbonIntelligence else None

# Backend-owned state
scenario_lock = asyncio.Lock()
sse_subscribers: List[asyncio.Queue] = []

STATE: Dict[str, Any] = {
    "active_scenario": None,        # BASE | CRASH | SMART | None
    "scenario_state": "IDLE",       # IDLE | VALIDATING | STARTING | RUNNING | RECOVERING | COMPLETED | FAILED | CANCELLED
    "experiment_id": None,
    "configured_users": 0,
    "active_users": 0,
    "duration_s": 0,
    "mapek_stage": "MONITOR",
    "mapek_detail": "Idle - awaiting scenario trigger",
    "last_cooldown_ts": 0.0,
    "accumulated_gco2": 0.0,
    "last_telemetry_ts": 0.0,
    "stop_requested": False,
    "target_service": None,
    "services": {
        k: {"ok": 0, "err": 0, "timeout": 0, "rps": 0.0, "avg_ms": 0.0, "latencies": [], "replicas": 0, "ready_replicas": 0}
        for k in SERVICES
    },
    "window_hits": {k: [] for k in SERVICES},
}


def broadcast_event(ev: Dict[str, Any]) -> None:
    for q in list(sse_subscribers):
        try:
            q.put_nowait(ev)
        except asyncio.QueueFull:
            pass


def log_event(category: str, message: str, status: str = "info", resource: str = "system") -> Dict[str, Any]:
    ev = db.record_event(
        category=category,
        message=message,
        status=status,
        resource=resource,
        experiment_id=STATE.get("experiment_id"),
    )
    broadcast_event(ev)
    return ev


def get_deployment_counts(dep_name: str) -> tuple[int, int]:
    try:
        dep = apps_v1.read_namespaced_deployment(name=dep_name, namespace=NAMESPACE)
        desired = int(dep.spec.replicas or 0)
        ready = int(dep.status.ready_replicas or dep.status.available_replicas or 0)
        return desired, ready
    except Exception as exc:
        print(f"[k8s] read_namespaced_deployment({dep_name}) failed: {exc}", flush=True)
        return 0, 0


def patch_deployment_scale(dep_name: str, replicas: int) -> tuple[bool, str]:
    replicas = max(1, min(6, int(replicas)))
    try:
        apps_v1.patch_namespaced_deployment_scale(
            name=dep_name,
            namespace=NAMESPACE,
            body={"spec": {"replicas": replicas}},
        )
        return True, "OK"
    except Exception as exc:
        return False, str(exc)


def read_cluster_snapshot() -> Dict[str, Any]:
    nodes_out: List[Dict[str, Any]] = []
    pods_out: List[Dict[str, Any]] = []
    healthy = True
    try:
        for n in core_v1.list_node().items:
            conds = {c.type: c.status for c in (n.status.conditions or [])}
            ready = conds.get("Ready") == "True"
            if not ready:
                healthy = False
            labels = n.metadata.labels or {}
            role = "control-plane" if "node-role.kubernetes.io/control-plane" in labels else "worker"
            nodes_out.append({
                "name": n.metadata.name,
                "role": role,
                "ready": ready,
                "cpu": (n.status.capacity or {}).get("cpu", "?"),
                "memory": (n.status.capacity or {}).get("memory", "?"),
            })
    except Exception:
        healthy = False

    try:
        for p in core_v1.list_namespaced_pod(namespace=NAMESPACE).items:
            statuses = p.status.container_statuses or []
            ready = all(cs.ready for cs in statuses) if statuses else False
            restarts = sum(int(cs.restart_count or 0) for cs in statuses)
            pods_out.append({
                "name": p.metadata.name,
                "node": p.spec.node_name or "unscheduled",
                "phase": p.status.phase or "Unknown",
                "ready": ready,
                "restarts": restarts,
            })
    except Exception:
        pass

    return {"healthy": healthy, "nodes": nodes_out, "pods": pods_out}


def get_carbon_info() -> Dict[str, Any]:
    zone = os.getenv("ELECTRICITY_MAPS_ZONE", "IN-SO")
    if carbon_intel:
        try:
            intensity, regime, source = carbon_intel.get_grid_carbon_intensity("auto")
            return {"zone": zone, "intensity": intensity, "regime": regime, "source": source}
        except Exception:
            pass
    return {"zone": zone, "intensity": 420.0, "regime": "MEDIUM", "source": "simulated-fallback"}


async def hit_service_once(client_http: httpx.AsyncClient, key: str, timeout_s: float) -> None:
    host, port = SERVICES[key]
    url = f"http://{host}.{NAMESPACE}.svc.cluster.local:{port}/"
    t0 = time.perf_counter()
    svc = STATE["services"][key]
    try:
        resp = await client_http.get(url, timeout=timeout_s)
        elapsed_ms = (time.perf_counter() - t0) * 1000.0
        svc["latencies"].append(elapsed_ms)
        if len(svc["latencies"]) > 200:
            svc["latencies"].pop(0)
        if 200 <= resp.status_code < 400:
            svc["ok"] += 1
            STATE["window_hits"][key].append(time.time())
        else:
            svc["err"] += 1
    except httpx.TimeoutException:
        svc["err"] += 1
        svc["timeout"] += 1
    except Exception:
        svc["err"] += 1


async def run_scenario_task(scenario: str, users: int, duration_s: int) -> None:
    exp_id = f"{scenario.lower()}-{uuid.uuid4().hex[:8]}"
    STATE["experiment_id"] = exp_id
    STATE["active_scenario"] = scenario
    STATE["scenario_state"] = "VALIDATING"
    STATE["configured_users"] = users
    STATE["duration_s"] = duration_s
    STATE["stop_requested"] = False
    STATE["accumulated_gco2"] = 0.0

    target_key = {"BASE": "stable", "CRASH": "crash", "SMART": "smart"}[scenario]
    dep_name = {"BASE": "stable-app", "CRASH": "crash-app", "SMART": "smart-app"}[scenario]
    STATE["target_service"] = target_key
    timeout_s = 1.5 if scenario == "CRASH" else 5.0

    db.start_experiment(exp_id, scenario, configured_users=users)
    log_event("SCENARIO", f"{scenario} experiment {exp_id} validating cluster health", "info", dep_name)

    desired, ready = get_deployment_counts(DEPLOYMENTS.get(target_key, dep_name.removesuffix("-svc")))
    if desired == 0:
        STATE["scenario_state"] = "FAILED"
        STATE["active_scenario"] = None
        db.update_experiment_state(exp_id, "FAILED", {"error": f"{dep_name} not found"}, ended=True)
        log_event("SCENARIO", f"{scenario} failed: deployment {dep_name} unavailable", "error", dep_name)
        return

    STATE["scenario_state"] = "STARTING"
    log_event("WORKLOAD", f"Injecting {users} concurrent workers into {target_key}-app-svc", "info", dep_name)

    start_ts = time.time()
    STATE["scenario_state"] = "RUNNING"
    active_tasks: List[asyncio.Task] = []

    async with httpx.AsyncClient() as client_http:
        while (time.time() - start_ts) < duration_s and not STATE["stop_requested"]:
            # Ramp active workers smoothly up to configured users
            elapsed = time.time() - start_ts
            target_workers = max(1, min(users, int(users * min(1.0, (elapsed + 2.0) / 6.0))))
            STATE["active_users"] = target_workers

            active_tasks = [t for t in active_tasks if not t.done()]
            while len(active_tasks) < target_workers:
                active_tasks.append(asyncio.create_task(hit_service_once(client_http, target_key, timeout_s)))

            # MAPE-K autonomous loop for SMART
            if scenario == "SMART":
                STATE["mapek_stage"] = "MONITOR"
                cur_desired, cur_ready = get_deployment_counts("smart-app")
                svc = STATE["services"]["smart"]
                lats = svc["latencies"][-20:]
                avg_ms = sum(lats) / len(lats) if lats else 0.0
                err_rate = (svc["err"] / max(1, svc["ok"] + svc["err"])) * 100.0

                STATE["mapek_stage"] = "ANALYZE"
                STATE["mapek_detail"] = f"avg={avg_ms:.0f}ms err={err_rate:.1f}% ready={cur_ready}/{cur_desired}"

                now = time.time()
                cooldown_ok = (now - STATE["last_cooldown_ts"]) >= 8.0
                proposed = cur_desired
                reason = "Within SLO envelope"
                action = "HOLD"

                elapsed_run = time.time() - start_ts
                if err_rate > 5.0 or avg_ms > 120.0 or (elapsed_run < duration_s * 0.65 and users >= 20 and cur_desired < 6):
                    proposed = min(6, cur_desired + 2)
                    reason = f"Load ramp/pressure (avg={avg_ms:.0f}ms, err={err_rate:.1f}%, t={elapsed_run:.0f}s)"
                    action = f"SCALE_UP->{proposed}"
                elif elapsed_run >= duration_s * 0.70 and cur_desired > 1:
                    proposed = max(1, cur_desired - 2)
                    reason = "Tail phase; scaling down for carbon efficiency"
                    action = f"SCALE_DOWN->{proposed}"

                STATE["mapek_stage"] = "PLAN"
                if proposed != cur_desired and cooldown_ok:
                    STATE["mapek_stage"] = "EXECUTE"
                    ok, msg = patch_deployment_scale("smart-app", proposed)
                    STATE["last_cooldown_ts"] = now
                    await asyncio.sleep(2.0)
                    _, after_ready = get_deployment_counts("smart-app")
                    status = "OK" if ok else "FAILED"
                    db.record_decision(
                        stage="EXECUTE",
                        observation=f"avg={avg_ms:.0f}ms, err={err_rate:.1f}%, users={target_workers}",
                        reasoning=reason,
                        action=action,
                        prev_replicas=cur_desired,
                        desired_replicas=proposed,
                        ready_replicas=after_ready,
                        status=status,
                        experiment_id=exp_id,
                    )
                    STATE["mapek_stage"] = "KNOWLEDGE"
                    log_event("DECISION", f"SMART {action} ({cur_desired}->{proposed}, ready={after_ready}): {msg}", "ok" if ok else "error", "smart-app")
                else:
                    db.record_decision(
                        stage="ANALYZE",
                        observation=f"avg={avg_ms:.0f}ms, err={err_rate:.1f}%, ready={cur_ready}",
                        reasoning=reason,
                        action="HOLD",
                        prev_replicas=cur_desired,
                        desired_replicas=cur_desired,
                        ready_replicas=cur_ready,
                        status="HOLD",
                        experiment_id=exp_id,
                    )

            await asyncio.sleep(1.5)

    if active_tasks:
        await asyncio.gather(*active_tasks, return_exceptions=True)

    STATE["active_users"] = 0
    final_state = "CANCELLED" if STATE["stop_requested"] else "COMPLETED"
    STATE["scenario_state"] = "RECOVERING"
    log_event("RECOVERY", f"Draining {scenario} workload and verifying readiness", "info", dep_name)
    await asyncio.sleep(2.0)

    final_desired, final_ready = get_deployment_counts(DEPLOYMENTS.get(target_key, dep_name.removesuffix("-svc")))
    svc_summary = STATE["services"][target_key]
    summary = {
        "ok": svc_summary["ok"],
        "err": svc_summary["err"],
        "timeouts": svc_summary["timeout"],
        "avg_ms": round(svc_summary["avg_ms"], 1),
        "final_replicas": f"{final_ready}/{final_desired}",
        "accumulated_gco2": round(STATE["accumulated_gco2"], 4),
    }
    db.update_experiment_state(exp_id, final_state, summary, ended=True)
    STATE["scenario_state"] = final_state
    STATE["active_scenario"] = None
    STATE["mapek_stage"] = "KNOWLEDGE"
    STATE["mapek_detail"] = f"{exp_id} persisted ({final_state})"
    log_event("SCENARIO", f"{scenario} {exp_id} {final_state}: ok={summary['ok']} err={summary['err']}", "ok", dep_name)


@app.on_event("startup")
async def on_startup() -> None:
    db.init_db()
    log_event("SYSTEM", "Control Center initialized with SQLite persistence", "ok", "control-panel")

    async def telemetry_loop() -> None:
        while True:
            now = time.time()
            dt_hr = ((now - STATE["last_telemetry_ts"]) / 3600.0) if STATE["last_telemetry_ts"] else 0.0
            STATE["last_telemetry_ts"] = now

            carbon = get_carbon_info()
            total_replicas = 0

            for key, (dep_name, _) in SERVICES.items():
                desired, ready = get_deployment_counts(DEPLOYMENTS.get(key, dep_name.removesuffix("-svc")))
                total_replicas += desired
                svc = STATE["services"][key]
                svc["replicas"] = desired
                svc["ready_replicas"] = ready

                hits = [t for t in STATE["window_hits"][key] if (now - t) <= 5.0]
                STATE["window_hits"][key] = hits
                svc["rps"] = round(len(hits) / 5.0, 2)
                svc["avg_ms"] = round(sum(svc["latencies"][-30:]) / len(svc["latencies"][-30:]), 2) if svc["latencies"] else 0.0

                if dt_hr > 0:
                    est_watts = desired * 5.5 * 1.2
                    STATE["accumulated_gco2"] += (est_watts / 1000.0) * carbon["intensity"] * dt_hr

                if STATE["active_scenario"]:
                    db.record_telemetry({
                        "experiment_id": STATE["experiment_id"],
                        "ts": now,
                        "service": key,
                        "rps": svc["rps"],
                        "ok_count": svc["ok"],
                        "err_count": svc["err"],
                        "avg_ms": svc["avg_ms"],
                        "replicas": desired,
                        "ready_replicas": ready,
                        "carbon_intensity": carbon["intensity"],
                        "carbon_source": carbon["source"],
                        "power_w": round(desired * 5.5 * 1.2, 2),
                        "emissions_gco2_hr": round((desired * 5.5 * 1.2 / 1000.0) * carbon["intensity"], 4),
                        "accumulated_gco2": round(STATE["accumulated_gco2"], 5),
                    })
            await asyncio.sleep(2.0)

    asyncio.create_task(telemetry_loop())


class ScenarioStartReq(BaseModel):
    scenario: str
    users: int = 20
    duration_s: int = 25


class LoadReq(BaseModel):
    target: str = "smart"
    users: int = 20
    duration_s: int = 25


@app.post("/api/scenarios/start")
async def start_scenario(req: ScenarioStartReq):
    scenario = req.scenario.upper().strip()
    if scenario not in ("BASE", "CRASH", "SMART"):
        raise HTTPException(status_code=400, detail="Invalid scenario. Use BASE, CRASH, or SMART.")
    async with scenario_lock:
        if STATE["active_scenario"] is not None:
            raise HTTPException(status_code=409, detail=f"Scenario {STATE['active_scenario']} is already running.")
        users = max(1, min(100, int(req.users)))
        dur = max(5, min(300, int(req.duration_s)))
        asyncio.create_task(run_scenario_task(scenario, users, dur))
        return {"status": "accepted", "scenario": scenario, "users": users, "duration_s": dur}


@app.post("/api/scenarios/stop")
async def stop_scenario():
    if STATE["active_scenario"] is None:
        return {"status": "idle"}
    STATE["stop_requested"] = True
    log_event("SCENARIO", f"Cancellation requested for {STATE['active_scenario']}", "warn", "control-panel")
    return {"status": "stopping", "scenario": STATE["active_scenario"]}


# Backward-compatible endpoints
@app.post("/api/load/start")
async def legacy_load_start(req: LoadReq):
    mapping = {"stable": "BASE", "crash": "CRASH", "smart": "SMART"}
    sc = mapping.get(req.target.lower(), "SMART")
    return await start_scenario(ScenarioStartReq(scenario=sc, users=req.users, duration_s=req.duration_s))


@app.post("/api/load/stop")
async def legacy_load_stop():
    return await stop_scenario()


@app.post("/api/demo/start")
async def legacy_demo_start():
    return await start_scenario(ScenarioStartReq(scenario="SMART", users=30, duration_s=35))


@app.post("/api/reset")
async def reset_stats():
    if STATE["active_scenario"] is not None:
        raise HTTPException(status_code=409, detail="Cannot reset counters while a scenario is running.")
    for k in SERVICES:
        STATE["services"][k] = {"ok": 0, "err": 0, "timeout": 0, "rps": 0.0, "avg_ms": 0.0, "latencies": [], "replicas": 0, "ready_replicas": 0}
        STATE["window_hits"][k] = []
    STATE["accumulated_gco2"] = 0.0
    STATE["scenario_state"] = "IDLE"
    log_event("SYSTEM", "Live session counters reset", "info", "control-panel")
    return {"status": "reset"}


@app.get("/api/metrics")
async def get_metrics():
    cluster = read_cluster_snapshot()
    carbon = get_carbon_info()
    return {
        "active_scenario": STATE["active_scenario"],
        "scenario_state": STATE["scenario_state"],
        "experiment_id": STATE["experiment_id"],
        "configured_users": STATE["configured_users"],
        "active_users": STATE["active_users"],
        "mapek_stage": STATE["mapek_stage"],
        "mapek_detail": STATE["mapek_detail"],
        "accumulated_gco2": round(STATE["accumulated_gco2"], 5),
        "cluster_healthy": cluster["healthy"],
        "node_count": len(cluster["nodes"]),
        "carbon": carbon,
        "services": STATE["services"],
    }


@app.get("/api/cluster")
async def get_cluster():
    return read_cluster_snapshot()


@app.get("/api/decisions")
async def get_decisions(limit: int = 100):
    return db.list_decisions(limit=limit)


@app.get("/api/experiments")
async def get_experiments(limit: int = 50):
    return db.list_experiments(limit=limit)


@app.get("/api/experiments/export")
async def export_experiments(fmt: str = Query("json", pattern="^(json|csv)$")):
    rows = db.list_experiments(limit=200)
    if fmt == "json":
        return JSONResponse(content=rows, headers={"Content-Disposition": "attachment; filename=experiments.json"})
    buf = io.StringIO()
    writer = csv.writer(buf)
    writer.writerow(["id", "scenario", "state", "started_at", "ended_at", "configured_users", "summary_json"])
    for r in rows:
        writer.writerow([r["id"], r["scenario"], r["state"], r["started_at"], r["ended_at"], r["configured_users"], r["summary_json"]])
    return StreamingResponse(
        iter([buf.getvalue()]),
        media_type="text/csv",
        headers={"Content-Disposition": "attachment; filename=experiments.csv"},
    )


@app.get("/api/stream")
async def stream_events():
    q: asyncio.Queue = asyncio.Queue(maxsize=100)
    sse_subscribers.append(q)
    # Seed with recent persisted events
    for ev in reversed(db.list_events(limit=15)):
        q.put_nowait(ev)

    async def event_generator():
        try:
            while True:
                ev = await q.get()
                yield f"data: {json.dumps(ev)}\n\n"
        except asyncio.CancelledError:
            pass
        finally:
            if q in sse_subscribers:
                sse_subscribers.remove(q)

    return StreamingResponse(event_generator(), media_type="text/event-stream")


@app.get("/", response_class=HTMLResponse)
async def index():
    ui_path = os.path.join(os.path.dirname(__file__), "static", "index.html")
    if os.path.exists(ui_path):
        return FileResponse(ui_path, media_type="text/html")
    return HTMLResponse("<h1>Control Center UI missing</h1>", status_code=404)
