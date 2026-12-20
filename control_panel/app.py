import asyncio, time, os
from collections import deque
from fastapi import FastAPI
from fastapi.responses import HTMLResponse
from pydantic import BaseModel
import httpx
from kubernetes import client, config

app = FastAPI(title="Carbon-Resilience Control Center")

try:
    config.load_incluster_config()
    IN_CLUSTER = True
except Exception:
    config.load_kube_config()
    IN_CLUSTER = False

apps_v1 = client.AppsV1Api()
NAMESPACE = os.getenv("K8S_NAMESPACE", "default")

TARGETS = {
    "stable": "http://stable-app-svc:8081/" if IN_CLUSTER else "http://127.0.0.1:8081/",
    "crash":  "http://crash-app-svc:8082/"  if IN_CLUSTER else "http://127.0.0.1:8082/",
    "smart":  "http://smart-app-svc:8083/"  if IN_CLUSTER else "http://127.0.0.1:8083/",
}

def fresh_stats():
    return {
        "stable": {"ok": 0, "fail": 0, "recent_fail_rate": 0.0, "latency_ms": 0.0, "replicas": 1, "co2_g": 0.0, "health": "HEALTHY"},
        "crash":  {"ok": 0, "fail": 0, "recent_fail_rate": 0.0, "latency_ms": 0.0, "replicas": 1, "co2_g": 0.0, "health": "HEALTHY"},
        "smart":  {"ok": 0, "fail": 0, "recent_fail_rate": 0.0, "latency_ms": 0.0, "replicas": 1, "co2_g": 0.0, "health": "HEALTHY"},
    }

state = {
    "grid_intensity": 711.0,
    "auto_scale": True,
    "load_active": False,
    "load_target": "crash",
    "load_users": 5,
    "load_task": None,
    "demo_active": False,
    "demo_phase": "",
    "demo_task": None,
    "stats": fresh_stats(),
    "history": deque(maxlen=45),
    "events": deque(maxlen=30),
}

def log_event(kind: str, msg: str):
    state["events"].appendleft({"t": time.strftime("%H:%M:%S"), "kind": kind, "msg": msg})

def get_replicas(dep_name: str) -> int:
    try:
        d = apps_v1.read_namespaced_deployment(dep_name, NAMESPACE)
        return d.status.ready_replicas or d.spec.replicas or 0
    except Exception:
        return 0

def set_replicas(dep_name: str, count: int):
    count = max(1, min(6, count))
    apps_v1.patch_namespaced_deployment_scale(
        name=dep_name,
        namespace=NAMESPACE,
        body={"spec": {"replicas": count}},
    )

async def load_worker():
    async with httpx.AsyncClient(timeout=5.0) as client_http:
        while state["load_active"]:
            target = state["load_target"]
            users = max(0, min(120, state["load_users"]))
            if users == 0:
                await asyncio.sleep(0.3)
                continue
            url = TARGETS[target]

            async def single_hit():
                t0 = time.time()
                try:
                    r = await client_http.get(url)
                    ms = (time.time() - t0) * 1000
                    st = state["stats"][target]
                    if r.status_code == 200:
                        st["ok"] += 1
                    else:
                        st["fail"] += 1
                    st["latency_ms"] = round(0.7 * st["latency_ms"] + 0.3 * ms, 1)
                    watts = 12.0 * max(1, st["replicas"])
                    st["co2_g"] += (watts / 1000.0) * (max(ms, 10) / 3600000.0) * state["grid_intensity"]
                except Exception:
                    state["stats"][target]["fail"] += 1

            await asyncio.gather(*[single_hit() for _ in range(users)])
            await asyncio.sleep(0.25)

def ensure_load_worker():
    if not state["load_active"] or state["load_task"] is None or state["load_task"].done():
        state["load_active"] = True
        state["load_task"] = asyncio.create_task(load_worker())

async def demo_runner():
    try:
        # Phase 0: Reset cleanly
        state["stats"] = fresh_stats()
        state["history"].clear()
        state["events"].clear()
        state["auto_scale"] = True

        # Phase 1: Stable baseline
        state["demo_phase"] = "Phase 1/5 — Baseline: stable.nakulan.in (20 visitors)"
        log_event("info", "AUTO-DEMO Phase 1/5: Testing stable.nakulan.in baseline (20 visitors)")
        state["load_target"] = "stable"
        state["load_users"] = 20
        ensure_load_worker()
        await asyncio.sleep(10)

        # Phase 2: Crash overload
        state["demo_phase"] = "Phase 2/5 — Overload: crash.nakulan.in (35 visitors)"
        log_event("err", "AUTO-DEMO Phase 2/5: Spiking crash.nakulan.in (35 visitors, fixed 1 server)")
        state["load_target"] = "crash"
        state["load_users"] = 35
        await asyncio.sleep(15)

        # Phase 3: Crash recovery
        state["demo_phase"] = "Phase 3/5 — Recovery: Reducing crash.nakulan.in to 4 visitors"
        log_event("ok", "AUTO-DEMO Phase 3/5: Reducing traffic to 4 visitors to recover crash.nakulan.in")
        state["load_users"] = 4
        await asyncio.sleep(10)

        # Phase 4: Smart auto-scale UP
        state["demo_phase"] = "Phase 4/5 — Auto-Scale UP: smart.nakulan.in (25 visitors)"
        log_event("up", "AUTO-DEMO Phase 4/5: Spiking smart.nakulan.in (25 visitors — watch servers scale UP)")
        state["load_target"] = "smart"
        state["load_users"] = 25
        await asyncio.sleep(18)

        # Phase 5: Smart auto-scale DOWN
        state["demo_phase"] = "Phase 5/5 — Carbon-Save Scale DOWN: Traffic stopped"
        log_event("down", "AUTO-DEMO Phase 5/5: Traffic stopped — scaling smart-app DOWN to save CO2")
        state["load_active"] = False
        if state["load_task"] and not state["load_task"].done():
            state["load_task"].cancel()
        await asyncio.sleep(12)

        log_event("ok", "AUTO-DEMO COMPLETE — Ready for replay")
    except asyncio.CancelledError:
        log_event("info", "AUTO-DEMO cancelled")
    finally:
        state["demo_active"] = False
        state["demo_phase"] = ""

@app.on_event("startup")
async def start_telemetry_loop():
    async def loop():
        last_ok = {"stable": 0, "crash": 0, "smart": 0}
        last_fail = {"stable": 0, "crash": 0, "smart": 0}
        last_scale = 0.0
        prev_health = {"stable": "HEALTHY", "crash": "HEALTHY", "smart": "HEALTHY"}
        while True:
            for k in ("stable", "crash", "smart"):
                st = state["stats"][k]
                st["replicas"] = get_replicas(k + "-app")
                d_ok = st["ok"] - last_ok[k]
                d_fail = st["fail"] - last_fail[k]
                total = d_ok + d_fail
                last_ok[k], last_fail[k] = st["ok"], st["fail"]

                if total > 0:
                    st["recent_fail_rate"] = round((d_fail / total) * 100, 1)
                else:
                    st["recent_fail_rate"] = round(max(0.0, st["recent_fail_rate"] - 25.0), 1)

                if st["recent_fail_rate"] >= 25.0:
                    st["health"] = "CRASHED"
                elif st["recent_fail_rate"] > 2.0 or st["latency_ms"] > 600:
                    st["health"] = "SLOW"
                else:
                    st["health"] = "HEALTHY"

                if st["health"] != prev_health[k]:
                    if st["health"] == "CRASHED":
                        log_event("err", k + ".nakulan.in overloaded — website is experiencing failures")
                    elif st["health"] == "HEALTHY" and prev_health[k] in ("CRASHED", "SLOW"):
                        log_event("ok", k + ".nakulan.in recovered back to normal")
                    prev_health[k] = st["health"]

            if state["auto_scale"] and (time.time() - last_scale > 5):
                cur = state["stats"]["smart"]["replicas"]
                if state["load_active"] and state["load_target"] == "smart" and state["load_users"] >= 20 and cur < 6:
                    target_rep = min(6, cur + 2)
                    set_replicas("smart-app", target_rep)
                    log_event("up", "Scaled UP smart-app: " + str(cur) + " -> " + str(target_rep) + " servers (handling " + str(state["load_users"]) + " visitors)")
                    last_scale = time.time()
                elif (not state["load_active"] or state["load_target"] != "smart" or state["load_users"] < 15) and cur > 1:
                    target_rep = max(1, cur - 1)
                    set_replicas("smart-app", target_rep)
                    log_event("down", "Scaled DOWN smart-app: " + str(cur) + " -> " + str(target_rep) + " servers (saving energy & CO2)")
                    last_scale = time.time()

            state["history"].append({
                "t": time.strftime("%H:%M:%S"),
                "ok_total": state["stats"]["stable"]["ok"] + state["stats"]["crash"]["ok"] + state["stats"]["smart"]["ok"],
                "crash_fail": state["stats"]["crash"]["fail"],
                "smart_ok": state["stats"]["smart"]["ok"],
                "smart_rep": state["stats"]["smart"]["replicas"],
                "co2_total": round(sum(state["stats"][k]["co2_g"] for k in ("stable", "crash", "smart")), 4),
            })
            await asyncio.sleep(2)
    asyncio.create_task(loop())

class LoadReq(BaseModel):
    target: str
    users: int = 5

@app.post("/api/load/start")
async def start_load(req: LoadReq):
    if req.target not in TARGETS:
        return {"error": "invalid target"}
    state["load_target"] = req.target
    state["load_users"] = max(0, min(120, req.users))
    ensure_load_worker()
    log_event("info", "Traffic active -> " + req.target + ".nakulan.in (" + str(state["load_users"]) + " visitors)")
    return {"status": "started"}

class UsersReq(BaseModel):
    users: int

@app.post("/api/load/users")
async def set_users(req: UsersReq):
    old = state["load_users"]
    state["load_users"] = max(0, min(120, req.users))
    if abs(state["load_users"] - old) >= 5:
        direction = "Increased" if state["load_users"] > old else "Reduced"
        log_event("info", direction + " traffic to " + str(state["load_users"]) + " visitors")
    return {"status": "ok", "users": state["load_users"]}

@app.post("/api/load/stop")
async def stop_load():
    state["load_active"] = False
    if state["load_task"] and not state["load_task"].done():
        state["load_task"].cancel()
    if state["demo_task"] and not state["demo_task"].done():
        state["demo_task"].cancel()
    state["demo_active"] = False
    state["demo_phase"] = ""
    log_event("info", "Traffic & demo paused")
    return {"status": "stopped"}

@app.post("/api/demo/start")
async def start_demo():
    if state["demo_active"]:
        return {"status": "already_running"}
    state["demo_active"] = True
    state["demo_task"] = asyncio.create_task(demo_runner())
    return {"status": "demo_started"}

@app.post("/api/reset")
async def reset_stats():
    state["stats"] = fresh_stats()
    state["history"].clear()
    state["events"].clear()
    log_event("info", "All metrics reset to zero")
    return {"status": "reset"}

class ConfigReq(BaseModel):
    auto_scale: bool | None = None
    grid_intensity: float | None = None

@app.post("/api/config")
async def update_config(req: ConfigReq):
    if req.auto_scale is not None:
        state["auto_scale"] = req.auto_scale
        log_event("info", "Auto-scaling " + ("enabled" if req.auto_scale else "paused"))
    if req.grid_intensity is not None:
        state["grid_intensity"] = req.grid_intensity
        log_event("info", "Grid carbon intensity set to " + str(req.grid_intensity) + " gCO2/kWh")
    return {"status": "ok"}

@app.get("/api/metrics")
async def metrics():
    return {
        "load_active": state["load_active"],
        "load_target": state["load_target"],
        "load_users": state["load_users"],
        "demo_active": state["demo_active"],
        "demo_phase": state["demo_phase"],
        "auto_scale": state["auto_scale"],
        "grid_intensity": state["grid_intensity"],
        "stats": state["stats"],
        "history": list(state["history"]),
        "events": list(state["events"]),
    }

@app.get("/", response_class=HTMLResponse)
async def index():
    return """<!DOCTYPE html>
<html lang="en">
<head>
  <meta charset="UTF-8"/>
  <title>Carbon-Resilience Orchestrator | nakulan.in</title>
  <script src="https://cdn.jsdelivr.net/npm/chart.js"></script>
  <link href="https://fonts.googleapis.com/css2?family=Inter:wght@400;500;600;700;800&display=swap" rel="stylesheet">
  <style>
    :root{
      --bg:#f8fafc; --surface:#ffffff; --border:#e2e8f0; --text:#0f172a; --muted:#64748b;
      --blue:#0284c7; --green:#16a34a; --green-bg:#dcfce7; --red:#dc2626; --red-bg:#fee2e2;
      --amber:#d97706; --amber-bg:#fef3c7; --purple:#7c3aed;
    }
    *{box-sizing:border-box;margin:0;padding:0;}
    body{font-family:'Inter',system-ui,sans-serif;background:var(--bg);color:var(--text);padding:28px 32px;max-width:1400px;margin:0 auto;}
    header{display:flex;justify-content:space-between;align-items:center;margin-bottom:18px;}
    h1{font-size:24px;font-weight:800;letter-spacing:-0.02em;}
    .sub{color:var(--muted);font-size:14px;margin-top:4px;}
    .live-pill{display:inline-flex;align-items:center;gap:8px;padding:8px 16px;border-radius:999px;font-size:13px;font-weight:700;background:#f1f5f9;color:var(--muted);border:1px solid var(--border);}
    .live-pill.on{background:var(--green-bg);color:var(--green);border-color:#bbf7d0;}
    .pulse{width:8px;height:8px;border-radius:50%;background:currentColor;}

    .demo-banner{display:none;background:#eff6ff;border:1px solid #bfdbfe;color:#1e40af;border-radius:12px;padding:12px 18px;margin-bottom:18px;font-size:14px;font-weight:700;align-items:center;justify-content:space-between;}
    .demo-banner.show{display:flex;}

    .card{background:var(--surface);border:1px solid var(--border);border-radius:16px;padding:22px 24px;box-shadow:0 1px 3px rgba(15,23,42,0.04);}
    .controls{display:flex;gap:16px;align-items:center;flex-wrap:wrap;margin-bottom:22px;}
    .ctrl-group{display:flex;flex-direction:column;gap:5px;}
    .ctrl-label{font-size:11px;font-weight:700;text-transform:uppercase;letter-spacing:0.06em;color:var(--muted);}
    select,input[type=number]{padding:9px 12px;border-radius:10px;border:1px solid var(--border);background:#fff;color:var(--text);font-size:14px;font-weight:500;}
    .slider-wrap{display:flex;align-items:center;gap:12px;min-width:220px;}
    input[type=range]{flex:1;accent-color:var(--blue);cursor:pointer;}
    .u-val{font-size:15px;font-weight:800;min-width:36px;text-align:right;color:var(--blue);}
    .btns{display:flex;gap:8px;margin-left:auto;}
    button{padding:10px 16px;border-radius:10px;border:none;font-size:13.5px;font-weight:700;cursor:pointer;transition:transform 0.08s;}
    button:active{transform:scale(0.98);}
    .btn-demo{background:var(--purple);color:#fff;}
    .btn-go{background:var(--text);color:#fff;}
    .btn-stop{background:#fff;color:var(--red);border:1px solid #fecaca;}
    .btn-reset{background:#f1f5f9;color:var(--text);}

    .grid3{display:grid;grid-template-columns:repeat(3,1fr);gap:20px;margin-bottom:22px;}
    .site-head{display:flex;justify-content:space-between;align-items:flex-start;margin-bottom:14px;}
    .site-name{font-size:16px;font-weight:800;}
    .site-desc{font-size:12.5px;color:var(--muted);margin-top:2px;}
    .status-tag{padding:4px 10px;border-radius:999px;font-size:11px;font-weight:800;letter-spacing:0.04em;}
    .status-HEALTHY{background:var(--green-bg);color:var(--green);}
    .status-SLOW{background:var(--amber-bg);color:var(--amber);}
    .status-CRASHED{background:var(--red-bg);color:var(--red);}
    .kpi-row{display:grid;grid-template-columns:repeat(2,1fr);gap:12px;margin:14px 0;}
    .kpi{background:#f8fafc;border:1px solid var(--border);border-radius:12px;padding:12px 14px;}
    .kpi-lbl{font-size:11px;font-weight:600;color:var(--muted);text-transform:uppercase;letter-spacing:0.04em;}
    .kpi-num{font-size:22px;font-weight:800;margin-top:4px;}
    .pods-bar{display:flex;align-items:center;justify-content:space-between;margin-top:12px;padding-top:12px;border-top:1px solid var(--border);}
    .dots{display:flex;gap:6px;}
    .dot{width:14px;height:14px;border-radius:4px;background:var(--green);}
    .dot.blue{background:var(--blue);}
    .dot.red{background:var(--red);}

    .grid2{display:grid;grid-template-columns:1.25fr 1fr;gap:20px;margin-bottom:22px;}
    .chart-head{margin-bottom:14px;}
    .chart-title{font-size:15px;font-weight:700;}
    .chart-sub{font-size:12.5px;color:var(--muted);margin-top:2px;}

    .log-list{max-height:220px;overflow-y:auto;display:flex;flex-direction:column;gap:8px;}
    .log-item{display:flex;gap:12px;align-items:center;padding:10px 14px;border-radius:10px;background:#f8fafc;border:1px solid var(--border);font-size:13.5px;}
    .log-time{font-family:monospace;font-size:12px;color:var(--muted);min-width:68px;}
    .log-up{border-left:4px solid var(--green);}
    .log-down{border-left:4px solid var(--blue);}
    .log-err{border-left:4px solid var(--red);background:#fef2f2;}
    .log-ok{border-left:4px solid var(--green);background:#f0fdf4;}
    .log-info{border-left:4px solid #94a3b8;}
  </style>
</head>
<body>
  <header>
    <div>
      <h1>Carbon-Resilience Orchestrator</h1>
      <div class="sub">Live traffic simulator, failure recovery &amp; carbon-aware autoscaling &middot; <strong>nakulan.in</strong></div>
    </div>
    <div id="pill" class="live-pill"><span class="pulse"></span><span id="statusText">Ready</span></div>
  </header>

  <div id="demoBanner" class="demo-banner">
    <span id="demoText">Auto-Demo running...</span>
    <span style="font-size:12px;font-weight:600;opacity:0.8;">Hands-free recording mode</span>
  </div>

  <div class="card controls">
    <div class="ctrl-group">
      <span class="ctrl-label">Target Website</span>
      <select id="target">
        <option value="stable">stable.nakulan.in (Baseline)</option>
        <option value="crash">crash.nakulan.in (Fixed 1 Server)</option>
        <option value="smart">smart.nakulan.in (Auto-Scaling)</option>
      </select>
    </div>

    <div class="ctrl-group">
      <span class="ctrl-label">Simulated Visitors</span>
      <div class="slider-wrap">
        <input id="users" type="range" min="0" max="100" value="5" oninput="onSlider(this.value)"/>
        <span id="uVal" class="u-val">5</span>
      </div>
    </div>

    <div class="ctrl-group">
      <span class="ctrl-label">Grid Carbon (g/kWh)</span>
      <input id="grid" type="number" value="711" style="width:84px" onchange="setGrid()"/>
    </div>

    <div class="ctrl-group" style="justify-content:center;padding-top:16px;">
      <label style="font-size:13px;font-weight:600;display:flex;align-items:center;gap:6px;cursor:pointer;">
        <input id="auto" type="checkbox" checked onchange="setAuto()"/> Auto-Scale Smart
      </label>
    </div>

    <div class="btns">
      <button class="btn-demo" onclick="runAutoDemo()">&#10024; Run Auto-Demo</button>
      <button class="btn-go" onclick="startLoad()">&#9654; Start</button>
      <button class="btn-stop" onclick="stopLoad()">&#9632; Stop</button>
      <button class="btn-reset" onclick="resetStats()">Reset</button>
    </div>
  </div>

  <div class="grid3">
    <div class="card">
      <div class="site-head">
        <div>
          <div class="site-name" style="color:var(--blue)">stable.nakulan.in</div>
          <div class="site-desc">Static baseline &middot; ultra-low energy</div>
        </div>
        <span id="s_tag" class="status-tag status-HEALTHY">HEALTHY</span>
      </div>
      <div class="kpi-row">
        <div class="kpi"><div class="kpi-lbl">Successful Visits</div><div class="kpi-num" id="s_ok">0</div></div>
        <div class="kpi"><div class="kpi-lbl">Failed Visits</div><div class="kpi-num" id="s_fail">0</div></div>
        <div class="kpi"><div class="kpi-lbl">Response Time</div><div class="kpi-num"><span id="s_lat">0</span> <small style="font-size:12px;color:var(--muted)">ms</small></div></div>
        <div class="kpi"><div class="kpi-lbl">Carbon Emitted</div><div class="kpi-num"><span id="s_co2">0</span> <small style="font-size:12px;color:var(--muted)">g</small></div></div>
      </div>
      <div class="pods-bar">
        <span class="site-desc"><strong id="s_rep">1</strong> active server</span>
        <div class="dots" id="s_pods"></div>
      </div>
    </div>

    <div class="card">
      <div class="site-head">
        <div>
          <div class="site-name" style="color:var(--red)">crash.nakulan.in</div>
          <div class="site-desc">Locked to 1 server &middot; crashes under spikes</div>
        </div>
        <span id="c_tag" class="status-tag status-HEALTHY">HEALTHY</span>
      </div>
      <div class="kpi-row">
        <div class="kpi"><div class="kpi-lbl">Successful Visits</div><div class="kpi-num" id="c_ok">0</div></div>
        <div class="kpi"><div class="kpi-lbl">Failed Visits</div><div class="kpi-num" style="color:var(--red)" id="c_fail">0</div></div>
        <div class="kpi"><div class="kpi-lbl">Response Time</div><div class="kpi-num"><span id="c_lat">0</span> <small style="font-size:12px;color:var(--muted)">ms</small></div></div>
        <div class="kpi"><div class="kpi-lbl">Carbon Emitted</div><div class="kpi-num"><span id="c_co2">0</span> <small style="font-size:12px;color:var(--muted)">g</small></div></div>
      </div>
      <div class="pods-bar">
        <span class="site-desc"><strong id="c_rep">1</strong> fixed server</span>
        <div class="dots" id="c_pods"></div>
      </div>
    </div>

    <div class="card">
      <div class="site-head">
        <div>
          <div class="site-name" style="color:var(--green)">smart.nakulan.in</div>
          <div class="site-desc">Auto-scales servers up &amp; down live</div>
        </div>
        <span id="m_tag" class="status-tag status-HEALTHY">HEALTHY</span>
      </div>
      <div class="kpi-row">
        <div class="kpi"><div class="kpi-lbl">Successful Visits</div><div class="kpi-num" style="color:var(--green)" id="m_ok">0</div></div>
        <div class="kpi"><div class="kpi-lbl">Failed Visits</div><div class="kpi-num" id="m_fail">0</div></div>
        <div class="kpi"><div class="kpi-lbl">Response Time</div><div class="kpi-num"><span id="m_lat">0</span> <small style="font-size:12px;color:var(--muted)">ms</small></div></div>
        <div class="kpi"><div class="kpi-lbl">Carbon Emitted</div><div class="kpi-num"><span id="m_co2">0</span> <small style="font-size:12px;color:var(--muted)">g</small></div></div>
      </div>
      <div class="pods-bar">
        <span class="site-desc"><strong id="m_rep">1</strong> active servers</span>
        <div class="dots" id="m_pods"></div>
      </div>
    </div>
  </div>

  <div class="grid2">
    <div class="card">
      <div class="chart-head">
        <div class="chart-title">Website Traffic vs. Crash Errors</div>
        <div class="chart-sub">Shows whether visitors are getting through smoothly (green) or hitting errors (red)</div>
      </div>
      <canvas id="c1" height="125"></canvas>
    </div>
    <div class="card">
      <div class="chart-head">
        <div class="chart-title">Smart App Auto-Scaling &amp; Carbon Emissions</div>
        <div class="chart-sub">Active server count rises automatically during traffic spikes and drops when idle</div>
      </div>
      <canvas id="c2" height="125"></canvas>
    </div>
  </div>

  <div class="card">
    <div class="chart-head">
      <div class="chart-title">Live Activity Timeline</div>
      <div class="chart-sub">Plain-English log of scaling actions, overloads, and automatic recoveries</div>
    </div>
    <div class="log-list" id="log"></div>
  </div>

<script>
const chart1 = (typeof Chart !== 'undefined') ? new Chart(document.getElementById('c1'), {
  type: 'line',
  data: { labels: [], datasets: [
    { label: 'Total Successful Visits', data: [], borderColor: '#16a34a', backgroundColor: 'rgba(22,163,74,0.08)', fill: true, tension: 0.3, pointRadius: 2 },
    { label: 'Crash Errors', data: [], borderColor: '#dc2626', backgroundColor: 'rgba(220,38,38,0.08)', fill: true, tension: 0.3, pointRadius: 2 }
  ]},
  options: { responsive: true, animation: false, plugins: { legend: { position: 'bottom', labels: { usePointStyle: true, color: '#334155' } } }, scales: { x: { grid: { display: false } }, y: { beginAtZero: true } } }
}) : null;

const chart2 = (typeof Chart !== 'undefined') ? new Chart(document.getElementById('c2'), {
  type: 'line',
  data: { labels: [], datasets: [
    { label: 'Smart Active Servers', data: [], borderColor: '#0284c7', backgroundColor: 'rgba(2,132,199,0.12)', fill: true, stepped: true, yAxisID: 'y' },
    { label: 'Total Carbon (g CO2)', data: [], borderColor: '#7c3aed', tension: 0.3, yAxisID: 'y1' }
  ]},
  options: { responsive: true, animation: false, plugins: { legend: { position: 'bottom', labels: { usePointStyle: true, color: '#334155' } } },
    scales: {
      x: { grid: { display: false } },
      y: { position: 'left', min: 0, max: 6, ticks: { stepSize: 1, color: '#0284c7' } },
      y1: { position: 'right', beginAtZero: true, grid: { drawOnChartArea: false }, ticks: { color: '#7c3aed' } }
    }
  }
}) : null;

let sliderTimer = null;
function onSlider(v){
  document.getElementById('uVal').textContent = v;
  clearTimeout(sliderTimer);
  sliderTimer = setTimeout(function(){
    fetch('/api/load/users',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({users:parseInt(v)})});
  }, 150);
}

async function runAutoDemo(){ await fetch('/api/demo/start',{method:'POST'}); }
async function startLoad(){
  await fetch('/api/load/start',{method:'POST',headers:{'Content-Type':'application/json'},
    body:JSON.stringify({target:target.value,users:parseInt(users.value)})});
}
async function stopLoad(){ await fetch('/api/load/stop',{method:'POST'}); }
async function resetStats(){ await fetch('/api/reset',{method:'POST'}); }
async function setAuto(){
  await fetch('/api/config',{method:'POST',headers:{'Content-Type':'application/json'},
    body:JSON.stringify({auto_scale:auto.checked})});
}
async function setGrid(){
  await fetch('/api/config',{method:'POST',headers:{'Content-Type':'application/json'},
    body:JSON.stringify({grid_intensity:parseFloat(grid.value)})});
}

function renderDots(elId, count, cls) {
  let html = '';
  for (let i = 0; i < count; i++) html += '<span class="dot ' + cls + '"></span>';
  document.getElementById(elId).innerHTML = html;
}

async function poll(){
  const r = await fetch('/api/metrics'); const d = await r.json();
  const pill = document.getElementById('pill');
  const txt = document.getElementById('statusText');
  const banner = document.getElementById('demoBanner');
  if (d.demo_active) {
    banner.className = 'demo-banner show';
    document.getElementById('demoText').textContent = d.demo_phase || 'Auto-Demo running...';
    document.getElementById('target').value = d.load_target;
    document.getElementById('users').value = d.load_users;
    document.getElementById('uVal').textContent = d.load_users;
  } else {
    banner.className = 'demo-banner';
  }

  if (d.load_active) {
    pill.className = 'live-pill on';
    txt.textContent = 'LIVE: ' + d.load_target + '.nakulan.in (' + d.load_users + ' visitors)';
  } else {
    pill.className = 'live-pill';
    txt.textContent = 'Ready';
  }

  [['stable','s','blue'],['crash','c','red'],['smart','m','']].forEach(function(item){
    const k = item[0], p = item[1], cls = item[2], st = d.stats[k];
    document.getElementById(p+'_ok').textContent = st.ok;
    document.getElementById(p+'_fail').textContent = st.fail;
    document.getElementById(p+'_lat').textContent = st.latency_ms;
    document.getElementById(p+'_co2').textContent = st.co2_g.toFixed(4);
    document.getElementById(p+'_rep').textContent = st.replicas;
    const tag = document.getElementById(p+'_tag');
    tag.textContent = st.health === 'CRASHED' ? 'OVERLOADED' : (st.health === 'SLOW' ? 'SLOWING' : 'HEALTHY');
    tag.className = 'status-tag status-' + st.health;
    renderDots(p+'_pods', st.replicas, cls);
  });

  if (chart1 && chart2) {
    const labels = d.history.map(function(x){ return x.t; });
    chart1.data.labels = labels;
    chart1.data.datasets[0].data = d.history.map(function(x){ return x.ok_total; });
    chart1.data.datasets[1].data = d.history.map(function(x){ return x.crash_fail; });
    chart1.update();

    chart2.data.labels = labels;
    chart2.data.datasets[0].data = d.history.map(function(x){ return x.smart_rep; });
    chart2.data.datasets[1].data = d.history.map(function(x){ return x.co2_total; });
    chart2.update();
  }

  const logEl = document.getElementById('log');
  if (!d.events.length) {
    logEl.innerHTML = '<div class="log-item log-info"><span class="log-time">--:--:--</span><span>No activity yet. Click Run Auto-Demo or Start.</span></div>';
  } else {
    logEl.innerHTML = d.events.map(function(e){
      return '<div class="log-item log-' + e.kind + '"><span class="log-time">' + e.t + '</span><span>' + e.msg + '</span></div>';
    }).join('');
  }
}
setInterval(poll, 2000); poll();
</script>
</body>
</html>"""

