import hashlib
import os
import socket
import time
from fastapi import FastAPI
from fastapi.responses import HTMLResponse, JSONResponse

app = FastAPI(title="Carbon-Resilience Node")

START_TIME = time.time()
POD_NAME = socket.gethostname()
APP_MODE = os.getenv("APP_MODE", "smart").lower()  # stable | crash | smart
NAMESPACE = os.getenv("K8S_NAMESPACE", "default")
REQ_COUNT = 0
ERR_COUNT = 0
IN_FLIGHT = 0
LAST_MS = 0.0
HISTORY = []  # recent (ts, ms, ok)

CRASH_UNTIL = 0.0
CRASH_COOLDOWN_S = 12.0

def is_crashed() -> bool:
    return APP_MODE == "crash" and time.time() < CRASH_UNTIL

def trigger_crash() -> None:
    global CRASH_UNTIL
    if APP_MODE == "crash":
        CRASH_UNTIL = max(CRASH_UNTIL, time.time() + CRASH_COOLDOWN_S)

HIT_TIMES = []

def has_recent_slow_spike() -> bool:
    now = time.time()
    HIT_TIMES[:] = [t for t in HIT_TIMES if (now - t) <= 4.0]
    HIT_TIMES.append(now)
    recent = [x for x in HISTORY if (now - x[0]) <= 8.0]
    slow_hits = sum(1 for _, ms, _ in recent if ms > 350.0)
    return (len(HIT_TIMES) >= 10 and slow_hits >= 1) or (len(HIT_TIMES) >= 18)


WORK_MAP = {
    "stable": {"index": 1500, "ping": 2500},
    "crash":  {"index": 180000, "ping": 180000},
    "smart":  {"index": 6000, "ping": 10000},
}

try:
    from kubernetes import client, config
    try:
        config.load_incluster_config()
    except Exception:
        config.load_kube_config()
    _apps_v1 = client.AppsV1Api()
except Exception:
    _apps_v1 = None


def do_work(iterations: int) -> str:
    data = b"carbon-resilience-k8s-load"
    for _ in range(iterations):
        data = hashlib.sha256(data).digest()
    return data.hex()[:12]


def read_replicas() -> dict:
    dep_map = {"stable": "stable-app", "crash": "crash-app", "smart": "smart-app"}
    dep_name = dep_map.get(APP_MODE, "smart-app")
    if _apps_v1 is not None:
        try:
            dep = _apps_v1.read_namespaced_deployment(name=dep_name, namespace=NAMESPACE)
            desired = int(dep.spec.replicas or 1)
            ready = int(dep.status.ready_replicas or dep.status.available_replicas or 0)
            return {"desired": desired, "ready": ready, "source": "k8s-api"}
        except Exception:
            pass
    try:
        import json, urllib.request
        cp_url = f"http://control-panel-svc.{NAMESPACE}.svc.cluster.local:8000/api/metrics"
        with urllib.request.urlopen(cp_url, timeout=1.5) as resp:
            data = json.loads(resp.read().decode("utf-8"))
        svc_info = (data.get("services") or {}).get(APP_MODE) or {}
        if "replicas" in svc_info:
            return {
                "desired": int(svc_info.get("replicas") or 1),
                "ready": int(svc_info.get("ready_replicas") or 0),
                "source": "control-panel",
            }
    except Exception:
        pass
    fallback = 1 if APP_MODE in ("stable", "crash") else 1
    return {"desired": fallback, "ready": fallback, "source": "fallback"}


def compute_health_state() -> str:
    now = time.time()
    recent = [x for x in HISTORY if (now - x[0]) <= 8.0]
    slow = sum(1 for _, ms, _ in recent if ms > 450.0)
    if APP_MODE == "crash" and (IN_FLIGHT >= 3 or LAST_MS > 650.0 or slow >= 2):
        return "CRASHED"
    if recent and (LAST_MS > 180.0 or IN_FLIGHT > 0):
        return "RECOVERING"
    return "HEALTHY"


@app.get("/api/ping")
def ping():
    global REQ_COUNT, ERR_COUNT, IN_FLIGHT, LAST_MS
    if is_crashed():
        ERR_COUNT += 1
        return JSONResponse(
            status_code=502,
            content={
                "error": "502 Bad Gateway",
                "state": "CRASHED",
                "retry_in_s": round(max(0.0, CRASH_UNTIL - time.time()), 1),
            },
        )
    if APP_MODE == "crash" and (IN_FLIGHT >= 2 or has_recent_slow_spike()):
        trigger_crash()
        ERR_COUNT += 1
        return JSONResponse(
            status_code=502,
            content={
                "error": "502 Bad Gateway",
                "state": "CRASHED",
                "retry_in_s": CRASH_COOLDOWN_S,
            },
        )
    REQ_COUNT += 1
    IN_FLIGHT += 1
    t0 = time.perf_counter()
    iters = WORK_MAP.get(APP_MODE, WORK_MAP["smart"])["ping"]
    try:
        work_hash = do_work(iters)
        ms = round((time.perf_counter() - t0) * 1000, 2)
        LAST_MS = ms
        HISTORY.append((time.time(), ms, True))
        if len(HISTORY) > 60:
            HISTORY.pop(0)
        return {
            "mode": APP_MODE,
            "pod": POD_NAME,
            "state": compute_health_state(),
            "in_flight": IN_FLIGHT,
            "requests": REQ_COUNT,
            "errors": ERR_COUNT,
            "compute_ms": ms,
            "iterations": iters,
            "work_hash": work_hash,
            "replicas": read_replicas(),
        }
    except Exception as exc:
        ERR_COUNT += 1
        return {"mode": APP_MODE, "state": "CRASHED", "error": str(exc)}
    finally:
        IN_FLIGHT = max(0, IN_FLIGHT - 1)


@app.get("/api/status")
def status():
    now = time.time()
    recent = [x for x in HISTORY if (now - x[0]) <= 8.0]
    avg_ms = round(sum(x[1] for x in recent) / len(recent), 1) if recent else LAST_MS
    return {
        "mode": APP_MODE,
        "pod": POD_NAME,
        "uptime_s": int(time.time() - START_TIME),
        "state": compute_health_state(),
        "in_flight": IN_FLIGHT,
        "requests": REQ_COUNT,
        "errors": ERR_COUNT,
        "last_ms": LAST_MS,
        "avg_ms": avg_ms,
        "replicas": read_replicas(),
    }


@app.get("/", response_class=HTMLResponse)
def index():
    global REQ_COUNT, IN_FLIGHT, LAST_MS
    if is_crashed() or (APP_MODE == "crash" and (IN_FLIGHT >= 2 or has_recent_slow_spike())):
        trigger_crash()
        rem = round(max(0.0, CRASH_UNTIL - time.time()), 1)
        return HTMLResponse(
            status_code=502,
            content=f"<h1>502 Bad Gateway</h1><p>crash-app is overloaded. Auto-recovering in ~{rem}s.</p>",
        )
    REQ_COUNT += 1
    IN_FLIGHT += 1
    t0 = time.perf_counter()
    iters = WORK_MAP.get(APP_MODE, WORK_MAP["smart"])["index"]
    work_hash = do_work(iters)
    initial_ms = round((time.perf_counter() - t0) * 1000, 2)
    LAST_MS = initial_ms
    IN_FLIGHT = max(0, IN_FLIGHT - 1)
    HISTORY.append((time.time(), initial_ms, True))

    titles = {
        "stable": ("Stable Service", "Steady 1-pod baseline", "#2563eb", "#eff6ff"),
        "crash":  ("Crash Service", "Breaks under heavy spikes, recovers when eased", "#dc2626", "#fef2f2"),
        "smart":  ("Smart Service", "Auto-scales pods up and down with load", "#0d9488", "#f0fdfa"),
    }
    label, subtitle, accent, tint = titles.get(APP_MODE, titles["smart"])
    domain = f"{APP_MODE}.nakulan.in"

    return f"""<!DOCTYPE html>
<html lang="en">
<head>
  <meta charset="UTF-8" />
  <meta name="viewport" content="width=device-width, initial-scale=1.0" />
  <title>{domain} — {label}</title>
  <link rel="preconnect" href="https://fonts.googleapis.com">
  <link href="https://fonts.googleapis.com/css2?family=Inter:wght@400;500;600;700&family=JetBrains+Mono:wght@500;600&display=swap" rel="stylesheet">
  <style>
    :root {{
      --bg: #f6f7f9;
      --card: #ffffff;
      --line: rgba(15, 23, 42, 0.09);
      --ink: #0f172a;
      --muted: #475569;
      --accent: {accent};
      --tint: {tint};
    }}
    * {{ box-sizing: border-box; margin: 0; padding: 0; }}
    body {{
      font-family: 'Inter', sans-serif;
      background: var(--bg);
      color: var(--ink);
      min-height: 100vh;
      transition: background 0.3s ease;
    }}
    body.crashed {{
      background: #fef2f2;
    }}
    .mono {{ font-family: 'JetBrains Mono', monospace; font-variant-numeric: tabular-nums; }}
    .wrap {{ max-width: 960px; margin: 0 auto; padding: 28px 24px 60px; }}

    .top {{
      display: flex; justify-content: space-between; align-items: center; flex-wrap: wrap; gap: 12px;
      margin-bottom: 22px;
    }}
    .brand {{ display: flex; align-items: center; gap: 10px; font-weight: 600; font-size: 15px; }}
    .pill {{
      padding: 4px 12px; border-radius: 999px; font-size: 12px; font-weight: 600;
      background: var(--tint); color: var(--accent);
    }}
    .pill.crashed {{ background: #fee2e2; color: #b91c1c; }}
    .pill.recovering {{ background: #fef3c7; color: #b45309; }}
    a.link {{
      text-decoration: none; color: var(--ink); background: var(--card);
      border: 1px solid var(--line); padding: 8px 14px; border-radius: 10px; font-size: 12.5px; font-weight: 500;
    }}

    .hero {{
      background: var(--card); border: 1px solid var(--line); border-radius: 16px;
      padding: 24px; margin-bottom: 16px;
      display: flex; justify-content: space-between; align-items: center; flex-wrap: wrap; gap: 16px;
      box-shadow: 0 2px 8px rgba(15,23,42,0.03);
    }}
    body.crashed .hero {{ border-color: #fca5a5; background: #fffafa; }}
    .hero h1 {{ font-size: 24px; letter-spacing: -0.02em; }}
    .hero p {{ color: var(--muted); font-size: 13.5px; margin-top: 4px; }}
    .actions {{ display: flex; gap: 10px; flex-wrap: wrap; }}
    button {{
      font-family: 'Inter', sans-serif; font-size: 13px; font-weight: 500;
      padding: 9px 15px; border-radius: 10px; border: 1px solid var(--line);
      background: var(--card); color: var(--ink); cursor: pointer;
    }}
    button.main {{ background: var(--accent); border-color: var(--accent); color: #fff; }}
    button.stop {{ background: #f1f5f9; color: #334155; }}
    button:disabled {{ opacity: 0.5; cursor: not-allowed; }}

    .banner {{
      display: none; border-radius: 14px; padding: 14px 18px; margin-bottom: 16px;
      font-size: 13.5px; font-weight: 500;
    }}
    .banner.show {{ display: flex; justify-content: space-between; align-items: center; }}
    .banner.crash {{ background: #fee2e2; border: 1px solid #fca5a5; color: #991b1b; }}
    .banner.recover {{ background: #fef3c7; border: 1px solid #fcd34d; color: #92400e; }}

    .stats {{ display: grid; grid-template-columns: repeat(3, 1fr); gap: 14px; margin-bottom: 16px; }}
    .card {{
      background: var(--card); border: 1px solid var(--line); border-radius: 16px;
      padding: 18px 20px; box-shadow: 0 2px 8px rgba(15,23,42,0.03);
    }}
    .lbl {{ font-size: 11.5px; font-weight: 600; color: var(--muted); text-transform: uppercase; letter-spacing: 0.04em; }}
    .val {{ font-size: 28px; font-weight: 600; margin-top: 6px; letter-spacing: -0.02em; }}
    .sub {{ font-size: 12px; color: var(--muted); margin-top: 4px; }}

    /* Pod / server scaling visualizer */
    .nodes-grid {{
      display: grid; grid-template-columns: repeat(6, 1fr); gap: 12px; margin-top: 14px;
    }}
    .node {{
      border: 1.5px dashed #cbd5e1; border-radius: 14px; padding: 16px 10px;
      text-align: center; color: #94a3b8; background: #f8fafc; transition: all 0.25s ease;
    }}
    .node.active {{
      border: 1.5px solid var(--accent); background: var(--tint); color: var(--ink);
    }}
    .node.dead {{
      border: 1.5px solid #f87171; background: #fef2f2; color: #991b1b;
    }}
    .node-dot {{ width: 9px; height: 9px; border-radius: 50%; margin: 0 auto 8px; background: #cbd5e1; }}
    .node.active .node-dot {{ background: var(--accent); }}
    .node.dead .node-dot {{ background: #dc2626; }}

    @media (max-width: 760px) {{
      .stats {{ grid-template-columns: 1fr; }}
      .nodes-grid {{ grid-template-columns: repeat(3, 1fr); }}
    }}
  </style>
</head>
<body>
  <div class="wrap">
    <div class="top">
      <div class="brand">
        <span class="mono">{domain}</span>
        <span class="pill" id="statePill">HEALTHY</span>
      </div>
      <a class="link" href="https://dashboard.nakulan.in">Control Center &rarr;</a>
    </div>

    <div class="banner crash" id="crashBanner">
      <span><strong>Page Crashed:</strong> CPU spike overloaded this pod. Stop bursts or wait for load to drop to recover.</span>
      <span class="mono" id="bannerMs">-- ms</span>
    </div>
    <div class="banner recover" id="recoverBanner">
      <span><strong>Recovering:</strong> Spike eased; draining in-flight requests back to healthy.</span>
      <span class="mono" id="recoverMs">-- ms</span>
    </div>

    <div class="hero">
      <div>
        <h1>{label}</h1>
        <p>{subtitle}</p>
      </div>
      <div class="actions">
        <button onclick="sendOnce()">1 Request</button>
        <button class="main" id="btnSpike" onclick="toggleSpike()">Start Spike</button>
        <button class="stop" id="btnStop" onclick="stopSpike()" disabled>Stop Spike</button>
      </div>
    </div>

    <div class="stats">
      <div class="card">
        <div class="lbl">Response Time</div>
        <div class="val mono" id="msVal">{initial_ms} ms</div>
        <div class="sub mono" id="flightVal">0 in-flight</div>
      </div>
      <div class="card">
        <div class="lbl">Requests Handled</div>
        <div class="val mono" id="reqVal">{REQ_COUNT}</div>
        <div class="sub mono" id="podVal">{POD_NAME}</div>
      </div>
      <div class="card">
        <div class="lbl">Active Servers</div>
        <div class="val mono" id="repVal">1 / 1</div>
        <div class="sub mono" id="hashVal">hash {work_hash}</div>
      </div>
    </div>

    <div class="card">
      <div style="display:flex;justify-content:space-between;align-items:center;flex-wrap:wrap;gap:8px;">
        <div>
          <div class="lbl">Server Scaling View</div>
          <div class="sub" id="scaleCaption">Watching live Kubernetes replica count</div>
        </div>
        <span class="mono" style="font-size:12px;color:var(--muted);" id="modeLabel">mode: {APP_MODE}</span>
      </div>
      <div class="nodes-grid" id="nodesGrid"></div>
    </div>
  </div>

  <script>
    const mode = "{APP_MODE}";
    let spikeTimer = null;

    function renderNodes(desired, ready, state) {{
      const maxSlots = mode === "smart" ? 6 : 1;
      const grid = document.getElementById("nodesGrid");
      grid.style.gridTemplateColumns = maxSlots === 1 ? "repeat(1, minmax(180px, 260px))" : "repeat(6, 1fr)";
      let html = "";
      for (let i = 1; i <= maxSlots; i++) {{
        let cls = "node";
        let label = "Idle";
        if (i <= ready) {{
          cls = state === "CRASHED" ? "node dead" : "node active";
          label = state === "CRASHED" ? "Overloaded" : "Serving";
        }} else if (i <= desired) {{
          cls = "node";
          label = "Starting...";
        }}
        html += `<div class="${{cls}}"><div class="node-dot"></div><div class="mono" style="font-weight:600;">Server ${{i}}</div><div style="font-size:11.5px;margin-top:2px;">${{label}}</div></div>`;
      }}
      grid.innerHTML = html;
    }}

    function applyState(d) {{
      const st = d.state || "HEALTHY";
      const pill = document.getElementById("statePill");
      const crashBanner = document.getElementById("crashBanner");
      const recoverBanner = document.getElementById("recoverBanner");

      pill.textContent = st;
      pill.className = "pill " + (st === "CRASHED" ? "crashed" : (st === "RECOVERING" ? "recovering" : ""));
      document.body.classList.toggle("crashed", st === "CRASHED");
      crashBanner.classList.toggle("show", st === "CRASHED");
      recoverBanner.classList.toggle("show", st === "RECOVERING");

      const ms = d.last_ms ?? d.compute_ms ?? 0;
      document.getElementById("msVal").textContent = ms.toFixed(1) + " ms";
      document.getElementById("bannerMs").textContent = ms.toFixed(1) + " ms";
      document.getElementById("recoverMs").textContent = ms.toFixed(1) + " ms";
      document.getElementById("flightVal").textContent = (d.in_flight ?? 0) + " in-flight";
      document.getElementById("reqVal").textContent = d.requests ?? 0;
      if (d.pod) document.getElementById("podVal").textContent = d.pod;
      if (d.work_hash) document.getElementById("hashVal").textContent = "hash " + d.work_hash;

      const rep = d.replicas || {{ desired: 1, ready: 1 }};
      document.getElementById("repVal").textContent = `${{rep.ready}} / ${{rep.desired}}`;
      document.getElementById("scaleCaption").textContent =
        mode === "smart"
          ? `Smart controller: ${{rep.ready}} ready of ${{rep.desired}} desired servers (scales up under load, scales down when quiet)`
          : mode === "crash"
            ? "Fixed 1 server — heavy spikes push it to CRASHED, stopping spikes brings it back"
            : "Fixed 1 server — steady baseline";
      renderNodes(rep.desired, rep.ready, st);
    }}

    async function sendOnce() {{
      try {{
        const d = await (await fetch("/api/ping")).json();
        applyState(d);
      }} catch (_) {{
        applyState({{ state: "CRASHED", last_ms: 9999, in_flight: 1, requests: document.getElementById("reqVal").textContent }});
      }}
    }}

    function toggleSpike() {{
      if (spikeTimer) return;
      document.getElementById("btnSpike").disabled = true;
      document.getElementById("btnStop").disabled = false;
      const concurrency = mode === "crash" ? 6 : 3;
      spikeTimer = setInterval(() => {{
        for (let i = 0; i < concurrency; i++) fetch("/api/ping").catch(() => {{}});
      }}, 350);
    }}

    function stopSpike() {{
      if (spikeTimer) {{ clearInterval(spikeTimer); spikeTimer = null; }}
      document.getElementById("btnSpike").disabled = false;
      document.getElementById("btnStop").disabled = true;
    }}

    async function pollStatus() {{
      try {{
        const d = await (await fetch("/api/status")).json();
        applyState(d);
      }} catch (_) {{}}
    }}

    renderNodes(1, 1, "HEALTHY");
    pollStatus();
    setInterval(pollStatus, 1500);
  </script>
</body>
</html>"""
