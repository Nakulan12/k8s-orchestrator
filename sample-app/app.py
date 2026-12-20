import hashlib
import os
import socket
import time
from fastapi import FastAPI
from fastapi.responses import HTMLResponse

app = FastAPI(title="Carbon-Resilience Demo App")

START_TIME = time.time()
POD_NAME = socket.gethostname()
APP_MODE = os.getenv("APP_MODE", "smart").lower()  # stable | crash | smart
REQ_COUNT = 0

def do_real_work(iterations: int = 8000):
    """Genuine CPU work (SHA-256 loop) so load tests create real CPU & latency pressure."""
    data = b"carbon-resilience-k8s-load"
    for _ in range(iterations):
        data = hashlib.sha256(data).digest()
    return data.hex()[:12]

@app.get("/api/ping")
def ping():
    global REQ_COUNT
    REQ_COUNT += 1
    t0 = time.time()
    work_iters = 4000 if APP_MODE == "stable" else (18000 if APP_MODE == "crash" else 12000)
    work_hash = do_real_work(work_iters)
    compute_ms = round((time.time() - t0) * 1000, 2)
    return {
        "mode": APP_MODE,
        "pod": POD_NAME,
        "uptime_s": int(time.time() - START_TIME),
        "requests": REQ_COUNT,
        "compute_ms": compute_ms,
        "work_hash": work_hash,
        "ts": int(time.time() * 1000),
    }

@app.get("/", response_class=HTMLResponse)
def index():
    global REQ_COUNT
    REQ_COUNT += 1
    t0 = time.time()
    work_iters = 2000 if APP_MODE == "stable" else (12000 if APP_MODE == "crash" else 8000)
    do_real_work(work_iters)
    initial_ms = round((time.time() - t0) * 1000, 2)

    themes = {
        "stable": {
            "domain": "stable.nakulan.in",
            "title": "Baseline Static Service",
            "subtitle": "Predictable, low-CPU baseline with steady performance and minimal carbon footprint.",
            "badge": "BASELINE • REAL CPU WORK",
            "primary": "#0284c7",
            "glow": "rgba(2, 132, 199, 0.25)",
            "bg": "linear-gradient(135deg, #0f172a 0%, #0c4a6e 100%)",
            "pill_bg": "rgba(56, 189, 248, 0.15)",
            "pill_border": "rgba(56, 189, 248, 0.4)",
            "pill_color": "#7dd3fc",
            "note": "No background self-polling. Counts increment strictly from real HTTP requests.",
        },
        "crash": {
            "domain": "crash.nakulan.in",
            "title": "Fixed Single-Pod Service",
            "subtitle": "Locked to 1 pod running real SHA-256 CPU work — saturates naturally under traffic spikes.",
            "badge": "FIXED 1 POD • REAL CPU LOAD",
            "primary": "#ef4444",
            "glow": "rgba(239, 68, 68, 0.30)",
            "bg": "linear-gradient(135deg, #0f172a 0%, #450a0a 100%)",
            "pill_bg": "rgba(248, 113, 113, 0.15)",
            "pill_border": "rgba(248, 113, 113, 0.45)",
            "pill_color": "#fca5a5",
            "note": "Zero self-polling. High concurrency pushes this single pod into genuine CPU saturation.",
        },
        "smart": {
            "domain": "smart.nakulan.in",
            "title": "Carbon-Resilient Auto-Scaling",
            "subtitle": "Runs real CPU work distributed across Kubernetes pods scaled live via RBAC.",
            "badge": "AUTOSCALING • REAL CPU LOAD",
            "primary": "#10b981",
            "glow": "rgba(16, 185, 129, 0.28)",
            "bg": "linear-gradient(135deg, #0f172a 0%, #064e3b 100%)",
            "pill_bg": "rgba(52, 211, 153, 0.15)",
            "pill_border": "rgba(52, 211, 153, 0.45)",
            "pill_color": "#6ee7b7",
            "note": "Zero fake traffic. Every hit increments live counters on the exact pod that served it.",
        },
    }

    t = themes.get(APP_MODE, themes["smart"])

    return f"""<!DOCTYPE html>
<html lang="en">
<head>
  <meta charset="UTF-8" />
  <meta name="viewport" content="width=device-width, initial-scale=1.0" />
  <title>{t['domain']} | Carbon-Resilience Lab</title>
  <link href="https://fonts.googleapis.com/css2?family=Inter:wght@400;500;600;700;800&display=swap" rel="stylesheet">
  <style>
    * {{ box-sizing: border-box; margin: 0; padding: 0; }}
    body {{
      font-family: 'Inter', system-ui, sans-serif;
      background: {t['bg']};
      color: #f8fafc;
      min-height: 100vh;
      display: flex;
      align-items: center;
      justify-content: center;
      padding: 24px;
    }}
    .card {{
      width: 100%;
      max-width: 720px;
      background: rgba(15, 23, 42, 0.78);
      backdrop-filter: blur(16px);
      border: 1px solid rgba(255, 255, 255, 0.12);
      border-radius: 24px;
      padding: 36px;
      box-shadow: 0 25px 60px rgba(0, 0, 0, 0.45), 0 0 80px {t['glow']};
    }}
    .top {{
      display: flex;
      justify-content: space-between;
      align-items: center;
      flex-wrap: wrap;
      gap: 12px;
      margin-bottom: 20px;
    }}
    .badge {{
      display: inline-flex;
      align-items: center;
      gap: 8px;
      padding: 6px 14px;
      border-radius: 999px;
      background: {t['pill_bg']};
      border: 1px solid {t['pill_border']};
      color: {t['pill_color']};
      font-size: 11px;
      font-weight: 800;
      letter-spacing: 0.08em;
    }}
    .dot {{
      width: 8px;
      height: 8px;
      border-radius: 50%;
      background: {t['primary']};
      box-shadow: 0 0 12px {t['primary']};
    }}
    h1 {{ font-size: 32px; font-weight: 800; letter-spacing: -0.02em; margin-bottom: 8px; }}
    .domain {{ color: {t['primary']}; }}
    .sub {{ color: #cbd5e1; font-size: 15px; line-height: 1.5; margin-bottom: 26px; }}
    .grid {{ display: grid; grid-template-columns: repeat(3, 1fr); gap: 14px; margin-bottom: 24px; }}
    .stat {{
      background: rgba(255, 255, 255, 0.04);
      border: 1px solid rgba(255, 255, 255, 0.09);
      border-radius: 16px;
      padding: 16px;
    }}
    .lbl {{ font-size: 11px; font-weight: 700; text-transform: uppercase; letter-spacing: 0.06em; color: #94a3b8; margin-bottom: 6px; }}
    .val {{ font-size: 24px; font-weight: 800; color: #f8fafc; }}
    .val.small {{ font-size: 14px; font-family: ui-monospace, SFMono-Regular, monospace; color: #e2e8f0; word-break: break-all; }}
    .actions {{
      display: flex;
      justify-content: space-between;
      align-items: center;
      flex-wrap: wrap;
      gap: 12px;
      background: rgba(0, 0, 0, 0.25);
      border: 1px solid rgba(255, 255, 255, 0.08);
      border-radius: 16px;
      padding: 14px 18px;
      margin-bottom: 20px;
    }}
    button {{
      padding: 9px 16px;
      border-radius: 10px;
      border: 1px solid {t['pill_border']};
      background: {t['pill_bg']};
      color: {t['pill_color']};
      font-size: 13px;
      font-weight: 700;
      cursor: pointer;
    }}
    button:hover {{ filter: brightness(1.15); }}
    .footer {{
      display: flex;
      justify-content: space-between;
      align-items: center;
      flex-wrap: wrap;
      gap: 10px;
      font-size: 13px;
      color: #94a3b8;
      border-top: 1px solid rgba(255, 255, 255, 0.08);
      padding-top: 16px;
    }}
    a {{ color: {t['pill_color']}; text-decoration: none; font-weight: 600; }}
    a:hover {{ text-decoration: underline; }}
    @media (max-width: 600px) {{ .grid {{ grid-template-columns: 1fr; }} }}
  </style>
</head>
<body>
  <div class="card">
    <div class="top">
      <div class="badge"><span class="dot"></span>{t['badge']}</div>
      <div style="font-size:12px;color:#94a3b8;font-weight:600;">Kind Cluster &bull; resilience-carbon-lab</div>
    </div>

    <h1><span class="domain">{t['domain']}</span></h1>
    <div class="sub"><strong>{t['title']}</strong> &mdash; {t['subtitle']}</div>

    <div class="grid">
      <div class="stat">
        <div class="lbl">Serving Pod</div>
        <div class="val small" id="pod">{POD_NAME}</div>
      </div>
      <div class="stat">
        <div class="lbl">Real CPU Time</div>
        <div class="val"><span id="lat">{initial_ms}</span> <small style="font-size:13px;color:#94a3b8">ms</small></div>
      </div>
      <div class="stat">
        <div class="lbl">Real Requests</div>
        <div class="val" id="reqs">{REQ_COUNT}</div>
      </div>
    </div>

    <div class="actions">
      <span id="uptime" style="font-size:13px;color:#cbd5e1;font-weight:600;">Uptime: {int(time.time() - START_TIME)}s</span>
      <button onclick="checkLive()">Check Live Status (1 real request)</button>
    </div>

    <div class="footer">
      <span>{t['note']}</span>
      <a href="https://dashboard.nakulan.in" target="_blank">Open Control Center &rarr;</a>
    </div>
  </div>

  <script>
    function fmt(sec) {{
      const m = Math.floor(sec / 60);
      const s = sec % 60;
      return m > 0 ? (m + 'm ' + s + 's') : (s + 's');
    }}

    async function checkLive() {{
      try {{
        const r = await fetch('/api/ping');
        const d = await r.json();
        document.getElementById('pod').textContent = d.pod;
        document.getElementById('reqs').textContent = d.requests;
        document.getElementById('lat').textContent = d.compute_ms;
        document.getElementById('uptime').textContent = 'Uptime: ' + fmt(d.uptime_s);
      }} catch (e) {{
        document.getElementById('lat').textContent = 'ERR';
      }}
    }}
  </script>
</body>
</html>"""
