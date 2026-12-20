# Kubernetes Carbon-Resilience Orchestrator

A live, carbon-aware Kubernetes orchestration lab that demonstrates **real-time failure recovery**, **horizontal autoscaling via RBAC**, and **grid carbon-intensity tracking** using genuine CPU-bound workloads?zero simulated or self-polled metrics.

![Kubernetes](https://img.shields.io/badge/Kubernetes-Kind-326CE5?logo=kubernetes&logoColor=white)
![FastAPI](https://img.shields.io/badge/FastAPI-009688?logo=fastapi&logoColor=white)
![Docker](https://img.shields.io/badge/Docker-2496ED?logo=docker&logoColor=white)
![Cloudflare](https://img.shields.io/badge/Cloudflare_Tunnel-F38020?logo=cloudflare&logoColor=white)

---

## Live Demo Endpoints

| Service | Public URL | Mode | Behavior |
| :--- | :--- | :--- | :--- |
| **Control Center** | `https://dashboard.nakulan.in` | In-Cluster FastAPI + RBAC | Live load injector, telemetry charts, and 5-phase **Auto-Demo** |
| **Baseline App** | `https://stable.nakulan.in` | `APP_MODE=stable` | Fixed 1 pod, low CPU SHA-256 baseline |
| **Failure App** | `https://crash.nakulan.in` | `APP_MODE=crash` | Fixed 1 pod, saturates naturally under traffic spikes |
| **Smart App** | `https://smart.nakulan.in` | `APP_MODE=smart` | Pre-warmed (3 pods), auto-scales up/down (`1 <-> 6` pods) |

---

## Architecture Overview

    Internet (HTTPS)
       |
       v
    Cloudflare DNS & Tunnel (cloudflared)
       |
       |-- dashboard.nakulan.in  --> svc/control-panel-svc:8000 (FastAPI + RBAC)
       |-- stable.nakulan.in     --> svc/stable-app-svc:8081
       |-- crash.nakulan.in      --> svc/crash-app-svc:8082
       `-- smart.nakulan.in      --> svc/smart-app-svc:8083
                                           ^
                        Internal K8s DNS   |   apps_v1.patch_namespaced_deployment_scale
                      (httpx load worker)  |   (ServiceAccount: control-panel-sa)
                                           v
                            Kind Cluster: resilience-carbon-lab

### Key Engineering Decisions
- **Real Compute Workloads:** Every HTTP request executes a genuine SHA-256 hashing loop (`do_real_work`) so latency spikes and pod saturation reflect actual CPU pressure.
- **No Fake Self-Polling:** Demo app UIs never poll themselves in the background; `Requests Served` increments strictly on real inbound HTTP traffic.
- **Least-Privilege RBAC:** The in-cluster `control-panel` pod scales `smart-app` through a dedicated `ServiceAccount` (`control-panel-sa`) and namespaced `Role` scoped only to `deployments` and `deployments/scale`.
- **Carbon Accounting:** Estimates `gCO2` dynamically from active pod count, request duration, and configurable grid carbon intensity (`gCO2/kWh`).
- **Hands-Free Auto-Demo Mode:** A one-click 5-phase sequence (`Baseline -> Overload -> Recovery -> Scale-Up -> Carbon-Save Scale-Down`) built directly into the Control Center.

---

## Benchmark & Resilience Results

- **Load Test (Headless Locust 2.46.0):** Sustained **8,961 requests** with **0% failure rate** during orchestration benchmarking.
- **Autoscaling Tuning (`smart-app`):** Pre-warming to 3 replicas, using a `5.0s` `httpx` timeout, and scaling `+2` pods per step helps minimize false-positive timeout spikes under burst traffic.

---

## Quickstart (Local Kind Cluster)

### 1. Build & Load Images
    docker build -t carbon-control-panel:latest -f control_panel/Dockerfile .
    docker build -t carbon-demo-app:latest -f sample-app/Dockerfile sample-app/

    kind load docker-image carbon-control-panel:latest --name resilience-carbon-lab
    kind load docker-image carbon-demo-app:latest --name resilience-carbon-lab

### 2. Deploy Manifests
    kubectl apply -f k8s/control-panel.yaml
    kubectl apply -f k8s/demo-apps.yaml
    kubectl rollout status deployment control-panel stable-app crash-app smart-app

### 3. Port-Forward & Access
    kubectl port-forward --address 127.0.0.1 svc/control-panel-svc 8000:8000
    kubectl port-forward --address 127.0.0.1 svc/stable-app-svc 8081:8081
    kubectl port-forward --address 127.0.0.1 svc/crash-app-svc 8082:8082
    kubectl port-forward --address 127.0.0.1 svc/smart-app-svc 8083:8083

Open `http://127.0.0.1:8000` (or `https://dashboard.nakulan.in` with `cloudflared tunnel run carbon-lab`) and click **Run Auto-Demo**.

---

## Author

**Nakulan R** - M.Sc. Software Systems @ SKASC, Coimbatore  
Portfolio: [nakulan.in](https://www.nakulan.in) | LinkedIn: [linkedin.com/in/nakulan-r](https://www.linkedin.com/in/nakulan-r) | GitHub: [@Nakulan12](https://github.com/Nakulan12)
