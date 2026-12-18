import time
from collections import deque
from dataclasses import dataclass, asdict
from typing import List, Dict, Any, Optional

import numpy as np
from sklearn.linear_model import LinearRegression
from kubernetes import client, config

from carbon import CarbonIntelligence, CarbonSnapshot


@dataclass
class ScalingDecision:
    timestamp: float
    deployment_name: str
    namespace: str
    current_replicas: int
    desired_replicas: int
    action: str  # SCALE_UP, SCALE_DOWN, HOLD
    grid_regime: str
    carbon_intensity_gco2_kwh: float
    emissions_gco2_per_hr: float
    current_cpu_millicores: float
    predicted_cpu_millicores: float
    target_cpu_per_pod_m: float
    reason: str
    applied: bool

    def to_dict(self) -> Dict[str, Any]:
        return asdict(self)


class AutonomousOrchestrator:
    """
    MAPE-K Autonomous Multi-Objective Kubernetes Resource Orchestrator.
    Balances SLA headroom, short-term demand prediction, scaling stability,
    and operational carbon emissions (gCO2/hr).
    """

    def __init__(
        self,
        min_replicas: int = 1,
        max_replicas: int = 6,
        history_size: int = 12,
        scale_up_cooldown_sec: float = 15.0,
        scale_down_cooldown_low_carbon_sec: float = 60.0,
        scale_down_cooldown_high_carbon_sec: float = 25.0,
        dry_run: bool = False,
    ):
        self.min_replicas = min_replicas
        self.max_replicas = max_replicas
        self.scale_up_cooldown_sec = scale_up_cooldown_sec
        self.scale_down_cooldown_low_carbon_sec = scale_down_cooldown_low_carbon_sec
        self.scale_down_cooldown_high_carbon_sec = scale_down_cooldown_high_carbon_sec
        self.dry_run = dry_run

        self.carbon = CarbonIntelligence()
        try:
            config.load_kube_config()
        except Exception:
            config.load_incluster_config()

        self.apps_api = client.AppsV1Api()
        self.cpu_history: Dict[str, deque] = {}
        self.history_size = history_size
        self.last_scale_time: Dict[str, float] = {}
        self.decision_log: List[ScalingDecision] = []

    def list_deployments(self, namespace: str = "default") -> List[str]:
        """App-agnostic discovery of deployments in the target namespace."""
        deps = self.apps_api.list_namespaced_deployment(namespace=namespace)
        return sorted([d.metadata.name for d in deps.items])

    def _get_target_cpu_per_pod(self, grid_regime: str) -> float:
        """
        Carbon-elastic per-pod CPU target (millicores):
        - LOW carbon: generous headroom (lower utilization threshold)
        - MEDIUM carbon: balanced utilization
        - HIGH carbon: tighter utilization to reduce idle power/emissions
        """
        if grid_regime == "LOW":
            return 120.0
        if grid_regime == "MEDIUM":
            return 180.0
        return 250.0  # HIGH

    def _predict_cpu_demand(self, deployment_name: str, current_cpu: float) -> float:
        """Short-term CPU demand forecast using linear regression on recent telemetry."""
        buf = self.cpu_history.setdefault(deployment_name, deque(maxlen=self.history_size))
        buf.append(current_cpu)

        if len(buf) < 4:
            return current_cpu

        X = np.arange(len(buf)).reshape(-1, 1)
        y = np.array(buf, dtype=float)
        model = LinearRegression()
        model.fit(X, y)

        # Predict 2 control intervals ahead
        next_step = np.array([[len(buf) + 1]])
        predicted = float(model.predict(next_step)[0])
        return round(max(predicted, 0.0), 2)

    def _apply_replicas(self, deployment_name: str, namespace: str, replicas: int) -> bool:
        """Patch deployment replica count via Kubernetes AppsV1Api."""
        if self.dry_run:
            return False
        body = {"spec": {"replicas": replicas}}
        self.apps_api.patch_namespaced_deployment_scale(
            name=deployment_name,
            namespace=namespace,
            body=body,
        )
        return True

    def evaluate_and_act(
        self,
        deployment_name: str = "sample-app",
        namespace: str = "default",
        grid_mode: str = "auto",
    ) -> tuple[CarbonSnapshot, ScalingDecision]:
        """Run one full MAPE-K control cycle for the target deployment."""
        snap = self.carbon.get_snapshot(
            deployment_name=deployment_name,
            namespace=namespace,
            grid_mode=grid_mode,
        )

        current_replicas = max(snap.replica_count, self.min_replicas)
        predicted_cpu = self._predict_cpu_demand(deployment_name, snap.total_cpu_millicores)
        target_cpu_per_pod = self._get_target_cpu_per_pod(snap.grid_regime)

        # Use the higher of current and predicted CPU to stay proactive against surges
        effective_cpu = max(snap.total_cpu_millicores, predicted_cpu)
        raw_desired = int(np.ceil(effective_cpu / target_cpu_per_pod)) if effective_cpu > 0 else self.min_replicas
        desired_replicas = max(self.min_replicas, min(self.max_replicas, raw_desired))

        now = time.time()
        last_ts = self.last_scale_time.get(deployment_name, 0.0)
        elapsed = now - last_ts

        action = "HOLD"
        applied = False
        reason = (
            f"Balanced: {current_replicas} pod(s) sufficient for "
            f"{effective_cpu:.1f}m effective CPU at {target_cpu_per_pod:.0f}m/pod "
            f"({snap.grid_regime} carbon grid)."
        )

        if desired_replicas > current_replicas:
            if elapsed >= self.scale_up_cooldown_sec:
                action = "SCALE_UP"
                applied = self._apply_replicas(deployment_name, namespace, desired_replicas)
                self.last_scale_time[deployment_name] = now
                reason = (
                    f"Proactive scale-up ({current_replicas}->{desired_replicas}): "
                    f"predicted CPU {predicted_cpu:.1f}m exceeds {target_cpu_per_pod:.0f}m/pod "
                    f"threshold in {snap.grid_regime} carbon regime."
                )
            else:
                remaining = int(self.scale_up_cooldown_sec - elapsed)
                desired_replicas = current_replicas
                reason = f"Scale-up suppressed by cool-down ({remaining}s remaining)."

        elif desired_replicas < current_replicas:
            cooldown = (
                self.scale_down_cooldown_high_carbon_sec
                if snap.grid_regime == "HIGH"
                else self.scale_down_cooldown_low_carbon_sec
            )
            if elapsed >= cooldown:
                action = "SCALE_DOWN"
                applied = self._apply_replicas(deployment_name, namespace, desired_replicas)
                self.last_scale_time[deployment_name] = now
                reason = (
                    f"Carbon-aware scale-down ({current_replicas}->{desired_replicas}): "
                    f"effective CPU {effective_cpu:.1f}m below threshold in "
                    f"{snap.grid_regime} carbon regime to reduce emissions."
                )
            else:
                remaining = int(cooldown - elapsed)
                desired_replicas = current_replicas
                reason = (
                    f"Scale-down deferred by asymmetric cool-down "
                    f"({remaining}s left, {snap.grid_regime} grid)."
                )

        decision = ScalingDecision(
            timestamp=now,
            deployment_name=deployment_name,
            namespace=namespace,
            current_replicas=current_replicas,
            desired_replicas=desired_replicas,
            action=action,
            grid_regime=snap.grid_regime,
            carbon_intensity_gco2_kwh=snap.carbon_intensity_gco2_kwh,
            emissions_gco2_per_hr=snap.emissions_gco2_per_hr,
            current_cpu_millicores=snap.total_cpu_millicores,
            predicted_cpu_millicores=predicted_cpu,
            target_cpu_per_pod_m=target_cpu_per_pod,
            reason=reason,
            applied=applied,
        )
        self.decision_log.append(decision)
        return snap, decision


if __name__ == "__main__":
    orch = AutonomousOrchestrator(min_replicas=1, max_replicas=6, dry_run=True)
    print("Discovered deployments:", orch.list_deployments("default"))
    print("-" * 80)

    for i in range(4):
        snap, dec = orch.evaluate_and_act(
            deployment_name="sample-app",
            namespace="default",
            grid_mode="auto",
        )
        print(
            f"Cycle {i+1} | Action: {dec.action:10s} | "
            f"Replicas: {dec.current_replicas}->{dec.desired_replicas} | "
            f"CPU: {dec.current_cpu_millicores:5.1f}m (pred {dec.predicted_cpu_millicores:5.1f}m) | "
            f"Grid: {dec.grid_regime:6s} | "
            f"Reason: {dec.reason}"
        )
        time.sleep(2)