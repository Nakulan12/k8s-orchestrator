import math
import os
import time
from dataclasses import dataclass, asdict
from typing import List, Dict, Any, Optional

import requests
from dotenv import load_dotenv
from kubernetes import client, config

load_dotenv()


@dataclass
class PodEnergyMetric:
    pod_name: str
    cpu_millicores: float
    memory_mib: float
    cpu_utilization: float
    estimated_watts: float


@dataclass
class CarbonSnapshot:
    deployment_name: str
    namespace: str
    timestamp: float
    replica_count: int
    total_cpu_millicores: float
    total_memory_mib: float
    total_power_watts: float
    grid_mode: str
    carbon_source: str
    grid_zone: str
    carbon_intensity_gco2_kwh: float
    grid_regime: str
    emissions_gco2_per_hr: float
    pods: List[PodEnergyMetric]

    def to_dict(self) -> Dict[str, Any]:
        return asdict(self)


class CarbonIntelligence:
    """
    Production-ready energy and carbon estimation module.
    Supports live Electricity Maps v3/home-assistant API with caching
    and automatic fallback to simulated presets/diurnal curve when offline
    or when no API key is configured.
    """

    GRID_PRESETS = {
        "clean": 120.0,      # High solar/wind generation
        "moderate": 350.0,   # Mixed grid
        "dirty": 680.0,      # Fossil-fuel peak
    }

    def __init__(
        self,
        p_idle_watts: float = 2.0,
        p_max_watts: float = 12.0,
        cpu_capacity_millicores: float = 500.0,
        pue: float = 1.2,
        zone: Optional[str] = None,
        cache_ttl_sec: int = 300,
    ):
        self.p_idle_watts = p_idle_watts
        self.p_max_watts = p_max_watts
        self.cpu_capacity_millicores = cpu_capacity_millicores
        self.pue = pue
        self.zone = zone or os.getenv("ELECTRICITY_MAPS_ZONE", "IN-SO")
        self.api_key = os.getenv("ELECTRICITY_MAPS_API_KEY", "").strip()
        self.cache_ttl_sec = cache_ttl_sec
        self._cache: Dict[str, tuple[float, float]] = {}

        # Works both locally (kubeconfig) and inside any cloud K8s cluster
        kube_context = os.getenv("KUBE_CONTEXT") or None
        try:
            config.load_incluster_config()
        except Exception:
            config.load_kube_config(context=kube_context)

        self.custom_api = client.CustomObjectsApi()

    @staticmethod
    def _parse_cpu_millicores(cpu_str: str) -> float:
        if cpu_str.endswith("n"):
            return float(cpu_str[:-1]) / 1_000_000.0
        if cpu_str.endswith("u"):
            return float(cpu_str[:-1]) / 1_000.0
        if cpu_str.endswith("m"):
            return float(cpu_str[:-1])
        return float(cpu_str) * 1000.0

    @staticmethod
    def _parse_memory_mib(mem_str: str) -> float:
        if mem_str.endswith("Ki"):
            return float(mem_str[:-2]) / 1024.0
        if mem_str.endswith("Mi"):
            return float(mem_str[:-2])
        if mem_str.endswith("Gi"):
            return float(mem_str[:-2]) * 1024.0
        return float(mem_str) / (1024.0 * 1024.0)

    def _fetch_live_intensity(self, zone: str) -> Optional[float]:
        """Fetch live carbon intensity from Electricity Maps with caching."""
        if not self.api_key:
            return None

        now = time.time()
        cached = self._cache.get(zone)
        if cached and (now - cached[0]) < self.cache_ttl_sec:
            return cached[1]

        url = f"https://api.electricitymaps.com/v3/home-assistant?zone={zone}"
        try:
            resp = requests.get(url, headers={"auth-token": self.api_key}, timeout=5)
            resp.raise_for_status()
            data = resp.json()
            intensity = float(data["data"]["carbonIntensity"])
            self._cache[zone] = (now, intensity)
            return intensity
        except Exception:
            return cached[1] if cached else None

    def get_grid_carbon_intensity(self, mode: str = "auto") -> tuple[float, str, str]:
        """
        Return (carbon_intensity_gco2_per_kwh, grid_regime, source).
        Modes: 'live', 'clean', 'moderate', 'dirty', or 'auto'.
        """
        mode = mode.lower().strip()
        source = "simulated"

        if mode in self.GRID_PRESETS:
            intensity = self.GRID_PRESETS[mode]
            source = f"preset:{mode}"
        elif mode == "live" or (mode == "auto" and self.api_key):
            live_val = self._fetch_live_intensity(self.zone)
            if live_val is not None:
                intensity = live_val
                source = f"electricity-maps:{self.zone}"
            else:
                phase = (time.time() % 120.0) / 120.0
                intensity = 400.0 + 270.0 * math.sin(2.0 * math.pi * phase)
                source = "simulated-fallback"
        else:
            phase = (time.time() % 120.0) / 120.0
            intensity = 400.0 + 270.0 * math.sin(2.0 * math.pi * phase)
            source = "simulated-diurnal"

        if intensity < 250.0:
            regime = "LOW"
        elif intensity < 500.0:
            regime = "MEDIUM"
        else:
            regime = "HIGH"

        return round(intensity, 2), regime, source

    def estimate_pod_power_watts(self, cpu_millicores: float) -> tuple[float, float]:
        u = min(max(cpu_millicores / self.cpu_capacity_millicores, 0.0), 1.0)
        watts = (self.p_idle_watts + (self.p_max_watts - self.p_idle_watts) * u) * self.pue
        return round(u, 4), round(watts, 3)

    def get_snapshot(
        self,
        deployment_name: str = "sample-app",
        namespace: str = "default",
        grid_mode: str = "auto",
    ) -> CarbonSnapshot:
        metrics_resp = self.custom_api.list_namespaced_custom_object(
            group="metrics.k8s.io",
            version="v1beta1",
            namespace=namespace,
            plural="pods",
        )

        pods: List[PodEnergyMetric] = []
        total_cpu = 0.0
        total_mem = 0.0
        total_watts = 0.0

        for item in metrics_resp.get("items", []):
            pod_name = item["metadata"]["name"]
            if not pod_name.startswith(f"{deployment_name}-"):
                continue

            pod_cpu = 0.0
            pod_mem = 0.0
            for c in item.get("containers", []):
                pod_cpu += self._parse_cpu_millicores(c["usage"]["cpu"])
                pod_mem += self._parse_memory_mib(c["usage"]["memory"])

            u, watts = self.estimate_pod_power_watts(pod_cpu)
            pods.append(
                PodEnergyMetric(
                    pod_name=pod_name,
                    cpu_millicores=round(pod_cpu, 2),
                    memory_mib=round(pod_mem, 2),
                    cpu_utilization=u,
                    estimated_watts=watts,
                )
            )
            total_cpu += pod_cpu
            total_mem += pod_mem
            total_watts += watts

        intensity, regime, source = self.get_grid_carbon_intensity(grid_mode)
        emissions_gco2_hr = (total_watts / 1000.0) * intensity

        return CarbonSnapshot(
            deployment_name=deployment_name,
            namespace=namespace,
            timestamp=time.time(),
            replica_count=len(pods),
            total_cpu_millicores=round(total_cpu, 2),
            total_memory_mib=round(total_mem, 2),
            total_power_watts=round(total_watts, 3),
            grid_mode=grid_mode,
            carbon_source=source,
            grid_zone=self.zone,
            carbon_intensity_gco2_kwh=intensity,
            grid_regime=regime,
            emissions_gco2_per_hr=round(emissions_gco2_hr, 4),
            pods=pods,
        )


if __name__ == "__main__":
    ci = CarbonIntelligence()
    for mode in ["live", "clean", "moderate", "dirty", "auto"]:
        snap = ci.get_snapshot(deployment_name="sample-app", grid_mode=mode)
        print(
            f"[{snap.grid_mode.upper():8s}] Source: {snap.carbon_source:22s} | "
            f"Pods: {snap.replica_count} | CPU: {snap.total_cpu_millicores:6.2f}m | "
            f"Grid: {snap.carbon_intensity_gco2_kwh:6.1f} gCO2/kWh ({snap.grid_regime}) | "
            f"Emissions: {snap.emissions_gco2_per_hr:6.4f} gCO2/hr"
        )