import os
from locust import HttpUser, LoadTestShape, between, task


class CloudAppUser(HttpUser):
    wait_time = between(0.1, 0.4)

    @task(4)
    def compute_work(self):
        intensity = int(os.getenv("WORK_INTENSITY", "15000"))
        self.client.get(f"/work?intensity={intensity}", name="/work")

    @task(1)
    def health_check(self):
        self.client.get("/health", name="/health")


class TrafficWaveShape(LoadTestShape):
    """
    Reproducible 3-phase workload profile (210s total):
      0 - 60s   : Steady baseline (10 users)
      60 - 150s : Flash-crowd burst (60 users)
      150 - 210s: Cool-down period (8 users)
    """

    stages = [
        {"duration": 60, "users": 10, "spawn_rate": 5},
        {"duration": 150, "users": 60, "spawn_rate": 15},
        {"duration": 210, "users": 8, "spawn_rate": 10},
    ]

    def tick(self):
        run_time = self.get_run_time()
        for stage in self.stages:
            if run_time < stage["duration"]:
                return (stage["users"], stage["spawn_rate"])
        return None
