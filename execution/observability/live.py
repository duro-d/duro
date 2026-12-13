"""Run a private Compose project for an execution gateway scenario on Linux."""
import json
import math
import os
from pathlib import Path
import subprocess
import time
from urllib.parse import urlencode
import uuid

from routing.e2e.run import eventually, expect, ports, request

DIRECTORY = Path(__file__).resolve().parent


class Observer:
    def __init__(self, resources, temp, metrics):
        self.bridge = subprocess.check_output(
            ["docker", "network", "inspect", "bridge", "--format", "{{(index .IPAM.Config 0).Gateway}}"],
            text=True,
        ).strip()
        self.addresses = [self.bridge + ":" + addr.rsplit(":", 1)[1] for addr in metrics]
        targets = temp / "targets.json"
        targets.write_text(json.dumps([{"targets": self.addresses}]))
        targets.chmod(0o644)
        prometheus, grafana = ports(2)
        self.prometheus = "http://" + prometheus
        self.grafana = "http://" + grafana
        env = dict(os.environ, DURO_WORKER_TARGETS=str(targets),
                   DURO_PROMETHEUS_PORT=prometheus.split(":")[1],
                   DURO_GRAFANA_PORT=grafana.split(":")[1])
        command = ["docker", "compose", "-p", "duro-observe-" + uuid.uuid4().hex]

        def compose(*args):
            subprocess.run(command + list(args), cwd=DIRECTORY, env=env, check=True)

        # Only the volume of this disposable test project is removed.
        resources.callback(compose, "down", "-v")
        compose("up", "-d")
        eventually(lambda: request(self.grafana + "/api/health")[0] == 200, timeout=60)
        eventually(lambda: request(self.prometheus + "/-/ready")[0] == 200, timeout=60)

    def query(self, expr):
        response = expect(request(self.prometheus + "/api/v1/query?" + urlencode({"query": expr})))
        assert response["status"] == "success"
        return response["data"]["result"]

    def wait_ready(self):
        def ready():
            up = self.query('up{job="duro-worker"}')
            return {r["metric"]["instance"] for r in up if r["value"][1] == "1"} == set(self.addresses)

        eventually(ready, timeout=60)

    def check_recovery(self, survivor, failed):
        def recovered():
            up = {v["metric"]["instance"]: v["value"][1]
                  for v in self.query('up{job="duro-worker"}')}
            return (up == {survivor: "1", failed: "0"} and
                    any(v["metric"]["instance"] == survivor and float(v["value"][1]) > 0
                        for v in self.query(
                            'duro_worker_events_total{job="duro-worker",event="transfer_activation"}')))

        eventually(recovered, timeout=30)

    def check(self, logs):
        # Wait for the worker counters to be scraped after the transfer.
        eventually(lambda: any(float(v["value"][1]) > 0 for v in self.query(
            'duro_worker_events_total{job="duro-worker",event="transfer_activation"}')))
        dashboard = expect(request(self.grafana + "/api/dashboards/uid/duro-worker"))["dashboard"]
        original = json.loads((DIRECTORY / "grafana/dashboards/worker.json").read_text())
        queries = []
        for panel in dashboard["panels"]:
            for target in panel["targets"]:
                queries.append(dict(refId=f"p{panel['id']}{target['refId']}", expr=target["expr"],
                                    datasource=panel["datasource"], intervalMs=2000, maxDataPoints=120,
                                    instant=False, range=True))
        assert [q["expr"] for q in queries] == [t["expr"] for p in original["panels"] for t in p["targets"]]
        # Grafana aligns range queries to the step. The newest scrape can
        # be outside that range even if an instant query already sees it.
        def finite_counts():
            now = int(time.time() * 1000)
            data = expect(request(self.grafana + "/api/ds/query",
                                  dict(queries=queries, **{"from": str(now-60000), "to": str(now)})))
            counts = {}
            for q in queries:
                result = data["results"][q["refId"]]
                assert not result.get("error"), result
                # Histogram quantiles may be undefined before the first event.
                values = [v for frame in result.get("frames", [])
                          for series in frame["data"]["values"][1:] for v in series
                          if isinstance(v, (int, float)) and math.isfinite(v)]
                if not values:
                    return None
                counts[q["refId"]] = len(values)
            return counts

        counts = eventually(finite_counts, timeout=15)
        report = {"uid": dashboard["uid"], "targets": len(self.addresses),
                  "panels": len(dashboard["panels"]), "finite_values": counts}
        (logs / "dashboard.json").write_text(json.dumps(report, indent=2) + "\n")
        return {"panels": report["panels"], "queries": len(queries), "targets": len(self.addresses)}
