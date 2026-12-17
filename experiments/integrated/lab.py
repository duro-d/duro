"""Private, disposable instance of the root Compose deployment."""

import json
import os
import secrets
import shutil
import subprocess as sp
import sys
import time
from copy import deepcopy
from pathlib import Path
from urllib.request import urlopen

HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[1]
sys.path.insert(0, str(ROOT))
from execution.e2e.router import package
from routing.e2e.run import eventually, expect, ports, request

IMAGE = "duro19-patroni:4.1.6-pg18"


def build(bins):
    bins.mkdir(parents=True, exist_ok=True)
    sp.run(["docker", "build", "-t", IMAGE, "storage/patroni"], cwd=ROOT, check=True)
    sp.run(
        ["cargo", "build", "--release", "--locked", "--bin", "duro-worker"],
        cwd=ROOT / "execution",
        check=True,
    )
    for folder, name in [("routing", "router"), ("storage", "storage")]:
        sp.run(
            ["go", "build", "-mod=readonly", "-o", bins / folder, "./cmd/" + name],
            cwd=ROOT / folder,
            env=dict(os.environ, CGO_ENABLED="0"),
            check=True,
        )
    sp.run(["go", "build", "-o", bins / "load", "load.go"], cwd=HERE, check=True)


class Lab:
    def __init__(self, directory, bins, count, policy, extra=False):
        self.name = "duro-bench-" + secrets.token_hex(6)
        self.file = directory / "compose.json"
        self.bins = bins
        self.token, self.admin = secrets.token_hex(24), secrets.token_hex(24)
        public, control, store, *workers = ports(3 + count + extra)
        self.url = "http://" + public
        self.control = "http://" + control
        self.metrics = {"router": control, "storage": store}
        env = dict(
            os.environ,
            DURO_TOKEN=self.token,
            DURO_CONTROLLER_TOKEN=self.admin,
            DURO_PORT=public.split(":")[1],
            DURO_POLICY=policy,
            DURO_SLOTS="4",
            DURO_QUEUE="1000",
            DURO_OBJECT_QUEUE="100",
            DURO_STORAGE_LOG_LEVEL="info",
        )
        config = json.loads(
            sp.check_output(
                [
                    "docker",
                    "compose",
                    "-p",
                    self.name,
                    "-f",
                    "compose.yaml",
                    "config",
                    "--format",
                    "json",
                ],
                cwd=ROOT,
                env=env,
            )
        )
        services = config["services"]
        for name in ("grafana", "prometheus"):
            del services[name], config["volumes"][name]
        password = secrets.token_hex(18)
        replica = secrets.token_hex(18)
        for i in range(1, 4):
            pg = services[f"pg{i}"]
            pg.pop("build", None)
            pg.update(image=IMAGE, pull_policy="never")
            pg["environment"].update(
                PATRONI_SUPERUSER_PASSWORD=password, PATRONI_REPLICATION_PASSWORD=replica
            )
        db = services["storage"]["environment"]
        db["DURO_STORAGE_DATABASE_URL"] = db["DURO_STORAGE_DATABASE_URL"].replace(
            "duro-local", password
        )
        services.pop("worker2")
        router = services["router"]
        router["depends_on"] = {}
        for i, addr in enumerate(workers, 1):
            name = f"worker{i}"
            worker = services[name] = deepcopy(services["worker1"])
            worker["environment"]["DURO_ADVERTISE"] = name + ":7200"
            self.metrics[name] = addr
            if i <= count:
                router["depends_on"][name] = {"condition": "service_healthy"}
            else:
                worker["profiles"] = ["add"]
        # Reuse the Patroni base and bind release binaries read-only to avoid a second Rust build.
        for name, addr in self.metrics.items():
            service = services[name]
            service.pop("build")
            worker = name.startswith("worker")
            port = 9200 if worker else 8081 if name == "router" else 7101
            service.setdefault("ports", []).append(f"127.0.0.1:{addr.split(':')[1]}:{port}")
            binary = (
                ROOT / "execution/target/release/duro-worker"
                if worker
                else bins / ("routing" if name == "router" else name)
            )
            service.update(
                image=IMAGE, user="10001", volumes=[f"{binary}:/usr/local/bin/{name}:ro"]
            )
            if name != "storage":
                service["entrypoint"] = ["/usr/local/bin/" + name]
            probe = 8080 if name == "router" else port
            service["healthcheck"]["test"] = [
                "CMD",
                "python3",
                "-c",
                f"import urllib.request;urllib.request.urlopen('http://127.0.0.1:{probe}/readyz')",
            ]
        for service in services.values():
            service["logging"] = {
                "driver": "local",
                "options": {"max-size": "12m", "max-file": "2"},
            }
        self.file.write_text(json.dumps(config))

    def compose(self, *args):
        return sp.check_output(
            ["docker", "compose", "-p", self.name, "-f", self.file, *args], text=True
        )

    def call(self, op, data, status=200, code=None):
        def attempt():
            response = request(self.url + "/v1/" + op, data, self.token)
            if response[0] in (503, 504):
                return None
            return expect(response, status, code)

        return eventually(attempt, 40)

    def start(self):
        self.compose("up", "--no-build", "--wait", "--wait-timeout", "200")
        self.call("registerType", package("bench", ["spend"], (HERE / "quota.js").read_bytes()))
        for i in range(1, 4):
            self.primary = f"pg{i}"
            if self.sql("select not pg_is_in_recovery()") == "t":
                break
        assert (
            self.sql("""select current_setting('fsync')='on' and current_setting('synchronous_commit')='on'
            and current_setting('synchronous_standby_names')<>'' and exists
            (select from pg_stat_replication where state='streaming' and sync_state='sync')""")
            == "t"
        )

    def sql(self, query):
        return self.compose(
            "exec", "-T", self.primary, "psql", "-XAt", "-U", "postgres", "-c", query
        ).strip()

    def load(self, *args, **opts):
        return sp.Popen(
            [self.bins / "load", "-url", self.url, *map(str, args)],
            env=dict(os.environ, DURO_TOKEN=self.token),
            **opts,
        )

    def prepare(self, count, trace):
        """Keep failed preparations separate from the admission window."""
        if count >= 1000:
            self.groups()
        proc = self.load("-prepare", count)
        try:
            with trace.open("w") as out:
                while proc.poll() is None:
                    try:
                        proc.wait(timeout=4)
                    except sp.TimeoutExpired:
                        pass
                    db = self.database()
                    free = shutil.disk_usage(ROOT).free
                    snapshot = {"time": time.time(), "free": free, "db": db}
                    if count >= 1000:
                        snapshot["data"] = self.sample()
                    print(json.dumps(snapshot, separators=(",", ":")), file=out, flush=True)
                    if free < 2 * 1024**3 or db["objects"] - db["live"] > 128:
                        raise RuntimeError("disk or lease safety limit", free, db)
            if proc.returncode:
                raise RuntimeError("create failed")
        finally:
            if proc.poll() is None:
                proc.terminate()
                proc.wait()

    def close(self):
        self.compose("down", "--volumes", "--timeout", "5")

    def database(self):
        return json.loads(
            self.sql("""select json_build_object(
            'version',current_setting('server_version'),'fsync',current_setting('fsync'),
            'sync',current_setting('synchronous_commit'),'standbys',current_setting('synchronous_standby_names'),
            'replication',(select json_agg(json_build_array(application_name,sync_state,
                state,pg_wal_lsn_diff(sent_lsn,flush_lsn))) from pg_stat_replication),
            'wal',pg_wal_lsn_diff(pg_current_wal_insert_lsn(),'0/0'),
            'database',pg_database_size(current_database()),'receipts',pg_table_size('receipts'),
            'indexes',pg_indexes_size('receipts'),'objects',count(*),'avg_bytes',round(avg(kv_bytes),1),
            'live',count(*) filter(where lease_until>now()),'epochs',max(epoch),
            'owners',(select json_agg(n) from (select count(*) n from objects group by worker_id) x),
            'locks',(select count(*) from pg_locks where not granted),
            'waits',(select json_agg(wait_event) from pg_stat_activity where state='active'),
            'transactions',(select xact_commit from pg_stat_database where datname=current_database()))
            from objects where published""")
        )

    def groups(self):
        ids = self.compose("ps", "-q").split()
        rows = json.loads(sp.check_output(["docker", "inspect", *ids]))
        groups = {}
        for row in rows:
            pid = row["State"]["Pid"]
            path = Path(f"/proc/{pid}/cgroup")
            if path.exists():
                group = Path("/sys/fs/cgroup") / path.read_text().split("::")[-1].strip().lstrip(
                    "/"
                )
                groups[row["Config"]["Labels"]["com.docker.compose.service"]] = (pid, group)

        self.cgroups = groups

    def sample(self):
        result = {"time": time.time()}
        for name, (pid, path) in self.cgroups.items():
            try:
                cpu = int((path / "cpu.stat").read_text().split()[1])
                ticks = sum(map(int, Path(f"/proc/{pid}/stat").read_text().split()[13:15]))
                result[name] = {
                    "cpu_us": cpu,
                    "pid_ticks": ticks,
                    "memory": int((path / "memory.current").read_text()),
                    "io": (path / "io.stat").read_text(),
                }
            except OSError:
                continue
        for name, addr in self.metrics.items():
            try:
                with urlopen("http://" + addr + "/metrics", timeout=1) as response:
                    metrics = {}
                    for line in response.read().decode().splitlines():
                        if line.startswith("duro_"):
                            key, val = line.rsplit(" ", 1)
                            metrics[key] = float(val)
                    result.setdefault(name, {})["metrics"] = metrics
            except OSError:
                continue
        return result
