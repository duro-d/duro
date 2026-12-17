"""Локальный проект Compose для команд из demo/Makefile."""

import hashlib
import json
import os
from pathlib import Path
import re
import secrets
import subprocess
import sys
import threading

import logs

ROOT = Path(__file__).resolve().parents[1]
CONFIG = ROOT / "demo" / ".stand.json"
sys.path.insert(0, str(ROOT))
from routing.e2e.run import ports


def project_name(controller_token):
    # Копия настроек из другого дерева не должна управлять его контейнерами и томами.
    key = f"{ROOT}\0{controller_token}".encode()
    return "duro-demo-" + hashlib.sha256(key).hexdigest()[:16]


def new_config():
    source = os.getenv("IMAGES_FROM", "")
    if source and not re.fullmatch("[a-z0-9][a-z0-9_-]*", source):
        raise RuntimeError("Укажите в IMAGES_FROM имя локального проекта Compose.")
    controller = secrets.token_hex(24)
    config = dict(project=project_name(controller), images_from=source,
                  token=secrets.token_hex(24), controller_token=controller,
                  ports=[addr.split(":")[1] for addr in ports(3)])
    with os.fdopen(os.open(CONFIG, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600), "w") as file:
        json.dump(config, file, indent=2)
    return config


def load_config():
    try:
        config = json.loads(CONFIG.read_text(encoding="utf-8"))
        values = config["ports"]
        if (config["project"] == project_name(config["controller_token"])
                and all(re.fullmatch("[0-9a-f]{48}", config[key]) for key in ("token", "controller_token"))
                and re.fullmatch("([a-z0-9][a-z0-9_-]*)?", config["images_from"])
                and isinstance(values, list) and len(values) == len(set(values)) == 3
                and all(re.fullmatch("[1-9][0-9]{3,4}", p) and 1024 <= int(p) <= 65535 for p in values)):
            return config
    except FileNotFoundError:
        return None
    except (ValueError, KeyError, TypeError):
        pass
    raise RuntimeError(f"Проверьте {CONFIG}. Настройки повреждены или созданы в другом каталоге.")


def images(project):
    services = {name: dict(image=f"{project}-{name}", pull_policy="never")
                for name in ("router", "storage", "worker1", "worker2")}
    for name in ("pg1", "pg2", "pg3"):
        services[name] = dict(image=f"{project}-patroni:4.1.6-pg18", pull_policy="never")
    return json.dumps({"services": services})


class Stand:
    def __init__(self):
        self._config = load_config()
        self.logs = False

    @property
    def config(self):
        if self._config is None:
            raise RuntimeError("Сначала выполните make up.")
        return self._config

    @property
    def token(self):
        return self.config["token"]

    @property
    def policy(self):
        return "load" if self.logs else "hrw"

    @property
    def url(self):
        return f"http://127.0.0.1:{self.config['ports'][0]}/v1/"

    @property
    def grafana(self):
        return f"http://127.0.0.1:{self.config['ports'][2]}/d/duro-storage?from=now-5m&to=now&refresh=5s"

    @property
    def grafana_logs(self):
        return f"http://127.0.0.1:{self.config['ports'][2]}/d/duro-logs?from=now-15m&to=now&refresh=5s"

    def start_logs(self):
        address = self.compose("port", "loki", "3100").strip()
        if not re.fullmatch(r"127\.0\.0\.1:[0-9]+", address):
            raise RuntimeError("Не удалось определить локальный порт Loki.")
        threading.Thread(target=logs.collect, args=(self, address), daemon=True).start()

    def compose(self, *args):
        project = self.config["project"]
        source = self.config["images_from"]
        public, prom, grafana = self.config["ports"]
        cmd = ["docker", "compose", "-p", project, "-f", "compose.yaml"]
        if self.logs or args[0] in ("down", "ps"):
            cmd.extend(["-f", "demo/compose.logs.yaml"])
        if source:
            cmd.extend(["-f", "-"])
        env = {k: v for k, v in os.environ.items() if not k.startswith(("DURO_", "COMPOSE_"))}
        env.update(COMPOSE_DISABLE_ENV_FILE="1", DURO_PORT=public, DURO_PROMETHEUS_PORT=prom,
                   DURO_GRAFANA_PORT=grafana, DURO_TOKEN=self.token, DURO_STORAGE_LOG_LEVEL="debug",
                   DURO_CONTROLLER_TOKEN=self.config["controller_token"])
        if self.logs:
            env["DURO_POLICY"] = self.policy
        try:
            proc = subprocess.run([*cmd, *args], cwd=ROOT, env=env, text=True, capture_output=True,
                                  input=images(source) if source else None)
        except FileNotFoundError:
            raise RuntimeError("Установите Docker с плагином Compose.") from None
        if proc.returncode:
            lines = proc.stderr.strip().splitlines()
            if args[0] == "up" and "--build" in args:
                # Последняя строка BuildKit часто содержит только код возврата.
                lines = proc.stdout.strip().splitlines()[-8:] + lines[-16:]
            else:
                lines = lines[-1:]
            detail = "\n".join(lines) or "Нет ответа от Docker."
            for key in ("token", "controller_token"):
                detail = detail.replace(self.config[key], "***")
            raise RuntimeError(f"Compose {args[0]} ({project}). {detail[-4096:]}")
        return proc.stdout

    def up(self, logs=False):
        if self._config is None:
            self._config = new_config()
        elif not logs:
            # Повторный make up сохраняет дашборд работающего make web.
            logs = bool(self.compose("ps", "--all", "--quiet", "loki").strip())
        self.logs = logs
        project = self.config["project"]
        if os.getenv("IMAGES_FROM") and os.environ["IMAGES_FROM"] != self.config["images_from"]:
            print(f"IMAGES_FROM действует при первом запуске. Используем образы проекта "
                  f"{self.config['images_from'] or project}.", flush=True)
        services = json.loads(self.compose("config", "--format", "json"))["services"]
        if logs and f"-policy={self.policy}" not in services["router"]["command"]:
            raise RuntimeError("В конфигурации шлюза отсутствует политика load.")
        if any(port.get("host_ip") != "127.0.0.1"
               for service in services.values() for port in service.get("ports", [])):
            raise RuntimeError("Compose открыл бы порт за пределами 127.0.0.1.")
        flags = ["--no-build", "--pull", "never"]
        if logs:
            image = services.pop("loki")["image"]
            if subprocess.run(["docker", "image", "inspect", image], capture_output=True).returncode:
                print("Загружаем образ Loki для журналов в Grafana.", flush=True)
                try:
                    self.compose("pull", "loki")
                except RuntimeError as exc:
                    raise RuntimeError(f"Не удалось скачать Loki. Проверьте доступ к Docker Hub. {exc}") from None
        if not self.config["images_from"]:
            names = {service.get("image") or f"{project}-{name}" for name, service in services.items()}
            if subprocess.run(["docker", "image", "inspect", *sorted(names)], capture_output=True).returncode:
                print("Собираем образы из исходников Duro.", flush=True)
                flags = ["--build"]
        print(f"Запускаем {project}. Ждём готовности сервисов.", flush=True)
        self.compose("up", *flags, "--wait", "--wait-timeout", "240")
        self.status()

    def down(self):
        self.compose("down")
        print(f"Стенд {self.config['project']} остановлен. Данные остались в томах.")

    def reset(self):
        self.compose("down", "--volumes")
        self.up()

    def status(self):
        if self._config is None:
            print("Стенд ещё не создан. Выполните make up.")
            return
        print(f"Проект {self.config['project']}")
        print(f"Образы {self.config['images_from'] or 'из исходников Duro'}")
        table = self.compose("ps", "--all", "--format", "table {{.Service}}\t{{.Status}}").strip()
        print(table)
        _, prom, _ = self.config["ports"]
        print(f"API         {self.url}")
        print(f"Grafana     {self.grafana}")
        if self.logs or re.search(r"^loki\s", table, re.MULTILINE):
            print(f"Журналы     {self.grafana_logs}")
        print(f"Prometheus  http://127.0.0.1:{prom}/targets")
