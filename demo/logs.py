"""Журналы локального проекта Compose для дашборда Duro."""

import calendar
from http.client import HTTPConnection, HTTPException
import json
import re
import time
from urllib.parse import urlencode

SERVICES = ("router", "worker1", "worker2", "storage")
TAIL = 256
BURST_TAIL = 8192
OPERATIONS = {
    "start", "stop", "create", "invoke", "describe", "read", "registerType",
    "transfer", "drain", "activate", "validate", "commit", "resolve",
}
RPC = {
    "RegisterType", "ReserveCreate", "AbandonCreate", "ReadObject", "LookupOperation",
    "LoadExecution", "CommitExecution", "ResolveCommit", "BeginTransfer", "FenceTransfer", "FinishTransfer",
}


def line(service, row):
    if not isinstance(row, dict):
        return
    if service == "storage":
        op = row.get("rpc")
        status = row.get("outcome")
        if op not in RPC:
            return
    elif service == "router" and row.get("target"):
        op, status = "transfer", row.get("status")
    else:
        op = row.get("operation")
        status = row.get("code") if service == "router" else row.get("result")
        if op not in OPERATIONS:
            return
    fields = [service, op]
    if isinstance(status, str) and re.fullmatch(r"[a-zA-Z0-9_]{1,64}", status):
        fields.append(status)
    if service == "router" and op == "transfer" and row.get("reason") in (
            "plan-load", "plan-manual", "plan-hrw", "recover"):
        fields.append("reason=" + row["reason"])
    for key in ("object_id", "request_id", "worker_id", "epoch", "source", "target",
                "source_worker_id", "target_worker_id", "phase", "transition_id"):
        value = row.get(key)
        if value and isinstance(value, (str, int)) and len(str(value)) <= 128 and str(value).isprintable():
            fields.append(f"{key}={value}")
    duration = row.get("duration_ms")
    if service == "storage" and isinstance(row.get("duration"), int):
        duration = row["duration"] / 1e6
    if isinstance(duration, (int, float)):
        fields.append(f"duration_ms={round(duration, 3)}")
    return " ".join(fields)


def loki(address, path, body=None):
    conn = HTTPConnection(address, timeout=3)
    try:
        data = json.dumps(body).encode() if body else None
        conn.request("POST" if body else "GET", "/loki/api/v1/" + path, data, {"Content-Type": "application/json"})
        response = conn.getresponse()
        if not 200 <= response.status < 300:
            raise RuntimeError(f"Loki HTTP {response.status}")
        return response.read()
    finally:
        conn.close()


def latest(address, service):
    params = urlencode(dict(query=f'{{service_name="{service}"}}', limit=1, direction="backward", since="15m"))
    streams = json.loads(loki(address, "query_range?" + params))["data"]["result"]
    return int(streams[0]["values"][0][0]) if streams else 0


def read_logs(stand, cursor, services, tail):
    # Считаем все новые строки Docker, включая служебные RPC и строки без JSON.
    start = min(cursor[name] for name in services) // 10**9
    since = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(start)) if start > time.time() - 900 else "15m"
    output = stand.compose("logs", "--no-color", "--timestamps", "--since", since, "--tail", str(tail), *services)
    batch = {name: [] for name in services}
    for raw in output.splitlines():
        name, _, data = raw.partition("|")
        service = name.strip().rsplit("-", 1)[0].split("-")[-1]
        if service not in batch:
            continue
        stamp, _, message = data.strip().partition(" ")
        try:
            seconds, _, ns = stamp.removesuffix("Z").partition(".")
            timestamp = calendar.timegm(time.strptime(seconds, "%Y-%m-%dT%H:%M:%S")) * 10**9 + int(ns.ljust(9, "0"))
        except (ValueError, TypeError, OverflowError):
            continue
        if timestamp > cursor[service]:
            batch[service].append((timestamp, message))
    return batch


def publish(stand, address, cursor):
    batch = read_logs(stand, cursor, SERVICES, TAIL)
    full = [name for name, rows in batch.items() if len(rows) >= TAIL]
    if full:
        for name, rows in read_logs(stand, cursor, full, BURST_TAIL).items():
            batch[name].extend(rows)

    streams = []
    latest_seen = {}
    for service, rows in batch.items():
        values = []
        for timestamp, message in sorted(set(rows)):
            latest_seen[service] = timestamp
            try:
                text = line(service, json.loads(message))
            except (ValueError, TypeError, OverflowError):
                continue
            if text:
                values.append([str(timestamp), text])
        if values:
            streams.append({"stream": {"service_name": service}, "values": values})
    if streams:
        loki(address, "push", {"streams": streams})
    # После ошибки отправки повторим чтение. В тишине старый хвост не расширится снова.
    cursor.update(latest_seen)


def collect(stand, address):
    cursor = {}
    # Compose сообщает о запуске контейнера до готовности API Loki.
    warn_after = time.monotonic() + 30
    while True:
        try:
            for name in SERVICES:
                if name not in cursor:
                    cursor[name] = latest(address, name)
            publish(stand, address, cursor)
            warn_after = time.monotonic() + 30
        except (OSError, RuntimeError, HTTPException, ValueError, KeyError, IndexError):
            if time.monotonic() >= warn_after:
                print("Журналы пока недоступны. Проверим соединение с Loki ещё раз.", flush=True)
                warn_after = float("inf")
        time.sleep(2)
