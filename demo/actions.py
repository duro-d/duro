"""Команды для объектов Duro и двух исполнителей локального стенда."""

from collections import deque
from http.client import HTTPException
import base64
import hashlib
import json
from pathlib import Path
import re
import secrets
import time

from stand import Stand
from execution.e2e.router import package
from routing.e2e.run import eventually, request


WORKERS = ("worker1", "worker2")
METHODS = {"quota": ["spend", "getRemaining"], "auction": ["bid", "close", "getSummary"],
           "compute": ["step", "getSummary"]}
TRANSIENT = ("UNAVAILABLE", "OVERLOADED")


class ApiError(RuntimeError):
    def __init__(self, status, message):
        super().__init__(message)
        self.status = status


def wait(attempt, seconds, message):
    try:
        return eventually(attempt, seconds)
    except AssertionError:
        raise ApiError(503, message) from None


def api(stand, operation, body, *, timeout=30):
    started = time.monotonic()
    retrying = False
    rid = body.get("request_id")

    def retry(reason):
        nonlocal retrying
        if not retrying:
            label = f" с тем же ID={rid}" if rid else ""
            print(f"{reason}. Повторяем {operation}{label} до {timeout} с.", flush=True)
            retrying = True

    def attempt():
        try:
            status, data = request(stand.url + operation, body, stand.token)
            reply = json.loads(data)
        except (OSError, HTTPException) as exc:
            if isinstance(getattr(exc, "reason", exc), ConnectionRefusedError):
                raise RuntimeError("Шлюз не принимает соединения. Выполните make up.") from None
            return retry("Нет ответа от шлюза")
        except ValueError:
            raise RuntimeError(f"{operation}. Шлюз вернул некорректный JSON") from None
        if not isinstance(reply, dict) or not reply:
            raise RuntimeError(f"{operation}. Шлюз вернул некорректный ответ.")
        if status == 200:
            if operation == "read" and not isinstance(reply.get("kv"), dict):
                raise RuntimeError("В ответе read нет состояния объекта.")
            if operation == "invoke":
                result = reply.get("result")
                if not isinstance(result, dict) or not result:
                    raise RuntimeError(f"Шлюз не вернул квитанцию для ID={rid}.")
                if body.get("method") == "step" and not {"steps", "samples", "estimate"} <= result.keys():
                    raise RuntimeError(f"Неполный результат шага для ID={rid}.")
            if operation == "describe" and (not isinstance(reply.get("type"), str)
                                            or not isinstance(reply.get("methods"), list)):
                raise RuntimeError("Шлюз не вернул тип и методы объекта.")
            return reply
        code = reply.get("code", "")
        if not isinstance(code, str):
            raise RuntimeError(f"{operation}. Шлюз вернул некорректный код ошибки.")
        if status == 503 and code in TRANSIENT:
            return retry(code)
        hint = {
            "NOT_FOUND": "Проверьте имя объекта и метод.",
            "REQUEST_ID_CONFLICT": "С этим ID уже отправили другой запрос.",
            "OBJECT_ALREADY_EXISTS": "Объект уже существует. Выберите другой OBJECT.",
            "DOMAIN_REJECTED": "Объект отклонил запрос.",
        }.get(code, "")
        if status == 422 and isinstance(reply.get("message", ""), str):
            reason = reply.get("message", "")
            hint = {
                "Invalid quota": "Лимит должен быть неотрицательным.",
                "Insufficient quota": "Сумма должна быть положительной и не превышать остаток.",
            }.get(reason, reason or hint)
        raise ApiError(status, f"{operation} HTTP {status} {code}. {hint}".strip())

    hint = f" Повторите с теми же параметрами и ID={rid}." if rid else ""
    reply = wait(attempt, timeout, f"{operation}. За {timeout} с стенд не подтвердил результат.{hint}")
    if retrying:
        print(f"{operation} OK через {time.monotonic() - started:.2f} с.")
    return reply


def number(options, name, default):
    try:
        value = int(options.get(name, default))
        if abs(value) <= 2**53 - 1:
            return value
    except ValueError:
        pass
    raise RuntimeError(f"Для {name} укажите целое число с модулем не больше 2⁵³ − 1")


def records(stand, service, tail=None):
    limit = ["--tail", str(tail)] if tail else []
    lines = stand.compose("logs", "--no-color", "--no-log-prefix", *limit, service)
    for line in lines.splitlines():
        if line.startswith("{"):
            try:
                yield json.loads(line)
            except json.JSONDecodeError:
                continue


def starts(stand, service):
    return [row["worker_id"] for row in records(stand, service)
            if row.get("operation") == "start" and row.get("worker_id")]


def logs(stand, obj, rid):
    workers = {key: name for name in WORKERS for key in starts(stand, name)}
    events = deque(maxlen=20)
    for row in records(stand, "router"):
        if row.get("object_id") != obj or (rid is not None and row.get("request_id") != rid):
            continue
        if "target" in row:
            op, key, code = "transfer", row["reason"], row["status"]
            route = f"{workers.get(row['source'], '?')} → {workers.get(row['target'], '?')}"
        elif "operation" in row:
            op, key, code = row["operation"], row.get("request_id", ""), row["code"]
            route = workers.get(row.get("worker_id"), "")
        else:
            continue
        if row.get("epoch"):
            route += f" epoch {row['epoch']}"
        event = op, key, code, route
        if code in TRANSIENT and events and events[-1][1] == event:
            events[-1][2] += 1
        else:
            events.append([row.get("time", "")[11:19], event, 1])
    if not events:
        print("В журнале шлюза нет подходящих событий.")
        return
    width = max(len(event[1]) for _, event, _ in events)
    for stamp, (op, key, code, route), count in events:
        if count > 1:
            code += f" ×{count}"
        print(f"{stamp}  {op:<8}  {key:<{width}}  {code:<19}  {route}".rstrip())


def worker_id(stand, service):
    # После make heal у процесса новый ID, а старые записи остаются в журнале.
    ids = starts(stand, service)
    if not ids:
        raise RuntimeError(f"Не нашли запуск {service} в журнале")
    return ids[-1]


def owner(stand, obj):
    # read идёт прямо в хранилище. Свежий invoke показывает, кто обслуживает объект.
    description = api(stand, "describe", {"object_id": obj})
    method = {"quota": "getRemaining", "auction": "getSummary", "compute": "getSummary"}.get(description["type"])
    if not method or method not in description["methods"]:
        raise RuntimeError("Не нашли метод для проверки владельца объекта")
    rid = "owner-" + secrets.token_hex(8)
    api(stand, "invoke", dict(object_id=obj, request_id=rid, method=method, argument=None))

    def lookup():
        return next((row for row in reversed(list(records(stand, "router")))
                     if row.get("operation") == "invoke" and row.get("object_id") == obj
                     and row.get("request_id") == rid and row.get("code") == "OK"
                     and row.get("worker_id") and row.get("epoch", 0) > 0), None)

    event = wait(lookup, 5, f"В журнале шлюза нет владельца для ID={rid}")
    for service in WORKERS:
        if worker_id(stand, service) == event["worker_id"]:
            print(f"OBJECT={obj}  владелец {service}  epoch {event['epoch']}  ID={rid}", flush=True)
            return service, event["epoch"]
    raise RuntimeError("Владелец из журнала шлюза не совпал с запущенными исполнителями")


def ready(stand, service):
    try:
        stand.compose("exec", "-T", service, "curl", "-fsS", "--max-time", "2",
                      "http://127.0.0.1:9200/readyz")
        return True
    except RuntimeError:
        return False


def heal(stand):
    stopped = stand.compose("ps", "--all", "--status", "exited", "--services").splitlines()
    targets = [name for name in WORKERS if name in stopped]
    if not targets:
        print("Нет остановленных исполнителей.")
        return []
    stand.compose("start", *targets)
    for service in targets:
        wait(lambda: ready(stand, service), 30, f"{service} не готов через 30 с после запуска")
        print(f"{service} снова готов.")
    return targets


def move(stand, obj, target, epoch):
    payload = json.dumps(dict(object_id=obj, target=worker_id(stand, target)))
    retrying = False

    def attempt():
        nonlocal retrying
        # Значение токена остаётся внутри контейнера. На 503 сохраняем ту же цель.
        headers = stand.compose(
            "exec", "-T", "router", "sh", "-ec",
            'wget -S -O /dev/null --header="Authorization: Bearer $DURO_CONTROLLER_TOKEN" '
            '--post-data="$1" http://127.0.0.1:8081/admin/move 2>&1 || true',
            "move", payload,
        )
        response = re.search(r"HTTP/[0-9.]+ (\d{3})", headers)
        if not response:
            raise RuntimeError("Контроллер не ответил на запрос переноса")
        if response[1] == "503":
            if not retrying:
                print("Ждём переноса до 30 с. Между переносами одного объекта нужна минута.", flush=True)
                retrying = True
            return False
        if response[1] != "204":
            raise RuntimeError(f"Контроллер ответил HTTP {response[1]} на запрос переноса")
        return True

    wait(attempt, 30, "Контроллер не подтвердил перенос за 30 с. Проверьте владельца через make owner.")
    current, generation = owner(stand, obj)
    if current != target or generation <= epoch:
        raise RuntimeError(f"Ожидали владельца {target} и epoch больше {epoch}")
    return current, generation


def run(stand: Stand, command: str, options: dict, *, expected_owner=None):
    obj = options.get("OBJECT", "a" if command in ("auction", "bid", "close") else "q")
    if command == "logs":
        return logs(stand, obj, options.get("ID"))
    if command == "heal":
        return heal(stand)
    if command in ("owner", "move", "kill"):
        service, epoch = owner(stand, obj)
        if command == "owner":
            return service, epoch
        if command == "kill" and expected_owner is not None and (service, epoch) != expected_owner:
            raise ApiError(409, f"Назначение изменилось. Сейчас владелец {service}, epoch {epoch}. "
                                "Проверьте владельца и подтвердите остановку заново.")
        other = "worker2" if service == "worker1" else "worker1"
        if not ready(stand, other):
            raise ApiError(409, f"{other} не готов. Проверьте стенд и запустите make heal.")
        if command == "move":
            return move(stand, obj, other, epoch)
        stand.compose("kill", service)
        print(f"Остановили {service}. Вернуть его можно через make heal.")
        return service

    if command != "read":
        write(stand, command, obj, options)
    current = api(stand, "read", {"object_id": obj})["kv"]
    print(f"read  OBJECT={obj}  {json.dumps(current, ensure_ascii=False)}")
    return current


def bundle(kind):
    source = Path(__file__).with_name("compute.js").read_bytes() if kind == "compute" else None
    return package(kind, METHODS[kind], source=source)


def register(stand, kind):
    code = bundle(kind)
    manifest = code["manifest"]
    source = base64.b64decode(code["bundle"], validate=True)
    if hashlib.sha256(source).hexdigest() != manifest["sha256"]:
        raise ApiError(409, "SHA-256 кода не совпадает с манифестом пакета.")
    registered = api(stand, "registerType", code)
    if any(registered.get(key) != manifest[key] for key in ("type", "version", "sha256")):
        raise ApiError(409, "Шлюз не подтвердил тип, версию или SHA-256 пакета.")
    return code


def write(stand, command, obj, options):
    # Квитанция относится к запросу. Следующий read может вернуть другое состояние.
    if command in ("create", "auction", "compute"):
        if command == "create":
            kind, data = "quota", {"limit": number(options, "LIMIT", 10)}
        elif command == "auction":
            kind, data = "auction", {"startPrice": number(options, "PRICE", 100)}
        else:
            kind, data = "compute", {}
        rid = options.get("ID", "init")
        print(f"OBJECT={obj}  {kind}  ID={rid}", flush=True)
        code = register(stand, kind)
        api(stand, "create", dict(object_id=obj, request_id=rid, type=kind, version="1", input=data))
        return code
    elif command in ("spend", "bid", "close"):
        data = None
        if command == "spend":
            data = {"amount": number(options, "AMOUNT", 3)}
        elif command == "bid":
            data = dict(bidder=options.get("BIDDER", "Ира"), amount=number(options, "AMOUNT", 120))
        rid = options.get("ID") or secrets.token_hex(8)
        print(f"OBJECT={obj}  {command}  ID={rid}", flush=True)
        reply = api(stand, "invoke", dict(object_id=obj, request_id=rid, method=command, argument=data))
        print(f"Квитанция ID={rid}  {json.dumps(reply['result'], ensure_ascii=False)}", flush=True)
        return reply["result"]
    else:
        raise RuntimeError(f"Неизвестная команда {command}")


def describe_code(stand, obj, code):
    # Показываем байты из registerType, даже если локальный файл уже изменился.
    manifest = code["manifest"]
    source = base64.b64decode(code["bundle"], validate=True)
    description = api(stand, "describe", {"object_id": obj})
    if (description.get("object_id") != obj
            or any(description.get(key) != manifest[key] for key in ("type", "version", "methods"))):
        raise ApiError(409, "Код объекта не совпадает с зарегистрированным пакетом.")
    return dict(kind=manifest["type"], source=source.decode(), sha256=manifest["sha256"],
                version=manifest["version"], methods=manifest["methods"])
