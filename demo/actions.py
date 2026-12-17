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
from urllib.error import HTTPError
from urllib.request import Request

from stand import Stand
from execution.e2e.router import package
from routing.e2e.run import HTTP, eventually, request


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


def api(stand, operation, body, *, timeout=30, raw_json=None):
    started = time.monotonic()
    retrying = False
    rid = body.get("request_id")
    if raw_json is not None:
        # Duro сравнивает числа без округления. Вставляем проверенный JSON как есть.
        key = "input" if operation == "create" else "argument"
        data = json.dumps(body, ensure_ascii=False, separators=(",", ":"))[:-1] + f',"{key}":' + raw_json + "}"
        post = Request(stand.url + operation, data=data.encode(), headers={"Content-Type": "application/json"})
        post.add_unredirected_header("Authorization", "Bearer " + stand.token)

    def retry(reason):
        nonlocal retrying
        if not retrying:
            label = f" с тем же ID={rid}" if rid else ""
            print(f"{reason}. Повторяем {operation}{label} до {timeout} с.", flush=True)
            retrying = True

    def attempt():
        try:
            if raw_json is None:
                status, data = request(stand.url + operation, body, stand.token)
            else:
                try:
                    response = HTTP.open(post, timeout=5)
                except HTTPError as exc:
                    response = exc
                with response:
                    status, data = response.status, response.read().decode()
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
                # Для пользовательского метода разрешён любой результат JSON, включая null.
                if "result" not in reply or (raw_json is None and (not isinstance(result, dict) or not result)):
                    raise RuntimeError(f"Шлюз не вернул квитанцию для ID={rid}.")
                if (raw_json is None and body.get("method") == "step"
                        and not {"steps", "samples", "estimate"} <= result.keys()):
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
            "CODE_VERSION_CONFLICT": "Для этого TYPE и VERSION уже зарегистрирован другой пакет. Измените VERSION.",
            "DOMAIN_REJECTED": "Объект отклонил запрос.",
        }.get(code, "")
        if code == "NOT_FOUND" and operation == "create":
            hint = "Проверьте TYPE и VERSION. Сначала зарегистрируйте эту версию через make register."
        if code == "INTERNAL_ERROR" and raw_json is not None and operation in ("create", "invoke"):
            hint = "Проверьте, нет ли исключения в JavaScript и можно ли представить результат в JSON."
        if operation == "registerType" and code == "INVALID_ARGUMENT":
            hint = "Проверьте модуль и METHODS. Нужны экспорты init и methods с указанными методами."
        if operation == "registerType" and code == "LIMIT_EXCEEDED":
            hint = "Код и манифест вместе должны занимать не больше 1 МиБ."
        if status == 422 and isinstance(reply.get("message", ""), str):
            reason = reply.get("message", "")
            translations = {
                "Invalid quota": "Лимит должен быть неотрицательным.",
                "Insufficient quota": "Сумма должна быть положительной и не превышать остаток.",
            }
            hint = (reason if raw_json is not None else translations.get(reason, reason)) or hint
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


def argument_file(name, path):
    limit = 1 << 20 if name == "FILE" else 64 << 10
    with Path(path).open("rb") as stream:
        data = stream.read(limit + 1)
    if len(data) > limit:
        size = "1 МиБ" if name == "FILE" else "64 КиБ"
        raise ValueError(f"Файл для {name} превышает {size}.")
    return data


def json_argument(name, value):
    def unique_keys(pairs):
        obj = dict(pairs)
        if len(obj) != len(pairs):
            raise ValueError(f"В {name} повторяются ключи JSON.")
        return obj

    def reject_constant(token):
        raise ValueError(f"В {name} недопустимо значение {token}.")

    try:
        if value.startswith("@"):
            if not value[1:]:
                raise ValueError(f"После @ в {name} укажите путь к файлу.")
            value = argument_file(name, value[1:]).decode()
        parsed = json.loads(value, object_pairs_hook=unique_keys, parse_constant=reject_constant,
                            parse_float=str, parse_int=str)
        # json.loads принимает одиночные суррогаты UTF-16 в строках и ключах.
        json.dumps(parsed, ensure_ascii=False).encode()
    except json.JSONDecodeError as exc:
        raise ValueError(f"Проверьте JSON в {name}, строка {exc.lineno}, столбец {exc.colno}.") from None
    except UnicodeError:
        raise ValueError(f"В {name} нужен JSON в UTF-8 без одиночных суррогатов.") from None
    except RecursionError:
        raise ValueError(f"Слишком глубокая вложенность JSON в {name}.") from None
    return value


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


def owner(stand, obj, *, verify_type=False):
    # read идёт прямо в хранилище. Свежий invoke показывает, кто обслуживает объект.
    description = api(stand, "describe", {"object_id": obj})
    if verify_type:
        kind = description["type"]
        if description.get("version") != "1" or description["methods"] != METHODS.get(kind):
            raise RuntimeError("owner, move и kill доступны только встроенным объектам версии 1.")
        # describe не возвращает SHA-256. Конфликт при повторной регистрации исключает
        # вызов чужого метода под тем же именем и версией.
        register(stand, kind)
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


def run(stand: Stand, command: str, options: dict, *, expected_owner=None, verify_type=False):
    obj = options.get("OBJECT", "a" if command in ("auction", "bid", "close") else "q")
    if command == "register":
        methods = [method.strip() for method in options["METHODS"].split(",")]
        if not all(methods) or len(methods) != len(set(methods)):
            raise ValueError("В METHODS укажите через запятую непустые имена методов без повторов.")
        source = argument_file("FILE", options["FILE"])
        try:
            if not source.decode().strip():
                raise ValueError("В FILE укажите непустой модуль JavaScript.")
        except UnicodeDecodeError:
            raise ValueError("Сохраните модуль JavaScript в FILE в кодировке UTF-8.") from None
        code = package(options["TYPE"], methods, source=source)
        manifest = code["manifest"]
        manifest["version"] = options.get("VERSION", "1")
        register_package(stand, code)
        print(f"TYPE={manifest['type']}  VERSION={manifest['version']}  SHA-256={manifest['sha256']}")
        return manifest
    if command == "describe":
        description = api(stand, "describe", {"object_id": obj})
        print(json.dumps(description, ensure_ascii=False))
        return description
    if command == "create" and "TYPE" in options:
        data = json_argument("INPUT", options.get("INPUT", "{}"))
        rid = options.get("ID", "init")
        body = dict(object_id=obj, request_id=rid, type=options["TYPE"], version=options.get("VERSION", "1"))
        print(f"OBJECT={obj}  TYPE={body['type']}  VERSION={body['version']}  ID={rid}", flush=True)
        result = api(stand, "create", body, raw_json=data)
        if result.get("object_id") != obj:
            raise RuntimeError(f"Шлюз не подтвердил создание OBJECT={obj} с ID={rid}.")
        print(json.dumps(result, ensure_ascii=False))
        return result
    if command == "invoke":
        data = json_argument("ARG", options.get("ARG", "null"))
        rid = options.get("ID") or secrets.token_hex(8)
        body = dict(object_id=obj, request_id=rid, method=options["METHOD"])
        print(f"OBJECT={obj}  METHOD={body['method']}  ID={rid}", flush=True)
        result = api(stand, "invoke", body, raw_json=data)["result"]
        print(f"Квитанция ID={rid}  {json.dumps(result, ensure_ascii=False)}")
        return result
    if command == "logs":
        return logs(stand, obj, options.get("ID"))
    if command == "heal":
        return heal(stand)
    if command in ("owner", "move", "kill"):
        service, epoch = owner(stand, obj, verify_type=True) if verify_type else owner(stand, obj)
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
    return register_package(stand, bundle(kind))


def register_package(stand, code):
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
