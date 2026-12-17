"""Локальное демо Duro. Браузер управляет только объектами текущего сеанса."""

from collections import Counter
from datetime import datetime
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import math
import os
from pathlib import Path
import re
import secrets
import sys
import threading
import time
from urllib.parse import parse_qs
import webbrowser

import actions
from lab import Lab
from stand import Stand


FILES = {
    "/": ("index.html", "text/html; charset=utf-8"),
    "/lab": ("lab.html", "text/html; charset=utf-8"),
    "/lab.js": ("lab.js", "text/javascript"),
    "/lab.css": ("lab.css", "text/css"),
    "/app.js": ("app.js", "text/javascript"),
    "/diagram.js": ("diagram.js", "text/javascript"),
    "/style.css": ("style.css", "text/css"),
    "/mono.woff2": ("mono.woff2", "font/woff2"),
    "/mono-ru.woff2": ("mono-ru.woff2", "font/woff2"),
}
CREATE = ("create", "auction", "compute")
INVOKE = ("spend", "bid", "close")
CONTROL = ("move", "kill", "heal")
COMMON = CONTROL + ("owner", "read")
COMMANDS = {"quota": COMMON + ("create", "spend"), "auction": COMMON + ("auction", "bid", "close"),
            "compute": COMMON + ("compute", "run", "stop")}
ROUTER_TAIL = 512
LOG_LIMIT = 60


def validate(body):
    allowed = {"kind", "command", "amount", "bidder", "id", "object_id", "owner", "epoch"}
    if not isinstance(body, dict) or body.keys() - allowed:
        raise ValueError("Проверьте параметры команды.")
    kind, command = body.get("kind"), body.get("command")
    if not isinstance(kind, str) or command not in COMMANDS.get(kind, ()):
        raise ValueError("Проверьте тип объекта и команду.")
    if command not in CREATE:
        if not isinstance(body.get("object_id"), str) or not body["object_id"].strip():
            raise ValueError("Укажите идентификатор объекта.")
    elif "object_id" in body:
        raise ValueError("Для нового объекта сервер выберет идентификатор сам.")
    if command == "kill":
        if body.get("owner") not in actions.WORKERS or type(body.get("epoch")) is not int or body["epoch"] < 1:
            raise ValueError("Для остановки укажите владельца и его поколение.")
    elif "owner" in body or "epoch" in body:
        raise ValueError("Владелец и поколение нужны только для остановки.")
    amount = body.get("amount")
    if kind == "compute":
        if "bidder" in body or ("amount" in body and command != "run"):
            raise ValueError("Число шагов задают при запуске вычисления.")
        if command == "run":
            if not body.get("id") or not isinstance(body["id"], str) or len(body["id"]) > 124:
                raise ValueError("Укажите ID серии длиной до 124 символов.")
            if type(body.get("amount", 24)) is not int or not 1 <= body.get("amount", 24) <= 60:
                raise ValueError("Укажите целое число шагов от 1 до 60.")
    if command in ("create", "auction", "bid", "spend") or "amount" in body:
        if type(amount) is not int or abs(amount) > 2**53 - 1:
            raise ValueError("Укажите целое число с модулем не больше 2⁵³ − 1.")
    for key, limit in (("id", 128), ("bidder", 40)):
        if key in body or (key == "bidder" and command == "bid"):
            value = body.get(key)
            if not isinstance(value, str) or not value.strip() or len(value) > limit or not value.isprintable():
                raise ValueError(f"В поле {key} укажите от 1 до {limit} символов.")


def services(stand):
    lines = stand.compose("ps", "--all", "--format", "{{.Service}}\t{{.State}}\t{{.Health}}")
    result = {}
    for line in lines.splitlines():
        name, state, health = line.split("\t")
        result[name] = health if state == "running" and health else state
    return result


def router_events(rows, objects, workers):
    occurrences = Counter()
    for row in rows:
        obj = row.get("object_id")
        if obj not in objects:
            continue
        transfer = "target" in row
        operation = "transfer" if transfer else row.get("operation")
        code = row.get("status" if transfer else "code")
        if not operation or not code:
            continue
        event = dict(service="router", time=row.get("time"), operation=operation,
                     code=code, object_id=obj, request_id=row.get("request_id"),
                     epoch=row.get("epoch"), duration_ms=row.get("duration_ms"),
                     worker=workers.get(row.get("worker_id")), count=1)
        if transfer:
            event.update(source=workers.get(row.get("source")), target=workers.get(row["target"]),
                         reason=row.get("reason"))
        # У повторов может совпасть даже время. Номер различает их в одном окне.
        key = (event["time"], obj, operation, code, event["request_id"], event["epoch"], event["duration_ms"],
               row.get("worker_id"), row.get("source"), row.get("target"), row.get("transition_id"))
        occurrences[key] += 1
        yield (key, occurrences[key]), event


def log_time(event):
    # Шлюз пишет UTC. Суффикс +00:00 сохраняет порядок дробей секунды разной длины.
    return (event["time"] or "").replace("Z", "+00:00")


def grouped(events):
    result = []
    for event in sorted(events, key=log_time):
        if event["code"] in actions.TRANSIENT and result and all(
                result[-1].get(key) == event[key]
                for key in ("operation", "object_id", "request_id", "code", "worker", "epoch")):
            result[-1]["count"] += event["count"]
        else:
            result.append(dict(event))
    return result[-LOG_LIMIT:]


def event_time(value):
    # Go пишет время с точностью до наносекунд, Python 3.9 принимает микросекунды.
    stamp = re.sub(r"\.(\d+)", lambda m: "." + m[1][:6].ljust(6, "0"), value)
    return datetime.fromisoformat(stamp.replace("Z", "+00:00"))


def observe(obj, event):
    # read не проходит через исполнителя. Назначение подтверждают create, invoke и перенос.
    epoch = event.get("epoch")
    if event["code"] != "OK" or not epoch or epoch < (obj["epoch"] or 0):
        return
    if not obj["owner"] and obj["epoch"] == epoch:
        # После перезапуска исполнителя старое назначение уже недействительно.
        return
    worker = event.get("target") or event.get("worker")
    if worker:
        obj.update(owner=worker, epoch=epoch)
    if event["operation"] == "transfer" and event["time"]:
        obj["movable_at"] = event_time(event["time"]).timestamp() + 60


def move_wait(obj):
    return max(0, math.ceil(obj["movable_at"] - time.time()))


def elapsed(started):
    return round((time.monotonic() - started) * 1000)


def reply(status, message, rid=None, duration=0, object_id=None):
    return status, dict(ok=status == 200, message=message, id=rid, duration_ms=duration, object_id=object_id)


class Session:
    def __init__(self, stand):
        self.stand = stand
        self.lab = Lab(stand)
        self.objects = {}
        self.services = {}
        self.workers = {}
        self.restarted = set()
        self.logs = []
        self.log_window = {}
        self.log_prefix = []
        self.error = None
        self.pending = {}
        self.lock = threading.Lock()
        self.polling = threading.Lock()
        self.next_poll = 0

    def prepare(self):
        for body in (dict(kind="quota", command="create", amount=10),
                     dict(kind="quota", command="create", amount=20),
                     dict(kind="auction", command="auction", amount=100),
                     dict(kind="compute", command="compute")):
            status, result = self.action(body)
            if status != 200:
                raise RuntimeError(result["message"])

    def refresh(self):
        # Опрос не вызывает invoke. Контроллер сам пишет в журнал результат восстановления.
        current = services(self.stand)
        with self.lock:
            if not current or current.get("router") not in ("running", "healthy"):
                self.services = current
                self.restarted.update(actions.WORKERS)
                self.error = ("Шлюз недоступен. Проверьте make status." if current else
                              "Стенд остановлен. Выполните make up.")
                return
        rows = list(actions.records(self.stand, "router", tail=ROUTER_TAIL))
        with self.lock:
            restarted = self.restarted
            self.restarted = set()
            # Между опросами исполнитель мог перезапуститься из CLI и уже снова быть healthy.
            unknown = any(row.get("object_id") in self.objects
                          and (worker := row.get("target") or row.get("worker_id"))
                          and worker not in self.workers for row in rows)
        for name in actions.WORKERS:
            if name in current and (unknown or name in restarted or current[name] != self.services.get(name)):
                for row in actions.records(self.stand, name, tail=128):
                    if row.get("worker_id"):
                        self.workers[row["worker_id"]] = name
        with self.lock:
            self.services = current
            self.update_logs(rows)
            self.error = None

    def update_logs(self, rows):
        # Сначала объединяем пересекающиеся окна, иначе повторы на границе посчитаются дважды.
        current = dict(router_events(rows, self.objects, self.workers))
        fresh = [event for key, event in current.items() if self.log_window.get(key) != event]
        if not fresh:
            return
        for event in sorted(fresh, key=log_time):
            observe(self.objects[event["object_id"]], event)
        # Пока запись может прийти с опозданием и разделить группу 503, храним отдельные попытки.
        # За пределами окна достаточно уже сгруппированных строк.
        merged = [(key, e) for key, e in self.log_window.items() if key not in current]
        merged.extend(current.items())
        if len(merged) > ROUTER_TAIL:
            older = [e for _, e in merged[:-ROUTER_TAIL]]
            self.log_prefix = grouped(self.log_prefix + older)
        self.log_window = dict(merged[-ROUTER_TAIL:])
        self.logs = grouped(self.log_prefix + list(self.log_window.values()))

    def state(self):
        if self.polling.acquire(blocking=False):
            try:
                if time.monotonic() >= self.next_poll:
                    self.next_poll = time.monotonic() + 0.75
                    self.refresh()
            except (RuntimeError, ValueError, OSError):
                with self.lock:
                    self.services = {}
                    self.error = "Не удалось обновить состояние стенда. Проверьте make status."
            finally:
                self.polling.release()
        with self.lock:
            items = [dict(id=obj["id"], kind=obj["kind"], kv=obj["kv"], initial=obj["initial"],
                          owner=obj["owner"], epoch=obj["epoch"], receipt=obj["receipt"],
                          history=list(obj["history"]), move_wait=move_wait(obj), last_run=obj.get("last_run"))
                     for obj in self.objects.values()]
            return dict(items=items, services=self.services, logs=[] if self.error else self.logs,
                        pending=[dict(p) for p in self.pending.values()], policy=self.stand.policy,
                        grafana=self.stand.grafana, grafana_logs=self.stand.grafana_logs, error=self.error)

    def code(self, query):
        try:
            params = parse_qs(query, keep_blank_values=True, strict_parsing=True, errors="strict", max_num_fields=1)
            name = params["object_id"][0]
            if not name.strip():
                raise ValueError
        except (KeyError, ValueError):
            return reply(400, "Укажите идентификатор объекта.")
        with self.lock:
            obj = self.objects.get(name)
        if obj is None:
            return reply(404, "В этом сеансе нет такого объекта.")
        try:
            return 200, actions.describe_code(self.stand, name, obj["code"])
        except actions.ApiError as exc:
            return reply(exc.status, str(exc))
        except (RuntimeError, ValueError, OSError):
            return reply(503, "Не удалось проверить код объекта. Проверьте make status.")

    def trace(self, query):
        try:
            params = parse_qs(query, keep_blank_values=True, strict_parsing=True, errors="strict", max_num_fields=2)
            obj, rid = params["object_id"][0], params["id"][0]
            if not obj.strip() or not rid.strip() or len(rid) > 128 or not rid.isprintable():
                raise ValueError
        except (KeyError, ValueError):
            return reply(400, "Укажите объект и ID запроса.")
        with self.lock:
            if obj not in self.objects:
                return reply(409, "В этом сеансе нет такого объекта.")
        result = []
        try:
            for service in (*actions.WORKERS, "storage"):
                storage = service == "storage"
                for row in actions.records(self.stand, service, tail=4096 if storage else 512):
                    if row.get("object_id") != obj or row.get("request_id") != rid:
                        continue
                    result.append(dict(
                        service=service, epoch=row["epoch"], time=row["time" if storage else "timestamp"],
                        operation=row["rpc" if storage else "operation"], code=row["outcome" if storage else "result"],
                        duration_ms=row["duration"] / 1_000_000 if storage else row["duration_ms"],
                    ))
            result.sort(key=lambda event: event_time(event["time"]))
        except (RuntimeError, ValueError, OSError, TypeError, KeyError):
            return reply(503, "Не удалось прочитать журналы исполнителей и хранилища. Проверьте make status.")
        return 200, dict(events=result)

    def action(self, body):
        try:
            validate(body)
        except ValueError as exc:
            return reply(400, str(exc))
        command, kind = body["command"], body["kind"]
        rid = body.get("id")
        if not rid and command in CREATE + INVOKE:
            rid = secrets.token_hex(8)
        name = kind[0] + "-" + secrets.token_hex(6) if command in CREATE else body["object_id"]
        with self.lock:
            obj = self.objects.get(name)
            if command in CREATE and obj is None:
                obj = dict(id=name, kind=kind, kv=None, initial=body.get("amount", 0), receipt=None, history=[],
                           owner=None, epoch=None, movable_at=0)
            elif command in CREATE or obj is None or obj["kind"] != kind:
                return reply(409, "Проверьте объект и его тип в текущем сеансе.", rid, object_id=name)
            if command == "stop":
                task = self.pending.get(name)
                if not task or task["command"] != "run" or task["done"] == task["total"]:
                    return reply(409, "Нет активного вычисления.", object_id=name)
                if rid is not None and task["id"] != rid:
                    return reply(409, "Уже запущена другая серия. Проверьте её ID перед остановкой.",
                                 rid, object_id=name)
                task["stopping"] = True
                return reply(200, "Остановим вычисление после текущего шага.", task["id"], object_id=name)
            if name in self.pending:
                return reply(409, "Дождитесь завершения команды для этого объекта.", rid, object_id=name)
            if command in CONTROL and any(p["command"] in CONTROL for p in self.pending.values()):
                return reply(409, "Дождитесь завершения операции с исполнителями.", rid, object_id=name)
            task = dict(command=command, kind=kind, id=rid, object_id=name)
            if command == "run":
                task.update(done=0, total=body.get("amount", 24), stopping=False)
            self.pending[name] = task
        started = time.monotonic()
        status = 500
        try:
            message = self.execute(task, obj, body, started)
            status = 200
        except actions.ApiError as exc:
            status, message = exc.status, str(exc)
        except (RuntimeError, OSError):
            status, message = 503, "Стенд не подтвердил команду. Проверьте make status."
        finally:
            with self.lock:
                if command == "run":
                    stopped = task["stopping"] and task["done"] < task["total"]
                    obj["last_run"] = dict(id=rid, done=task["done"], total=task["total"], ok=status == 200,
                                           stopped=stopped)
                self.next_poll = 0
                del self.pending[name]
        status, response = reply(status, message, rid, elapsed(started), name)
        if command == "run":
            response.update(done=task["done"], total=task["total"], stopped=stopped)
        return status, response

    def compute(self, obj, task):
        for index in range(1, task["total"] + 1):
            with self.lock:
                if task["stopping"]:
                    return f"Вычисление остановлено. Выполнено шагов {task['done']} из {task['total']}."
            # Повтор после 503 использует исходный ID шага, включая смену владельца.
            request = dict(object_id=obj["id"], request_id=f"{task['id']}-{index:02}",
                           method="step", argument={"ms": 300})
            started = time.monotonic()
            result = actions.api(self.stand, "invoke", request)["result"]
            with self.lock:
                task["done"] = index
                obj["receipt"] = dict(id=request["request_id"], command="step", amount=None, bidder=None,
                                      result=result, duration_ms=elapsed(started))
                # Старая квитанция при повторе всей серии не должна откатывать счётчик.
                if obj["kv"] is None or result["steps"] >= obj["kv"]["steps"]:
                    obj["kv"] = result
        return f"Вычисление завершено. Выполнено шагов {task['done']}."

    def execute(self, task, obj, body, started):
        command, rid = task["command"], task["id"]
        if command == "heal":
            with self.lock:
                previous = {key: item["epoch"] for key, item in self.objects.items()}
            targets = actions.run(self.stand, command, {})
            if not targets:
                return "Нет остановленных исполнителей."
            with self.lock:
                self.restarted.update(targets)
                for key, epoch in previous.items():
                    item = self.objects[key]
                    if item["owner"] in targets and item["epoch"] == epoch:
                        item["owner"] = None
            return f"Запустили {', '.join(targets)}."
        options = dict(OBJECT=obj["id"])
        if command == "move" and move_wait(obj):
            raise actions.ApiError(409, f"Следующий перенос возможен через {move_wait(obj)} с.")
        if command in ("move", "owner"):
            worker, epoch = actions.run(self.stand, command, options)
            with self.lock:
                if epoch >= (obj["epoch"] or 0):
                    obj.update(owner=worker, epoch=epoch)
            return f"Владелец {worker}, epoch {epoch}."
        if command == "kill":
            worker = actions.run(self.stand, command, options, expected_owner=(body["owner"], body["epoch"]))
            return f"Остановили {worker}. Контроллер назначит владельца."
        message = "Прочитали состояние из хранилища."
        if command == "run":
            message = self.compute(obj, task)
        if command in CREATE + INVOKE:
            key = {"create": "LIMIT", "auction": "PRICE"}.get(command, "AMOUNT")
            args = {key: body.get("amount"), "BIDDER": body.get("bidder"), "ID": rid}
            result = actions.write(self.stand, command, obj["id"], args)
            with self.lock:
                if command in CREATE:
                    obj["code"] = result
                    self.objects[obj["id"]] = obj
                    message = {"quota": "Создали квоту.", "auction": "Открыли аукцион.",
                               "compute": "Создали объект для вычисления π."}[obj["kind"]]
                else:
                    receipt = dict(id=rid, command=command, amount=body.get("amount") if command != "close" else None,
                                   bidder=body.get("bidder") if command == "bid" else None,
                                   result=result, duration_ms=elapsed(started))
                    obj["receipt"] = receipt
                    if any(item["id"] == rid for item in obj["history"]):
                        message = "Шлюз вернул сохранённую квитанцию."
                    else:
                        obj["history"].append(receipt)
                        message = {"bid": "Ставка принята.", "close": "Аукцион закрыт.",
                                   "spend": "Списание подтверждено."}[command]
        try:
            kv = actions.run(self.stand, "read", options)
        except (RuntimeError, OSError):
            if command == "read":
                raise
            if command != "run":
                with self.lock:
                    obj["kv"] = None
            return message + " Состояние прочитать не удалось. Повторите чтение."
        with self.lock:
            obj["kv"] = kv
        return message


class Handler(BaseHTTPRequestHandler):
    timeout = 5

    def log_message(self, *args):
        pass

    def send(self, status, data, mime="application/json; charset=utf-8"):
        if not isinstance(data, bytes):
            data = json.dumps(data).encode()
        self.send_response(status)
        self.send_header("Content-Type", mime)
        self.send_header("Content-Length", str(len(data)))
        self.send_header("Cache-Control", "no-store")
        self.send_header("X-Content-Type-Options", "nosniff")
        self.send_header("X-Frame-Options", "DENY")
        self.send_header("Content-Security-Policy", "frame-ancestors 'none'")
        self.end_headers()
        self.wfile.write(data)

    def local(self):
        host = f"127.0.0.1:{self.server.server_port}"
        origins = self.headers.get_all("Origin", [])
        return self.headers.get_all("Host") == [host] and (
            origins == ["http://" + host] or (self.command == "GET" and not origins))

    def do_GET(self):
        if not self.local():
            return self.send(*reply(403, "Откройте демо по адресу из терминала."))
        if self.path == "/api/state":
            return self.send(200, self.server.session.state())
        if self.path == "/api/lab":
            return self.send(200, self.server.session.lab.state())
        path, _, query = self.path.partition("?")
        if path == "/api/trace":
            return self.send(*self.server.session.trace(query))
        if path == "/api/code":
            return self.send(*self.server.session.code(query))
        if self.path in FILES:
            name, mime = FILES[self.path]
            path = Path(__file__).with_name("web") / name
            if path.is_file():
                return self.send(200, path.read_bytes(), mime)
        self.send(*reply(404, "Страница не найдена."))

    def do_POST(self):
        if not self.local() or self.headers.get_all("X-Duro-Demo") != ["1"]:
            return self.send(*reply(403, "Команду можно отправить только со страницы демо."))
        if self.path not in ("/api/action", "/api/lab"):
            return self.send(*reply(404, "Страница не найдена."))
        if self.headers.get_content_type() != "application/json":
            return self.send(*reply(415, "Ожидается JSON."))
        sizes = self.headers.get_all("Content-Length", [])
        if "Transfer-Encoding" in self.headers or len(sizes) != 1 or not re.fullmatch("[0-9]{1,9}", sizes[0]):
            return self.send(*reply(400, "Проверьте длину запроса."))
        size = int(sizes[0])
        if size > 4096:
            return self.send(*reply(413, "Максимальный размер запроса 4096 байт."))
        try:
            payload = self.rfile.read(size)
            if len(payload) != size:
                return self.send(*reply(400, "Тело запроса получено не полностью."))
            body = json.loads(payload.decode())
        except (ValueError, RecursionError):
            return self.send(*reply(400, "Проверьте формат JSON."))
        if self.path == "/api/lab":
            return self.send(*self.server.session.lab.action(body))
        self.send(*self.server.session.action(body))


def main():
    stand = Stand()
    stand.up(logs=True)
    stand.start_logs()
    session = Session(stand)
    session.prepare()
    with ThreadingHTTPServer(("127.0.0.1", 0), Handler) as server:
        server.session = session
        url = f"http://127.0.0.1:{server.server_port}/"
        print(f"Демо {url}\nCtrl+C закроет веб-сервер. Стенд продолжит работу.", flush=True)
        if os.getenv("NO_OPEN") != "1":
            webbrowser.open(url)
        server.serve_forever()


if __name__ == "__main__":
    try:
        main()
    except KeyboardInterrupt:
        print()
    except (ValueError, RuntimeError, OSError) as exc:
        sys.exit(f"Ошибка. {exc}")
