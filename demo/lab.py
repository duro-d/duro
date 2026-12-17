"""Нагрузка на независимые объекты для проверки политики load."""

import copy
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime
from http.client import HTTPException, HTTPConnection
import json
import re
import secrets
import threading
import time
from urllib.parse import urlencode

import actions

COUNT = 500
CREATE_PARALLELISM = 8
CREATE_BATCH = 50
ACTIVE = ("preparing", "running", "stopping")


def empty_metrics():
    return {name: dict(busy=None, running=None, waiting=None, sampled_at=None) for name in actions.WORKERS}


def metrics(stand):
    # Короткий диапазон возвращает время сбора, а не время вычисления запроса.
    query = '{__name__=~"duro_worker_busy_fraction|duro_worker_current|duro_routing_is_controller"}[5s]'
    conn = HTTPConnection("127.0.0.1", int(stand.config["ports"][1]), timeout=1)
    try:
        conn.request("GET", "/api/v1/query?" + urlencode({"query": query}))
        response = conn.getresponse()
        if response.status != 200:
            return empty_metrics(), None
        result = json.loads(response.read())["data"]["result"]
        workers = empty_metrics()
        policy, elected = None, 0
        for series in result:
            labels = series["metric"]
            if not series.get("values"):
                continue
            stamp, value = series["values"][-1]
            value = float(value)
            if labels["__name__"] == "duro_routing_is_controller" and value == 1 and stamp > elected:
                policy, elected = labels["policy"], stamp
            worker = workers.get(labels["instance"].split(":")[0])
            if not worker:
                continue
            if labels["__name__"] == "duro_worker_busy_fraction" and 0 <= value <= 1:
                worker.update(busy=value, sampled_at=stamp)
            if labels.get("kind") in ("running", "waiting") and value.is_integer() and value >= 0:
                worker[labels["kind"]] = int(value)
        return workers, policy
    except (HTTPException, OSError, ValueError, KeyError, TypeError, IndexError):
        return empty_metrics(), None
    finally:
        conn.close()


def snapshot(hot=6, seconds=18, count=COUNT):
    return dict(phase="idle", run=None, elapsed=0, seconds=seconds, hot=hot, count=count,
                source=None, objects=[], workers=empty_metrics(), samples=[], moves=[],
                calls=0, errors=0, message="")


def stamp(value):
    value = re.sub(r"\.(\d+)", lambda m: "." + m[1][:6].ljust(6, "0"), value)
    return datetime.fromisoformat(value.replace("Z", "+00:00")).timestamp()


class History:
    """Сопоставляем поколения владельцев с процессами, включая завершённые."""

    def __init__(self):
        self.names = {}
        self.current = {}
        self.owners = {}
        self.moves = {}
        self.started = None

    def refresh(self, stand, ids, tail=512):
        rows = [r for r in actions.records(stand, "router", tail=tail) if r.get("object_id") in ids]
        seen = {r[k] for r in rows for k in ("worker_id", "source", "target") if r.get(k)}
        if not self.current or seen - self.names.keys():
            for name in actions.WORKERS:
                # Исполнитель пишет собственный ID и при старте, и при обработке вызовов.
                for event in actions.records(stand, name, tail=512):
                    worker = event.get("worker_id")
                    if not worker:
                        continue
                    self.names[worker] = name
                    self.current[name] = worker
        return rows

    def observe(self, data, rows):
        objects = {o["id"]: o for o in data["objects"]}
        for row in rows:
            obj = objects.get(row.get("object_id"))
            epoch = row.get("epoch")
            if not obj or not epoch:
                continue
            transfer = bool(row.get("target"))
            worker = row.get("target") if transfer else row.get("worker_id")
            if transfer:
                if row.get("status") != "OK" or not row.get("time"):
                    continue
                key = obj["id"], epoch, worker
                if key not in self.moves:
                    at = stamp(row["time"])
                    elapsed = at - self.started if self.started else 0
                    move = dict(id=obj["id"], time=round(max(0, elapsed), 2), reason=row.get("reason"),
                                epoch=epoch, confirmed=False)
                    self.moves[key] = at, move
                    data["moves"].append(move)
                # Журнал шлюза иногда опережает первую запись нового процесса.
                self.moves[key][1].update(source=self.names.get(row.get("source")), target=self.names.get(worker))
            elif worker and row.get("code") == "OK" and row.get("operation") in ("create", "invoke"):
                at, move = self.moves.get((obj["id"], epoch, worker), (None, None))
                if (move and not move["confirmed"] and row["operation"] == "invoke"
                        and row.get("request_id") and row.get("time") and stamp(row["time"]) >= at):
                    move.update(confirmed=True, request_id=row["request_id"], target=self.names.get(worker))
            else:
                continue
            if epoch > obj["epoch"] or transfer and epoch == obj["epoch"]:
                self.owners[obj["id"]] = worker
                obj["epoch"] = epoch
        # Даже после ротации журнала новый процесс не наследует назначения старого.
        for oid, obj in objects.items():
            worker = self.owners.get(oid)
            name = self.names.get(worker)
            obj["worker"] = name if self.current.get(name) == worker else None


class Lab:
    def __init__(self, stand):
        self.stand = stand
        self.lock = threading.Lock()
        self.stop = threading.Event()
        self.data = snapshot()
        self.started = None
        self.log_error = False

    def _elapsed(self):
        if self.started is None:
            return self.data["elapsed"]
        return round(min(self.data["seconds"], time.monotonic() - self.started), 2)

    def state(self):
        with self.lock:
            data = copy.deepcopy(self.data)
            data["elapsed"] = self._elapsed()
        data.setdefault("policy", self.stand.policy)
        return dict(data, grafana=self.stand.grafana, grafana_logs=self.stand.grafana_logs)

    def action(self, body):
        if not isinstance(body, dict) or body.get("command") not in ("start", "stop"):
            return 400, dict(ok=False, message="Выберите запуск или остановку.")
        stopping = body["command"] == "stop"
        hot, seconds, count = body.get("hot", 6), body.get("seconds", 18), body.get("count", COUNT)
        allowed = {"command", "run"} if stopping else {"command", "hot", "seconds", "count"}
        if stopping and (not isinstance(body.get("run"), str) or not body["run"]):
            return 400, dict(ok=False, message="Для остановки нужен ID прогона.")
        if body.keys() - allowed:
            return 400, dict(ok=False, message="Лишние параметры команды.")
        if type(count) is not int or not 24 <= count <= COUNT:
            return 400, dict(ok=False, message=f"Укажите от 24 до {COUNT} объектов.")
        if (type(hot) is not int or not 1 <= hot <= 8
                or type(seconds) is not int or not 10 <= seconds <= 30):
            return 400, dict(ok=False, message="Укажите от 1 до 8 тяжёлых объектов и от 10 до 30 секунд.")
        with self.lock:
            active = self.data["phase"] in ACTIVE
            if stopping:
                if not active:
                    return 409, dict(ok=False, message="Прогон уже завершён.")
                if body["run"] != self.data["run"]:
                    return 409, dict(ok=False, message="Уже начался другой прогон. Остановка отменена.")
                self.stop.set()
                self.data.update(phase="stopping", elapsed=self._elapsed(), message="Ждём ответы на отправленные запросы.")
                self.started = None
            else:
                if active:
                    return 409, dict(ok=False, message="Предыдущий прогон ещё идёт.")
                if self.stand.policy != "load":
                    return 409, dict(ok=False, message="Для прогона нужна политика load.")
                self.stop.clear()
                self.data = snapshot(hot, seconds, count)
                self.started = None
                self.log_error = False
                self.data.update(phase="preparing", run=secrets.token_hex(5), message="Создаём объекты.")
                threading.Thread(target=self._run, daemon=True).start()
            return 200, dict(ok=True, message=self.data["message"])

    def _create(self, index):
        if self.stop.is_set():
            return None
        label = str(index).zfill(len(str(self.data["count"])))
        oid = f"lab-{self.data['run']}-{label}"
        try:
            actions.api(self.stand, "create", dict(type="compute", version="1", object_id=oid,
                                                   request_id=secrets.token_hex(8), input={}), timeout=5)
        except Exception as error:
            self.stop.set()
            raise RuntimeError(f"Не удалось создать объект {label}. {error}") from error
        return dict(id=oid, label=label, worker=None, epoch=0, hot=False, calls=0)

    def _prepare(self, history):
        data = self.data
        if self.stop.is_set():
            return []
        if not all(actions.ready(self.stand, name) for name in actions.WORKERS):
            raise RuntimeError("Для прогона нужны два готовых исполнителя.")
        actions.register(self.stand, "compute")
        with ThreadPoolExecutor(max_workers=CREATE_PARALLELISM) as pool:
            for first in range(1, data["count"] + 1, CREATE_BATCH):
                if self.stop.is_set():
                    return []
                end = min(first + CREATE_BATCH, data["count"] + 1)
                pending = [pool.submit(self._create, i) for i in range(first, end)]
                # Ждём и сохраняем успешные ответы по порядку, даже если один вызов завершился ошибкой.
                completed = []
                error = None
                for future in pending:
                    try:
                        obj = future.result()
                        if obj:
                            completed.append(obj)
                    except RuntimeError as exc:
                        error = exc
                with self.lock:
                    data["objects"].extend(completed)
                if completed:
                    self._observe(history, tail=2048)
                if error:
                    raise error
                if self.stop.is_set():
                    return []
        # При задержке журналов или потоке событий с соседней вкладки расширяем окно.
        if not all(obj["worker"] for obj in data["objects"]):
            def assigned():
                if self.stop.is_set():
                    return True
                self._observe(history, tail=8192)
                return all(obj["worker"] for obj in data["objects"])

            actions.wait(assigned, 5, "Журнал шлюза не подтвердил владельцев всех объектов.")
        groups = {w: [obj for obj in data["objects"] if obj["worker"] == w] for w in actions.WORKERS}
        source = max(groups, key=lambda w: len(groups[w]))
        hot = groups[source][:data["hot"]]
        with self.lock:
            if self.stop.is_set():
                return []
            for obj in hot:
                obj["hot"] = True
            self.started = time.monotonic()
            history.started = time.time()
            data.update(source=source, phase="running", message="")
        return hot

    def _load(self, obj, deadline):
        while not self.stop.is_set() and time.monotonic() < deadline:
            body = dict(method="step", argument={"ms": 170}, object_id=obj["id"], request_id=secrets.token_hex(8))
            try:
                actions.api(self.stand, "invoke", body, timeout=4)
            except (RuntimeError, ValueError, OSError):
                with self.lock:
                    self.data["errors"] += 1
                self.stop.wait(.2)
            else:
                with self.lock:
                    obj["calls"] += 1
                    self.data["calls"] += 1

    def _observe(self, history, tail=512):
        ids = {obj["id"] for obj in self.data["objects"]}
        try:
            rows = history.refresh(self.stand, ids, tail)
            with self.lock:
                history.observe(self.data, rows)
                self.log_error = False
        except (RuntimeError, ValueError, OSError):
            with self.lock:
                self.log_error = True

    def _watch(self, history):
        # Медленный docker compose logs не должен задерживать замеры Prometheus.
        while not self.stop.wait(.8):
            self._observe(history)

    def _sample(self, history):
        workers, policy = metrics(self.stand)
        with self.lock:
            data = self.data
            data["workers"] = workers
            last = max(w["sampled_at"] or 0 for w in workers.values())
            sample_time = round(last - history.started, 2)
            samples = data["samples"]
            if 0 <= sample_time <= data["seconds"] and (not samples or sample_time > samples[-1]["time"]):
                samples.append(dict(time=sample_time, **{w: v["busy"] for w, v in workers.items()}))
                del samples[:-60]
            if policy:
                data["policy"] = policy
                if policy != "load":
                    raise RuntimeError("Ведущий шлюз использует политику " + policy + ".")
            if data["phase"] != "stopping":
                data["message"] = self._issues()

    def _issues(self):
        issues = []
        if self.log_error:
            issues.append("Не удалось обновить журнал шлюза.")
        if self.data["source"] and any(w["busy"] is None for w in self.data["workers"].values()):
            issues.append("Нет свежих метрик нагрузки.")
        return " ".join(issues)

    def _run(self):
        history = History()
        threads = []
        try:
            hot = self._prepare(history)
            if hot:
                with self.lock:
                    deadline = (self.started or time.monotonic()) + self.data["seconds"]
                try:
                    watcher = threading.Thread(target=self._watch, args=(history,), daemon=True)
                    watcher.start()
                    threads.append(watcher)
                    for obj in hot:
                        thread = threading.Thread(target=self._load, args=(obj, deadline), daemon=True)
                        thread.start()
                        threads.append(thread)
                    while not self.stop.is_set() and time.monotonic() < deadline:
                        self._sample(history)
                        self.stop.wait(min(.65, max(0, deadline - time.monotonic())))
                finally:
                    self.stop.set()
                    for thread in threads:
                        thread.join()
                self._sample(history)
                self._observe(history)
            with self.lock:
                self.data.update(phase="done", elapsed=self._elapsed(), message=self._issues())
                self.started = None
        except (RuntimeError, OSError, ValueError, KeyError) as error:
            with self.lock:
                self.data.update(phase="error", elapsed=self._elapsed(), message=str(error))
                self.started = None
