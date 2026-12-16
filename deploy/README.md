# Локальный стенд Duro

Из корня репозитория запусти [Compose](../compose.yaml). Нужны Docker с Linux-контейнерами и Compose 2.24.4 или новее с поддержкой `!override`. При первой сборке нужны доступ к реестрам образов, Go, Cargo и архиву rusty_v8 и место для сборки Rust. На хосте устанавливать компиляторы для запуска Compose не требуется.

```sh
export DURO_TOKEN=$(openssl rand -hex 32)
export DURO_CONTROLLER_TOKEN=$(openssl rand -hex 32)
export DURO_STORAGE_LOG_LEVEL=debug
docker compose up --build --wait --wait-timeout 240
docker compose ps
curl -fsS http://127.0.0.1:8080/readyz
```

Сохрани переменные до конца сеанса. Для нового терминала восстанови оба токена. Они нужны Compose и для остановки проекта. Токен контроллера предназначен только для внутреннего API. Стенд использует локальные пароли PostgreSQL, анонимный просмотр Grafana и приватные RPC без TLS. Запускай его на доверенном хосте.

| Сервис | Адрес по умолчанию | Переменная порта |
| --- | --- | --- |
| HTTP/JSON | http://127.0.0.1:8080 | `DURO_PORT` |
| [Сводная панель](http://127.0.0.1:3000/d/duro-storage) | http://127.0.0.1:3000 | `DURO_GRAFANA_PORT` |
| [Цели Prometheus](http://127.0.0.1:9090/targets) | http://127.0.0.1:9090 | `DURO_PROMETHEUS_PORT` |

В сети Compose работают шлюз, два исполнителя, Storage, три PostgreSQL под управлением Patroni, три etcd, Prometheus и Grafana. На хост опубликованы только три порта из таблицы на loopback. Storage повторяет миграцию до появления primary и синхронной реплики. Несколько сообщений об отказе миграции при начальных выборах допустимы. При длительном ожидании проверь `docker compose logs pg1 pg2 pg3 storage`. После успешной миграции запускаются исполнители, затем шлюз.

Выбери `DURO_POLICY=hrw` (по умолчанию) или `DURO_POLICY=load` до запуска. На каждого исполнителя выделены до двух CPU и 2 ГиБ памяти. Переменные `DURO_SLOTS`, `DURO_OBJECT_QUEUE` и `DURO_QUEUE` задают число слотов и пределы ожидания на объект и ноду. Начальные значения 4, 100 и 1000.

## Вызов через публичный API

Для примера нужен Python 3. Из корня выполни в том же терминале

```sh
python3 - <<'PY'
import os
from execution.e2e.router import package
from routing.e2e.run import request, expect
url = "http://127.0.0.1:" + os.getenv("DURO_PORT", "8080") + "/v1/"
def call(op, payload):
    print(expect(request(url + op, payload, os.environ["DURO_TOKEN"])))
call("registerType", package("quota", ["spend", "getRemaining"]))
call("create", dict(object_id="demo", type="quota", version="1", input={"limit": 10}, request_id="init"))
for _ in range(2):
    call("invoke", dict(object_id="demo", method="spend", argument={"amount": 3}, request_id="debit"))
call("read", {"object_id": "demo"})
PY
docker compose logs --no-log-prefix router worker1 worker2 storage | grep '"request_id":"debit"'
```

Оба ответа на списание и текущее состояние дают остаток 7. Повтор с прежним ID возвращает квитанцию. Для нового списания нужен новый ID. Пакет собирается из [quota.js](../routing/e2e/fixtures/quota.js), аналогичный пример ставок есть в [auction.js](../routing/e2e/fixtures/auction.js).

В журналах сравни `object_id`, `request_id`, `worker_id` и `epoch`. Для Storage нужен уровень `debug`. В Grafana открой панели маршрутизации, исполнения и [состояния](../storage/observability/storage.json). Метрики собираются каждые две секунды. Для графиков скорости нужны минимум две точки. При потере primary проверь готовность Storage, роль Patroni, p99 COMMIT и ошибки RPC. Значения размера квитанций, WAL и просроченных аренд актуальны при `duro_storage_database_stats_available = 1`. При смене primary начинается отдельный отрезок счётчика WAL.

## Воспроизводимая проверка

```sh
python3 deploy/check.py
```

Проверка создаёт отдельный случайный проект с собственными токенами, портами и томами. Она регистрирует аукцион, квоту и обработчик ошибок, проверяет конкурентные ставки и повторы, исключение, циклический результат, отказ, таймаут, удаление и JSON null. Для воспроизведения перегрузки очередь объекта уменьшена до одного места. Проверяются ответы соседнего объекта, запросы трёх панелей и связь журнала фиксации с запросом шлюза.

Сценарий останавливает владельца, проверяет новое поколение, возвращает процесс, останавливает primary и проверяет смену роли. Ориентиры до подтверждённого изменения составляют 30 и 60 с. Затем он пересоздаёт контейнеры с прежними томами и проверяет квитанции и данные обоих типов. Итоговый остаток квоты равен 14. При выходе удаляются тестовые тома. При ошибке смотри последние записи контейнеров в выводе команды.

Для **всей локальной приёмки** нужны также Go 1.27.1, [сборочное окружение Execution](../execution/README.md), Bash, свободные порты 5601–5603 и 5801–5803. Запусти из корня

```sh
bash deploy/acceptance.sh
```

Скрипт печатает каталог результатов. Он дополнительно проверяет контракт Go/Rust, ручной перенос под потоком с обеими политиками, отзыв старого поколения, 10+10 остановок исполнителя с тестовым контроллером и переключение primary во время синхронных записей. Журналы этапов и исходные данные шлюза остаются в каталоге результатов. [Storage CI](../.github/workflows/storage.yml) и [Integration CI](../.github/workflows/integration.yml) запускают проверки отдельными заданиями.

## Локальная нагрузка

[Сквозной эксперимент](../experiments/integrated/README.md) строит отдельный проект по этому же Compose с 1, 2 или 4 исполнителями. Он сам создаёт данные через HTTP, сверяет результаты и удаляет свои тома. Запускайте его отдельно от приёмки и других нагрузочных процессов. [План](../experiments/integrated/PLAN.md) и [локальный отчёт](../experiments/integrated/REPORT.md) относятся к #19.

## Остановка и границы проверки

`docker compose down` сохраняет данные PostgreSQL, etcd, Prometheus и Grafana. Для повторного запуска используй прежнее имя проекта и команду запуска выше. Удаление томов через `docker compose down -v` уничтожает весь набор, включая квитанции. Не сбрасывай историю etcd отдельно от БД.

Один хост, один шлюз, один Storage и отключённый watchdog подходят для локальной проверки. Для [#18](https://github.com/duro-d/duro/issues/18) нужен [стенд на независимых VM](../storage/observability/recovery.md). Профили и заранее заданные цели высокой нагрузки относятся к [#19](https://github.com/duro-d/duro/issues/19).
