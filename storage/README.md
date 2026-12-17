# Storage

[Общий стенд трёх модулей, Grafana и проверка отказов](../deploy/README.md)

Локальный стенд задачи [#55](https://github.com/duro-d/duro/issues/55) поднимает PostgreSQL 18, применяет миграцию и запускает gRPC на `127.0.0.1:7100`.

Из папки `storage`:

```sh
docker compose up --build -d
docker compose ps -a
docker compose logs migrate storage
```

Контейнер `migrate` должен завершиться с кодом 0. Данные PostgreSQL сохраняются в томе Compose. Для остановки стенда используй `docker compose down`.

Сервис регистрирует `PlacementService`, `ExecutionStateService` и стандартный gRPC Health. Проверка готовности для пустого имени сервиса возвращает `SERVING`, когда доступна ожидаемая версия схемы. При недоступной БД или неподходящей версии схемы она возвращает `NOT_SERVING`. Методы `RegisterType` и `LoadPackage` сохраняют и возвращают точную версию пакета.

Для интеграционного теста задай `DURO_STORAGE_TEST_ADDRESS=127.0.0.1:7100` и выполни `go test ./cmd/storage -run TestPackageRPC -count=1` из папки `storage` при запущенном стенде.

Для проверки первого владения запусти два экземпляра Storage на одной тестовой БД, задай адреса в `DURO_STORAGE_TEST_ADDRESS` и `DURO_STORAGE_TEST_PEER_ADDRESS` и выполни `go test ./cmd/storage -run ^TestCreateReservationRPC$ -count=1`. Тест регистрирует новый срок контроллера и создаёт резервы, поэтому используй отдельную тестовую базу.

При тех же двух адресах команда `go test ./cmd/storage -run "TestAtomicExecutionRPC|TestInitRejectionAndAbandonRPC|TestCommit.*RPC" -count=1` проверяет снимки, фиксацию KV и квитанций, повторы, отказы и истечение аренды.

Для проверки гонок `ResolveCommit` и `CommitExecution` задай `DURO_STORAGE_TEST_DATABASE_URL` с адресом отдельной тестовой PostgreSQL и выполни `go test ./cmd/storage -run ^TestResolveCommit -count=1`. Тесты применяют миграции, запускают два локальных gRPC-сервера и управляют паузами до записи и после её фиксации.

Для проверки переноса используй ту же переменную `DURO_STORAGE_TEST_DATABASE_URL` и команду `go test ./cmd/storage -run ^TestTransfer -count=1`. Тесты проверяют отзыв прежних прав, потерю ответа, смену контроллера и замену просроченной цели.

Для проверки продления и обхода задай `DURO_STORAGE_TEST_DATABASE_URL` и выполни `go test ./cmd/storage -run "TestLeaseRenewalRPC|TestPlacementRecoveryRPC" -count=1`. Для замера на отдельной чистой базе также задай `DURO_STORAGE_TEST_LARGE_SCAN=1` и запусти `go test ./cmd/storage -run ^TestPlacementRecoveryLargeScan$ -count=1 -v`.

Контрольный локальный прогон на PostgreSQL 18.7 с 100 000 назначений одного исполнителя и 10 000 просроченных аренд.

| Фильтр | Найдено | Страниц | Время обхода |
| --- | ---: | ---: | ---: |
| Исполнитель | 100 000 | 782 | 4,83 с |
| Просроченные | 10 000 | 79 | 0,51 с |

На запросе первой страницы `EXPLAIN (ANALYZE, BUFFERS)` показал `objects_worker_scan` для исполнителя и `objects_placement_order` для просрочек. Чтобы вернуть 129 строк с учётом проверки следующей страницы, первый план прочитал 130 строк из индекса. Второй прочитал 1 300 строк и отфильтровал 1 170 по сроку аренды.


Для запуска вне Compose задай `DURO_STORAGE_DATABASE_URL` и выполни `go run ./cmd/storage -migrate`, затем `go run ./cmd/storage`. Адрес можно изменить через `DURO_STORAGE_LISTEN`. Учётные данные из Compose предназначены для локальной разработки.

## Лимиты и диагностика

Один экземпляр Storage допускает 32 обычных и 8 служебных RPC, включая ожидание БД. Лимиты пулов составляют 12 и 4 подключения соответственно. Резерв используется для `ResolveCommit`, изменения владения, служебных обходов и проверки готовности. Поиск текущего маршрута `GetOwner` использует обычный пул вместе с клиентскими чтениями. При перегрузке обычного пула промах кеша может вернуть `OVERLOADED` даже при свободном резерве. При исчерпании лимита обработчиков новые запросы этого класса получают `RESOURCE_EXHAUSTED` с деталями `OVERLOADED` до начала работы с БД. На одно gRPC-соединение допускается до 64 одновременных потоков, размер входящего и исходящего сообщения ограничен 4 МиБ.

Приватный HTTP-порт задаётся переменной `DURO_STORAGE_HTTP_LISTEN` (по умолчанию `127.0.0.1:7101`). Оба профиля Compose публикуют его только на loopback хоста.

- `/healthz` проверяет, что процесс отвечает.
- `/readyz` и gRPC Health проверяют доступность схемы и контрольной записи. На Patroni запись подтверждает синхронная реплика. При потере готовности HTTP возвращает 503, а gRPC Health возвращает `NOT_SERVING`.
- `/metrics` отдаёт метрики `duro_storage_*`. Гистограммы показывают задержки RPC, ожидание PostgreSQL, выполнение SQL и отдельно `COMMIT`. Счётчик `admission_rejected_total` и `rpc_in_flight` показывают перегрузку по классам. Статистика БД обновляется каждые 5 секунд. Если `database_stats_available` равна 0, значения аренд, WAL и размера квитанций остались от предыдущей успешной пробы. Счётчик байтов WAL относится к текущему PostgreSQL и может измениться при переключении primary.

`DURO_STORAGE_LOG_LEVEL=debug` включает JSON-записи об RPC. Идентификаторы объектов и запросов для фиксации, поиска и разрешения исходов доступны в журнале. Полезная нагрузка, токены и параметры SQL в него не пишутся. В метках Prometheus используются только названия RPC, ограниченные коды исходов и классы операций.

Для проверки перегрузки задай `DURO_STORAGE_TEST_DATABASE_URL` и выполни `go test ./cmd/storage -run ^TestResolveCommitUnderOverload$ -count=1 -v`. Тест занимает обычный пул целиком и проверяет, что отказ сверх лимита не мешает чтению квитанции через резерв.

Чтобы проверить потерю БД в обычном Compose, запусти стенд под отдельным именем, например `docker compose -p duro-storage-readiness up --build -d`. Из папки `storage` выполни в PowerShell:

```powershell
$env:DURO_STORAGE_TEST_READINESS_PROJECT = 'duro-storage-readiness'
$env:DURO_STORAGE_TEST_ADDRESS = '127.0.0.1:7100'
$env:DURO_STORAGE_TEST_HTTP_ADDRESS = '127.0.0.1:7101'
go test ./cmd/storage -run '^TestReadinessOnDatabaseLoss$' -count=1 -v
```

Тест останавливает и снова запускает PostgreSQL, проверяя оба интерфейса готовности, `/healthz` и возвращение метрик БД.

## Сквозная проверка с Execution и Routing

В Linux или WSL из корня репозитория запусти команды ниже. Нужны Go и Python 3, работающий Docker и Rust с [зависимостями Execution](../execution/README.md#проверить-одной-командой).

```sh
cargo build --manifest-path execution/Cargo.toml --locked --bin duro-worker
python3 storage/e2e/run.py --artifacts /tmp/duro-storage-results
```

Сценарий запускает внешний контрактный тест Execution и оба штатных сценария шлюза (`hrw` и `load`) с настоящими исполнителями V8. Для каждого сценария миграции применяются к отдельному новому контейнеру PostgreSQL на loopback. У каждого прогона шлюза свой etcd. Тестовые контейнеры автоматически удаляются.

Передай `--scenario contract`, `--scenario hrw` или `--scenario load`, чтобы повторить конкретный прогон. `--bin-dir` указывает каталог с `duro-worker`, `--contract-test` принимает бинарник теста `worker`, собранный через `cargo test --locked --all-features --test worker --no-run` из `execution`.

В каталоге артефактов сохраняются вывод тестов, журналы, метрики, события шлюза и снимки истории назначений из PostgreSQL. Скрипт сверяет итог квоты (5 для контракта, 7 для каждого шлюза) и соответствие ручного переноса и восстановления записям в БД. [Результаты первого прогона](e2e/results/README.md).

## Отказы и восстановление

[Инструкция для локального запуска и трёх VM](observability/recovery.md) описывает нагрузочные проверки Patroni и серию 10+10 остановок исполнителей. [Результаты первого прогона](e2e/failures/README.md) содержат сверку квитанций и KV, задержки восстановления и короткий профиль PostgreSQL.

## Локальный кластер Patroni

Из папки `storage` собери образ, подними три PostgreSQL 18 и три etcd, затем запусти Storage. Когда Patroni назначит синхронную реплику, выполни миграции.

```sh
docker build -t duro-storage-patroni:4.1.6-pg18 patroni
docker compose -p duro-storage-ha -f compose.patroni.yaml up -d --build
docker compose -p duro-storage-ha -f compose.patroni.yaml exec -T storage storage -migrate
```

`DURO_STORAGE_DATABASE_URL` задаёт пользователя, базу и настройки TLS. `DURO_STORAGE_PATRONI_NODES` задаёт пары `REST_URL|POSTGRES_HOST:PORT` через запятую. `DURO_STORAGE_PATRONI_SYSTEM_ID` позволяет закрепить ожидаемый идентификатор кластера. Без него Storage запоминает идентификатор первого найденного primary до перезапуска процесса.

Storage выдаёт результат после синхронного commit и проверки роли, идентификатора кластера, линии времени и наличия синхронной реплики. Для чтения, повторов и предметных отказов он выполняет служебную запись в WAL на том же соединении. В текущей реализации эта запись выполняется и после изменяющих операций. Это добавляет один синхронный commit. При разрыве связи или предупреждении PostgreSQL операция возвращает `UNAVAILABLE`, а клиент выясняет исход по прежнему ID запроса.

Для воспроизведения отказов на выделенном кластере используй PowerShell. Тест останавливает один узел, приостанавливает синхронную реплику, отменяет ожидание `SyncRep` и принудительно останавливает старый primary перед продвижением реплики.

```powershell
$env:DURO_STORAGE_TEST_PATRONI_PROJECT = 'duro-storage-ha'
$env:DURO_STORAGE_DATABASE_URL = 'postgres://postgres:duro-local@127.0.0.1:5601/postgres?sslmode=disable'
$env:DURO_STORAGE_PATRONI_NODES = 'http://127.0.0.1:5801|127.0.0.1:5601,http://127.0.0.1:5802|127.0.0.1:5602,http://127.0.0.1:5803|127.0.0.1:5603'
go test ./internal/database -run '^TestPatroniDurability$' -count=1 -v -timeout=4m
```

На локальном стенде остановка старого primary через Docker служит изоляцией. Для профиля RFC на трёх VM требуется аппаратный или системный watchdog с `watchdog.mode: required`. Compose использует локальные пароли и отключённый watchdog.
