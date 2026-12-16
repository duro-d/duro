# Storage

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
