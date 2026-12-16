# Storage

Локальный стенд задачи [#55](https://github.com/duro-d/duro/issues/55) поднимает PostgreSQL 18, применяет миграцию и запускает gRPC на `127.0.0.1:7100`.

Из папки `storage`:

```sh
docker compose up --build -d
docker compose ps -a
docker compose logs migrate storage
```

Контейнер `migrate` должен завершиться с кодом 0. Данные PostgreSQL сохраняются в томе Compose. Для остановки стенда используй `docker compose down`.

Сервис регистрирует `PlacementService`, `ExecutionStateService` и стандартный gRPC Health. Проверка готовности для пустого имени сервиса возвращает `SERVING`, когда доступна ожидаемая версия схемы. При недоступной БД или неподходящей версии схемы она возвращает `NOT_SERVING`. Обработчики методов появятся в следующих задачах эпика.

Для запуска вне Compose задай `DURO_STORAGE_DATABASE_URL` и выполни `go run ./cmd/storage -migrate`, затем `go run ./cmd/storage`. Адрес можно изменить через `DURO_STORAGE_LISTEN`. Учётные данные из Compose предназначены для локальной разработки.
