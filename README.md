<div align="center">

# Duro

**Долговечные JavaScript-объекты в собственном кластере**

[![Routing](https://github.com/duro-d/duro/actions/workflows/routing.yml/badge.svg?branch=main)](https://github.com/duro-d/duro/actions/workflows/routing.yml)
[![Execution](https://github.com/duro-d/duro/actions/workflows/execution.yml/badge.svg?branch=main)](https://github.com/duro-d/duro/actions/workflows/execution.yml)
[![Storage](https://github.com/duro-d/duro/actions/workflows/storage.yml/badge.svg?branch=main)](https://github.com/duro-d/duro/actions/workflows/storage.yml)
[![Integration](https://github.com/duro-d/duro/actions/workflows/integration.yml/badge.svg?branch=main)](https://github.com/duro-d/duro/actions/workflows/integration.yml)

[Быстрый старт](#быстрый-старт) · [Пример](#пример) · [Архитектура](#архитектура) · [Проверки](#проверки) · [Документация](#документация)

</div>

Duro запускает JavaScript-код для множества независимых объектов. У каждого объекта есть постоянный ID, закреплённая версия кода и собственное хранилище ключей и значений. Вы описываете правила работы объекта и вызываете его методы по HTTP. Duro выбирает исполнителя, сохраняет изменения и восстанавливает объект после сбоя.

Представьте [аукцион](routing/e2e/fixtures/auction.js), на который одновременно приходят две ставки. Duro обрабатывает их по очереди, поэтому вторая ставка проверяется уже с учётом первой. В это же время другие аукционы могут принимать ставки параллельно.

В [объекте квоты](routing/e2e/fixtures/quota.js) тот же принцип защищает от двойной траты остатка. Метод `spend` читает остаток из `ctx.storage` и отклоняет списание сверх лимита.

```js
export const methods = {
  async spend(ctx, { amount }) {
    const remaining = await ctx.storage.get("remaining");

    if (!Number.isSafeInteger(amount) || amount <= 0 || amount > remaining) {
      ctx.reject("Insufficient quota");
    }

    await ctx.storage.put("remaining", remaining - amount);
    return { remaining: remaining - amount };
  }
};
```

## Возможности

- **Загрузка кода без перезапуска.** Зарегистрируйте JavaScript-модуль с манифестом и создавайте объекты нужной версии.
- **Атомарная запись.** Duro сохраняет изменения объекта и ответ метода в одной транзакции PostgreSQL. Исключение или таймаут обработчика до фиксации отбрасывает изменения.
- **Безопасный повтор.** Если ответ потерялся, отправьте те же параметры с прежним `request_id`. Повтор вернёт сохранённый результат без второго списания.
- **Размещение и перенос.** Выберите распределение по хешу или по нагрузке. При смене исполнителя клиент продолжает использовать прежний `object_id`.
- **Контроль перегрузки.** Очереди ограничены для каждого объекта и исполнителя. Когда места заканчиваются, клиент получает `OVERLOADED`.

## Быстрый старт

### Интерактивное демо

Для [демо](demo/README.md) нужны Python 3.9+, GNU Make и Docker с Compose 2.24.4+. Команды запускайте из корня репозитория.

| Вариант | Запуск | Что попробовать |
| --- | --- | --- |
| [Браузер](demo/README.md#что-попробовать-в-браузере) | `make -C demo web` | Проследить запрос и ответ, открыть код объекта и увидеть автоматический перенос под нагрузкой |
| [Терминал](demo/README.md#управление-из-терминала) | `make -C demo up`, затем `make -C demo play` | Списать квоту, повторить запрос, сменить владельца и проверить восстановление по журналу |

В терминале можно [загрузить свой JavaScript-модуль](demo/README.md#свой-объект-на-javascript) и вызвать его методы. Например, после `make -C demo up` создайте счётчик и прибавьте к нему 2.

```sh
make -C demo register TYPE=counter FILE=counter.js METHODS=add,value
make -C demo create TYPE=counter OBJECT=c1 INPUT='{"start":1}'
make -C demo invoke OBJECT=c1 METHOD=add ARG='{"by":2}' ID=inc1
```

### Запуск через Docker Compose

Для локального запуска нужны Git, Docker с Linux-контейнерами, Docker Compose **2.24.4+**, OpenSSL и curl. Образы собираются из исходников. Устанавливать Go и Rust на хосте не нужно.

```bash
git clone https://github.com/duro-d/duro.git
cd duro

export DURO_TOKEN=$(openssl rand -hex 32)
export DURO_CONTROLLER_TOKEN=$(openssl rand -hex 32)

docker compose up --build --wait --wait-timeout 240
curl -fsS -o /dev/null -w 'HTTP %{http_code}\n' http://127.0.0.1:8080/readyz
```

Ответ **HTTP 204** означает, что шлюз готов. Выполняйте следующие команды в том же терминале, чтобы сохранить оба токена. Приложению нужен только `DURO_TOKEN`.

| Сервис | Локальный адрес | Что посмотреть |
| --- | --- | --- |
| HTTP API | [127.0.0.1:8080](http://127.0.0.1:8080/readyz) | Готовность шлюза и вызовы через `/v1/` |
| Grafana | [Сводная панель](http://127.0.0.1:3000/d/duro-storage) | Задержки, очереди, переносы и фиксация в БД |
| Prometheus | [Источники метрик](http://127.0.0.1:9090/targets) | Доступность сервисов и узлов Patroni |

Чтобы остановить стенд, выполните `docker compose down`. Состояние останется в томах. Повторный запуск с тем же именем проекта подключит их снова.

> [!IMPORTANT]
> Локальный стенд рассчитан на доверенный хост. В нём используются тестовые пароли PostgreSQL, внутренние RPC без TLS и анонимный просмотр Grafana. Для размещения на нескольких машинах см. [руководство по развёртыванию и восстановлению](storage/observability/recovery.md).

## Пример

Создадим [квоту](routing/e2e/fixtures/quota.js) на 10 единиц и дважды отправим запрос на списание 3 единиц с одним и тем же ID. Ожидаемый остаток — **7**.

### 1. Зарегистрируйте тип

Файл `quota.js` экспортирует функцию `init` и методы `spend` и `getRemaining`. Передадим исходный код в Base64 и укажем его SHA-256 в манифесте.

```bash
duro_post() {
  curl -fsS "http://127.0.0.1:8080/v1/$1" \
    -H "Authorization: Bearer $DURO_TOKEN" \
    -H "Content-Type: application/json" \
    --data-binary @-
}

source_file=routing/e2e/fixtures/quota.js
duro_post registerType <<JSON
{
  "manifest": {
    "type": "quota",
    "version": "1",
    "runtime": "javascript-v8",
    "format": "esm",
    "methods": ["spend", "getRemaining"],
    "sha256": "$(openssl dgst -sha256 -r "$source_file" | cut -d ' ' -f 1)"
  },
  "bundle": "$(openssl base64 -A -in "$source_file")"
}
JSON
```

### 2. Создайте объект и повторите списание

```bash
duro_post create <<'JSON'
{
  "object_id": "quota-42", "type": "quota", "version": "1",
  "input": {"limit": 10}, "request_id": "init-42"
}
JSON

for attempt in 1 2; do
  duro_post invoke <<'JSON'
{
  "object_id": "quota-42", "method": "spend",
  "argument": {"amount": 3}, "request_id": "debit-1"
}
JSON
done

echo '{"object_id":"quota-42"}' | duro_post read
```

Оба вызова `spend` вернут `{"result":{"remaining":7}}`. Последняя команда читает сохранённое состояние и возвращает `{"kv":{"remaining":7}}`.

Для нового списания нужен новый `request_id`. Если изменить сумму и оставить `debit-1`, Duro вернёт `REQUEST_ID_CONFLICT` (HTTP 409). При сбое до фиксации обработчик может выполниться повторно. Гарантия однократного применения относится к сохранённым изменениям объекта.

## Архитектура

Три сервиса взаимодействуют по [gRPC и Protobuf](api/README.md). Клиенту достаточно адреса шлюза и ID объекта.

```mermaid
flowchart TD
    C["Клиент или Go SDK"] -->|HTTP/JSON| R["Routing · Go"]
    R -->|Вызов метода| W["Execution · Rust + V8"]
    R -->|Чтение и назначение владельца| S["Storage · Go"]
    W -->|Загрузка и фиксация| S
    S --> P[("PostgreSQL")]
    R -.->|Выбор контроллера| E[("etcd")]
    W -.->|Регистрация| E
    H["Patroni"] -.->|Управление репликацией| P
    H -.-> E
```

1. **[Routing](routing/README.md)** проверяет токен и находит владельца объекта. При первом назначении контроллер выбирает исполнителя с помощью rendezvous hashing (`DURO_POLICY=hrw`, по умолчанию) или по загрузке и очередям (`DURO_POLICY=load`).
2. **[Execution](execution/README.md)** запускает метод в V8. Через `ctx.storage.get`, `put` и `delete` обработчик работает с данными своего объекта. Изменения накапливаются в буфере до завершения метода.
3. **[Storage](storage/README.md)** в одной транзакции проверяет владельца, поколение и срок аренды, сохраняет данные и результат запроса. Успешный ответ клиент получает после подтверждения долговечности записи.

Если исполнитель пропадает, контроллер назначает нового владельца с более высоким поколением. Новый исполнитель загружает код и подтверждённое состояние. Storage отклоняет запоздалые записи прежнего владельца.

**Граница атомарности — один вызов одного объекта.** Обработчики не имеют доступа к сети, файловой системе или данным других объектов. При восстановлении сохраняются явно записанные данные. Незавершённый стек JavaScript и очередь вызовов в памяти не восстанавливаются.

## Проверки

| Команда из корня репозитория | Что проверяет |
| --- | --- |
| `python3 deploy/check.py` | Публичный API, конкурентные вызовы, перегрузку, Grafana, потерю исполнителя и primary, перезапуск с данными |
| `bash deploy/acceptance.sh` | Дополнительно — совместимость Go и Rust, обе политики размещения, перенос под нагрузкой и сбои на границе фиксации |

Скрипты создают отдельные тестовые стенды. Для полного набора понадобятся Go и Rust. Версии инструментов и расположение результатов приведены в [инструкции](deploy/README.md).

**Статус MVP.** Локальный стенд объединяет шлюз, двух исполнителей, Storage, три экземпляра PostgreSQL под управлением Patroni, три узла etcd, Prometheus и Grafana. Отдельные этапы приёмки — [потеря одной из трёх виртуальных машин](https://github.com/duro-d/duro/issues/18) и [сравнение политик под нагрузкой](https://github.com/duro-d/duro/issues/19).

## Документация

| Задача | Материалы |
| --- | --- |
| Написать обработчик | [Модель объекта](docs/wiki/concepts/Concepts-Object.md) · [Примеры JavaScript](routing/e2e/fixtures/) |
| Подключить приложение | [Go SDK](routing/sdk/) · [Операции и коды ошибок](docs/wiki/Functional-Requirements.md) |
| Настроить стенд | [Docker Compose](deploy/README.md) · [Отказы и восстановление](storage/observability/recovery.md) |
| Изучить устройство Duro | [Архитектура MVP](docs/wiki/Architecture-MVP.md) · [RFC модулей](docs/rfc/) |
| Оценить готовность | [Локальные измерения](experiments/integrated/REPORT.md) · [Матрица приёмки](docs/wiki/Acceptance.md) · [Методика измерений](docs/wiki/requirements/nonfunctional/NFR-05.md) |
