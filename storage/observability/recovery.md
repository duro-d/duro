# Отказы и восстановление Storage

## Локальный прогон

Нужны Docker Compose, Go и для 10+10 сборка настоящего [исполнителя V8](../../execution/README.md#собрать-и-запустить). Используй отдельные проекты и базы. Команды ниже выполняются из `storage` в Bash.

```bash
docker build -t duro-storage-patroni:4.1.6-pg18 patroni
project=duro-storage-recovery
docker compose -p "$project" -f compose.patroni.yaml up -d pg1 pg2 pg3
export DURO_STORAGE_TEST_PATRONI_PROJECT="$project"
export DURO_STORAGE_DATABASE_URL=postgres://postgres:duro-local@127.0.0.1:5601/postgres?sslmode=disable
export DURO_STORAGE_PATRONI_NODES='http://127.0.0.1:5801|127.0.0.1:5601,http://127.0.0.1:5802|127.0.0.1:5602,http://127.0.0.1:5803|127.0.0.1:5603'
```

Дождись ответа 200 от `/primary` одного узла и строки `sync` в его `pg_stat_replication`. Затем выполни:

```bash
set -o pipefail
go run ./cmd/storage -migrate
go test ./internal/database -run '^TestPatroni(RecoveryUnderLoad|ShortProfile)$' -count=1 -v -timeout=5m | tee /tmp/duro-patroni.log
docker compose -p "$project" -f compose.patroni.yaml down
```

Тест подтверждает десять серий параллельных записей, ставит синхронную реплику на паузу и останавливает primary, пока новые записи находятся в `SyncRep`. После выбора лидера операции повторяются с прежними ID. Тест сверяет число и содержимое квитанций, итоговый KV и поколения до и после перезапуска PostgreSQL и etcd с прежними томами. Строки `RECOVERY` и `PROFILE` содержат результаты в JSON.

Для серии 10+10 задай путь к собранному `duro-worker` и отдельную PostgreSQL. Пример с одноразовым контейнером:

```bash
export DURO_STORAGE_TEST_WORKER="$(realpath ../execution/target/debug/duro-worker)"
docker run --rm -d --name duro-storage-worker-recovery -p 127.0.0.1::5432 \
  -e POSTGRES_USER=duro -e POSTGRES_PASSWORD=duro postgres:18-alpine
trap 'docker rm -f duro-storage-worker-recovery >/dev/null' EXIT
timeout 30 bash -c 'until docker exec duro-storage-worker-recovery pg_isready -h 127.0.0.1 -U duro; do sleep 0.5; done'
pg=$(docker port duro-storage-worker-recovery 5432/tcp)
export DURO_STORAGE_TEST_DATABASE_URL="postgres://duro:duro@$pg/duro?sslmode=disable"
go test ./cmd/storage -run '^TestWorkerLossRecoveryOnPostgres$' -count=1 -v -timeout=6m | tee /tmp/duro-workers.log
```

В Go-тесте шлюз заменён клиентом контрактов контроллера. Два реальных worker выполняют JS через Storage. Тестовый gRPC-перехватчик останавливает только ответ нужного вызова до начала записи или после подтверждённой транзакции. Аренда истекает по времени PostgreSQL. Каждая строка `WORKER_LOSS` содержит точку отказа, поколение, исходную и целевую ноды и время до первого подтверждённого повтора.

## Стенд на трёх VM

1. Выдели приватную сеть с именами `vm1`, `vm2`, `vm3`. На каждой VM размести один etcd, PostgreSQL с Patroni, Storage, Routing и минимум одного worker. Разнеси данные etcd и PostgreSQL по постоянным каталогам. Зафиксируй версии, ресурсы VM, сетевые задержки и параметры диска.
2. Собери кластер etcd из трёх участников с отдельным каталогом для каждого и одинаковым `--initial-cluster=etcd1=http://vm1:2380,etcd2=http://vm2:2380,etcd3=http://vm3:2380`. У каждого участника свои `--name`, `--advertise-client-urls` и `--initial-advertise-peer-urls`. После начальной загрузки проверяй кворум через `etcdctl endpoint health` и при перезапуске используй прежние данные.
3. Установи PostgreSQL 18 и Patroni 4.1.6 на каждый узел. Возьми [пример конфигурации](patroni-vm.example.yaml), на VM 2 и VM 3 замени `name` и оба `connect_address`. Укажи учётные данные через `PATRONI_SUPERUSER_PASSWORD` и `PATRONI_REPLICATION_PASSWORD`. Запусти Patroni от пользователя PostgreSQL с доступом к данным и `/dev/watchdog`. Проверь работоспособность watchdog отдельно. До принятия результатов проверь изоляцию прежнего primary при потере связи с etcd.
4. На каждой ноде установи Storage. Адреса `DURO_STORAGE_PATRONI_NODES` одинаковы и содержат все три пары REST/PostgreSQL. Используй `DURO_STORAGE_DATABASE_URL` с учётными данными тестовой БД и `DURO_STORAGE_PATRONI_SYSTEM_ID` с идентификатором из `SELECT system_identifier FROM pg_control_system()`. На одной ноде выполни `storage -migrate`, на всех трёх запусти Storage с приватными слушателями `DURO_STORAGE_LISTEN=0.0.0.0:7100` и `DURO_STORAGE_HTTP_LISTEN=0.0.0.0:7101`.
5. На каждой VM настрой локальный gRPC-прокси на `127.0.0.1:17100` по [примеру HAProxy](haproxy.cfg). Он проверяет `/readyz` на порту 7101 и закрывает соединения с экземпляром, который потерял готовность. Между вызовами переключай доступный экземпляр. Для уже отправленной записи сохраняй исходный ID и повторяй тот же запрос после выяснения исхода. Запусти worker с `DURO_STATE=http://127.0.0.1:17100`, `DURO_ETCD=vm1:2379,vm2:2379,vm3:2379`, `DURO_LISTEN=0.0.0.0:7200`, `DURO_METRICS=0.0.0.0:9200` и своим `DURO_ADVERTISE=vmN:7200`. Запусти Routing с `-state 127.0.0.1:17100`, теми же etcd, `-listen 0.0.0.0:8080`, `-private-listen 0.0.0.0:8081`, `-advertise http://vmN:8081` и общими `DURO_TOKEN` и `DURO_CONTROLLER_TOKEN`. Клиенту нужны адреса нескольких шлюзов.
6. Проверь готовность приложений, одну роль primary, активную синхронную реплику, регистрацию worker и единый срок лидера маршрутизации. Собери метрики в Prometheus с [примером конфигурации](prometheus.yml). Сохрани снимок топологии и метрик до нагрузки.

## Измерения

- Для #18 веди список отправленных операций с ID, исходом и временем. На продолжающемся потоке проведи 10 остановок исполнителя перед фиксацией и 10 после фиксации до ответа. Отдельно останови primary во время `COMMIT`, выключи одну VM и повтори запуск с прежними томами. Считай от инъекции до первого подтверждённого изменения по прежнему ID, ориентиры 30 с для worker и 60 с для primary или VM. Для каждого опыта сверяй все подтверждённые ID с квитанциями, итоговым KV и поколениями. Сохраняй технические ошибки и незавершённые попытки, даже если итог верен.
- Для #19 подготовь одинаковый поток с фиксированным seed, набор из 100 000 объектов, из них 10 000 активных, и смесь 80% записей с 20% чтений. Проведи короткий и вычислительный профили на 1, 2 и 4 worker для обеих политик с одинаковой БД. Исключи подготовку, прогревай 60 с, записывай минимум пять минут и повторяй каждый вариант три раза. До сравнения зафиксируй цели по успешным операциям в секунду, p99 и доле технических ошибок. Сверяй инварианты после каждого прогона.
- У Storage сохраняй `duro_storage_ready`, `duro_storage_sql_duration_seconds` с `kind="commit"`, `duro_storage_pool_acquire_duration_seconds`, `duro_storage_rpc_duration_seconds` для `ResolveCommit`, `ReadObject` и `RenewLeases`, очередь, просроченные аренды, байты WAL и размер квитанций. У Patroni отмечай смену роли, линию времени и состояние синхронной реплики. Сохраняй также CPU, RAM, свободный диск, метрики Routing и worker. После смены primary начинай новый отрезок для прироста счётчика WAL.
