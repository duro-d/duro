# Как повторить опыты с маршрутизацией

Из корня репозитория подготовьте временный каталог и копию той ревизии Duro, на которой получены результаты. Драйверы берутся из текущей ветки. Для них нужны Python 3.11 или новее и Go 1.25 или новее. Тесты SDK используют детектор гонок Go и открывают временные loopback-порты. Для проверки выборов и порядка записей в PostgreSQL нужен работающий Docker. При первом запуске Go загружает зависимости.

```sh
lab="$PWD/experiments/routing-dec02"
out=$(mktemp -d)
src="$out/source"
git clone --local --no-checkout . "$src"
git -C "$src" checkout --detach baa160191bc2dafde0b1d148db1c86a913eec05a
```

Команды ниже используют эти переменные в той же оболочке. Каждая создаёт новый каталог результатов в `$out`. Для новой серии укажите другое имя каталога. Если обычный кеш сборки Go доступен только на чтение, задайте `export GOCACHE="$out/go-cache"`.

## Клиентский API

```sh
python3 "$lab/client/run.py" "$src" --out "$out/client"
```

Сначала проходят штатные тесты HTTP-шлюза и SDK. Затем Go overlay добавляет к пакету SDK восемь групп проверок. В `client/results.txt` видны HTTP-коды и остатки квоты после потери ответов, повторов и смены ID. HTTP-клиент, шлюз и gRPC-клиенты работают с заглушками исполнителя и хранения в памяти.

## Размещение и кеш маршрутов

```sh
python3 "$lab/policy/run.py" "$src" --out "$out/policy"
python3 "$lab/cache/run.py" "$src" --out "$out/cache"
```

В `policy/summary.json` лежат распределения по 100 000 ID и подсчёт предложений планировщика для 192 сочетаний параметров. В `inventory.csv.gz` и `plans.csv.gz` можно проверить отдельное решение. Для кеша исходные обращения лежат в `cache/traces.csv.gz`, сводные счётчики — в `cache/traces.json`. Эти два опыта используют логические часы и одинаковые последовательности входных данных для сравниваемых вариантов.

### Ёмкость LRU

После запуска `cache/run.py` повторите трассу `skew/directory` на пяти ёмкостях. Драйвер сверяет SHA-256 последовательности из 12 000 запросов с архивом от 2 декабря. Трасса сгенерирована PCG с seed (20261202, 26). На 32 популярных объекта приходится 9 600 запросов.

```sh
python3 "$lab/cache/capacity.py" "$src" --trace "$out/cache/traces.csv.gz" --out "$out/capacity.csv"
cmp "$lab/cache/capacity.csv" "$out/capacity.csv"
```

Каждую серию резолвер начинает с пустым LRU. Шаг логического времени составляет 1 мс, TTL равен 30 с, лимит 64 МиБ не достигается. Записи вытесняются по числу мест. При промахе назначение берётся из таблицы в памяти. Тест сверяет объект, владельца и поколение при каждом возврате маршрута (FR-04). Ожидается 5 288 чтений каталога при 32 местах и 2 368 при 128. CSV содержит счётчики для ёмкостей 16, 32, 64, 128 и 256. Прогон от 7 декабря выполнен с Go 1.27.1 и Python 3.12.10 на darwin/arm64. [Ожидаемые результаты](cache/capacity.csv)

## Выборы и восстановление

Для короткой проверки используйте один seed. Скрипт последовательно прогонит штатный стенд на HRW и load.

```sh
python3 -B "$lab/failover/repeat.py" "$src" --out "$out/failover-smoke" --seeds 421
python3 "$lab/failover/summarize.py" "$out/failover-smoke" > "$out/failover-smoke.json"
```

Для повторения опубликованной серии запустите две группы. Seed определяет, в каком порядке сценарий передаёт конкурирующие запросы создания в пул потоков.

```sh
python3 -B "$lab/failover/repeat.py" "$src" --out "$out/failover-first" --seeds 421 422 423 424 425
python3 -B "$lab/failover/repeat.py" "$src" --out "$out/failover-second" --seeds 420 426 427 429 433
python3 "$lab/failover/summarize.py" "$out/failover-first" "$out/failover-second" > "$out/failover-summary.json"
```

Каждая пара политика/seed получает свои два маршрутизатора, один etcd, процесс заглушек и каталог журналов. `summarize.py` сверяет смену владельцев, поколения, число выборов, ошибки и результаты повторов. В сводке доступны минимум, медиана и максимум интервалов. При ошибке прогона откройте его `exit.json`, `stdout.log` и `stderr.log`. В этом опыте состояние обслуживает Go-заглушка.

## Проверка поколения в PostgreSQL

```sh
docker pull postgres@sha256:0115267ab5a509022df9319c77be365cef335adb71556c75f60f5360ee247e71
python3 "$lab/fencing/run.py" --out "$out/fencing"
```

Драйвер запускает один временный контейнер с `--network none` и рабочим каталогом БД в tmpfs. Сессии psql обращаются к нему через Unix-сокет внутри контейнера. В `fencing/psql.log` сохранены SQL и строки ответов, в `results.json` — итог всех шести порядков и условий записи. Проверьте остаток, число изменённых строк и число сохранённых результатов. Две сессии, которые ждали освобождения строки, видны по ответам `pg_blocking_pids`. После проверки драйвер останавливает свой контейнер.

## Сравнение алгоритмов и обход аренд

Используйте пути `lab`, `src` и `out` из начала инструкции. Селекторы запускаются из Go-модуля исследуемой ревизии. Первые две команды выполняют сравнение на 4 и 64 узлах и сохраняют его сводку. Третья строит матрицу для десяти размеров пула и трёх размеров выборки. Последняя проверяет 78 сочетаний параметров цикла продления аренд и ещё 11 граничных сценариев.

```sh
(cd "$src/routing" && python3 -B "$lab/algorithms/run.py" --out "$out/algorithms")
python3 "$lab/algorithms/summarize.py" "$out/algorithms" > "$out/algorithms-summary.json"
(cd "$src/routing" && python3 -B "$lab/scale/run.py" --out "$out/scale")
python3 "$lab/renewal/run.py" "$src" --out "$out/renewal"
cmp "$lab/renewal/matrix.csv" "$out/renewal/matrix.csv"
```

Чтобы перестроить графики из свежих замеров, установите Matplotlib 3.10.8 в отдельное окружение Python. [Матрица селекторов](scale/README.md) · [Обход аренд](renewal/README.md)

```sh
python3 "$lab/scale/plot.py" --data "$out/scale/summary.csv" --out "$out/scale"
python3 "$lab/plot_recovery.py" --input "$out/failover-summary.json" --output "$out/recovery.png"
```

## Сетевые HTTP-запросы к пулам из 1–100 исполнителей

```sh
python3 -B "$lab/scale-http/run.py" "$src" --out "$out/http-cold" --start cold
python3 -B "$lab/scale-http/run.py" "$src" --out "$out/http-sampled" --start sampled
python3 "$lab/scale-http/summarize.py" "$out/http-cold" "$out/http-sampled" --out "$out/http-summary"
```

Каждый запуск run.py поднимает 30 отдельных стендов по очереди. Нужен Docker и свободные loopback-порты. Для проверки одного размера можно добавить `--sizes 100`, для одного корпуса — `--seeds 104729`. Для сравнения назначений оставьте обе политики. В `operations.csv` каждого прогона сохранены сумма списания, рассчитанное и фактическое значения, статус и код HTTP. Сводный скрипт восстанавливает историю квот по этим данным и сопоставляет исполнителей по журналам шлюза. [Постановка и результаты](scale-http/README.md) · [Сводка по размерам пулов](scale-http/coverage.csv) · [Все 60 прогонов](scale-http/cases.csv)


## Хранение данных gateway

Для [сравнения вариантов](gateway-storage/README.md) подготовьте `lab`, `src` и `out` по инструкции в начале страницы. Для сравнения кешей нужен локальный `redis-server` в PATH (в опыте использовался Redis 8.4.0). Остальным драйверам нужен Docker, а для холодного старта — ещё и Go. PostgreSQL и etcd используют образы из локального кеша Docker. В файлах результатов сохранены digest конкретных образов.

```sh
docker pull postgres:18-alpine
docker pull quay.io/coreos/etcd:v3.6.5
python3 "$lab/gateway-storage/shared-cache/run.py" --out "$out/shared-cache"
python3 "$lab/gateway-storage/restart/run.py" "$src" --out "$out/restart"
python3 "$lab/gateway-storage/postgres/run.py" "$out/separate-db"
python3 "$lab/gateway-storage/etcd/run.py" "$out/etcd-quorum"
python3 "$lab/gateway-storage/consul/run.py" --out "$out/consul-session"
```
