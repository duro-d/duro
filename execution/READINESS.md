# Готовность исполнения объектов

[Эпик #4](https://github.com/duro-d/duro/issues/4) · [Подключение хранения](INTEGRATION.md) · [Сборка](README.md) · [Измерения](bench/REPORT.md)

**Статус.** [Контракт v0](../api/README.md) принят. Семь RPC WorkerService и пять RPC ExecutionStateService проверены с адаптером. [Интеграция с PostgreSQL](../storage/e2e/results/README.md) прошла для HRW и load. [Общий стенд](../deploy/README.md) проверяет отказ владельца и primary. Ниже сохранены исходные измерения независимой проверки. Полная приёмка требует #18 и #19.

Границы ответственности заданы [планом](../docs/wiki/Development-Plan.md), [RFC 002](../docs/rfc/002-object-execution.md) и [контрактом](../api/execution-state.md).

## Как повторить

Команды из `execution`. В таблицах **Rust** означает весь набор ниже. Для отдельного теста добавить его имя к команде `cargo test` без `--exact`. **Шлюз**, **Внешний**, **Панель** и **Архив** обозначают группы команд в том же порядке.

```sh
# Rust
cargo fmt --all -- --check
cargo clippy --locked --workspace --all-features --all-targets -- -D warnings
cargo test --locked --workspace --all-features
DURO_TEST_TRANSPORT=duplex cargo test --locked --workspace --all-features
cargo build --locked --bins --all-features
cargo build --locked --release --bin duro-worker
(cd ../api && go test -race ./...)

# Шлюз
python3 e2e/router.py --policy hrw
python3 e2e/router.py --policy load
# Внешний
python3 e2e/external.py --policy hrw --policy load
# Панель
python3 e2e/router.py --policy hrw --observe --artifacts results/observed
# Архив
python3 bench/report.py bench/raw
python3 bench/report.py bench/verification/tcp
python3 bench/soak_report.py bench/verification/soak
```

Локально прошли все группы, включая fmt, Clippy, обе сборки и проверку Go с детектором гонок. Cargo сообщил по 78 успешных тестов, 0 ошибок. В каждом запуске пропущены три специальных сценария (внешний сервис и две нагрузки) и один автоматически созданный пример deno_core. Внешний тест запущен отдельно, для нагрузки повторён расчёт по архивам. Проверка SIGTERM требует Unix и TCP, в режиме duplex она сразу возвращается. В duplex отключены сетевые пробы процесса, 20 аварийных остановок проходят через IPC.

Исходники тестов — [V8](runtime/tests/contract.rs), [очереди](scheduler/tests/queue.rs), [граница хранения](state/tests/boundary.rs), [нода](tests/worker.rs), [изоляция](tests/worker/objects.rs), [процессы](tests/worker/restarts.rs), [внешний контракт](tests/worker/conformance.rs), [шлюз](e2e/router.py). Модульные тесты находятся рядом с функциями. В каждой строке «проверено» относится к локальному стенду.

## Функциональные требования

| Требование и критерий | Ответственность и код | Команды, тесты и наблюдение | Статус и зависимость |
| --- | --- | --- | --- |
| [FR-01](../docs/wiki/requirements/functional/FR-01.md) Пакет с SHA-256, ESM, точные экспорты, регистрация без init | [Package::check, check_imports](runtime/src/lib.rs), [handler](runtime/src/bootstrap.js), [register_type](state/src/stand/placement.rs), [program](src/execute.rs) | Rust, Шлюз. `registration_checks_esm_and_exact_manifest_without_running_init`, `evicted_state_and_bundle_reload_the_pinned_version`. Аукцион и квота загружены на работающих нодах. Повтор успешен, конфликт 409, исправленный пакет принят, после вытеснения загружена версия 1. | Проверено. Неизменность регистрации на диске за #5. |
| [FR-02](../docs/wiki/requirements/functional/FR-02.md) Конкурентное создание, атомарный init, отсутствие частичной публикации | [create_object](src/service.rs), [reserve, abandon](state/src/stand/placement.rs), [commit](state/src/stand/execution.rs) | Rust, Шлюз. `validation_pinning_creation_and_identity`, `rejected_init_and_lost_init_reply`, `objects::timeout_before_init_commit_publishes_neither_object_nor_receipt`, `failed_js_never_publishes_kv_or_receipt`. Два создания дали один результат. Неверный токен отклонён, отказ оставил квитанцию без объекта, повтор после списания не сбросил остаток. | Проверено. Транзакция и восстановление резерва в БД за #5. |
| [FR-03](../docs/wiki/requirements/functional/FR-03.md) ID, тип, версия и методы без JS | [describe_object](state/src/stand/placement.rs) через PlacementService | Внешний, Шлюз. `conformance::external_storage_wire_contract` получает описание при закрытом источнике до активации цели. `exercise` сверяет 404 и неизменность версии 1 и методов после регистрации версии 2, переноса и остановки. | Проверено на границе. Чтение выполняют шлюз и #5. |
| [FR-04](../docs/wiki/requirements/functional/FR-04.md) Последовательность, Promise, локальные копии, атомарный ответ и повтор | [Transaction::change, finish](runtime/src/storage.rs), [execute, prepare](src/execute.rs), [same](state/src/stand/compare.rs) | Rust, Внешний. `local_storage`, `only_json_results_and_rejections_are_prepared`, `concurrent_spend_replay_and_auction`, `failed_js_never_publishes_kv_or_receipt`. Различаются null, отсутствие и удаление. Ошибки сериализации откатывают записи. Совпадающие повторы списали один раз, отказ и чтение повторяются, разные числа выше 2⁵³ дают конфликт. | Проверено. Долговечность ответа и KV за #5. |
| [FR-05](../docs/wiki/requirements/functional/FR-05.md) Одно актуальное KV без исполнения | [read_object](state/src/stand/placement.rs), [commit](state/src/stand/execution.rs) | Rust, Внешний, Шлюз. `objects::read_during_commit_sees_one_complete_version` проверяет старый и новый наборы ключей по разные стороны записи и UNAVAILABLE. Чтение доступно при drain и после гибели владельца. | Проверено на границе. Подтверждённое чтение с primary за #5. |
| [FR-06](../docs/wiki/requirements/functional/FR-06.md) Готовность, ёмкость, нагрузка, обе политики | [supervise](src/discovery.rs), [poll_worker, confirm_assignments](src/service.rs), [Window::close](src/load.rs) | Rust, Шлюз, Панель. `load::tests::sample_clips_ongoing_slots_and_only_keeps_the_hottest_sixteen`, `readiness_health_load_and_metrics_have_bounded_labels`. До первого окна нет выборки, затем до 16 ID. Обе политики меняют владельца через переход. | Совместимость проверена. Сравнение дисбаланса и скорости за маршрутизацией и #19. |
| [FR-07](../docs/wiki/requirements/functional/FR-07.md) Перенос под нагрузкой, потеря источника, отзыв поколения | [drain](src/service.rs), [Registry::close, settle](src/registry.rs), [begin, fence, finish](state/src/stand/transfers.rs) | Rust, Шлюз. `drain_rejects_queue_but_allows_the_started_attempt_to_finish`, `incomplete_commit_blocks_only_one_object_and_its_drain`, `expiry_and_controller_rollover_during_activation_require_a_new_target`. Проверены отмена очереди, блокировка DRAINED и смена цели. Первые две остановки ниже происходят во время переноса. | Проверено. Ограничение частоты переносов за контроллером, подтверждение отзыва за #5. |
| [FR-08](../docs/wiki/requirements/functional/FR-08.md) FIFO, справедливость, лимиты и возврат после перегрузки | [admit, dispatch](scheduler/src/lib.rs), [Cache::put](src/cache.rs), [begin_commit](src/registry.rs) | Rust, Архив. `rotation_and_fifo_are_independent_of_poll_order`, `full_limits_and_admission_recovery`, `overload_and_cancellation_preserve_capacity_for_a_cold_id`. Все 12 000 соседних вызовов прошли при перегрузке, p99 33,63 мс. Последний ответ через 314,21 мс после конца потока. | Проверено на измеренном интервале. Полный профиль за #19. |
| [FR-09](../docs/wiki/requirements/functional/FR-09.md) Остановка до и после записи, повтор и новый вызов | [activate, barrier, resolve](src/execute.rs), [authorize](state/src/stand/execution.rs) | Rust, Шлюз. `restarts::ten_process_losses_before_and_ten_after_commit`, `lease_fences_a_delayed_source_even_when_it_still_has_the_object`. Для каждого ID повтор дал 7 и новое списание 6. В шлюзе контроллер сам восстановил запись с прежним ID объекта. | Проверено с адаптером. Реальные времена до долговечного ответа за #18. |
| [FR-10](../docs/wiki/requirements/functional/FR-10.md) Жизнеспособность, готовность и видимые отказы | [probes](src/main.rs), [Metrics::new](src/metrics.rs), [Observer.check](observability/live.py) | Rust, Панель. `http_probes_follow_readiness_without_disabling_diagnostics`, `restarts::loss_of_the_confirmed_boundary_changes_readiness_and_stops_renewal`. При остановке etcd обе ноды дали 503 на readyz и 200 на healthz, затем зарегистрировались снова. | Проверено. Общая панель со статистикой БД зависит от #5. |
| [FR-11](../docs/wiki/requirements/functional/FR-11.md) Опциональный активный пул | [poll_worker, drain_object](src/service.rs), [run](src/main.rs) | Rust. `restarts::sigterm_waits_for_a_dispatched_commit`, `registry::tests::closing_during_first_load_prevents_late_activation`. Начатый commit дождался ответа, поздняя активация не открыла вход. | Проверены точки расширения. Автоматический выбор состава отложен за контроллером. |

Для FR-11 режим участия хранится отдельно от фактической готовности. Контроллер должен прекратить новые назначения, оставить маршруты к ещё обслуживаемым ID, последовательно перенести их и проверить отсутствие владений и неизвестных исходов до возврата в резерв. При устаревшей выборке или нехватке ёмкости вывод откладывается. Отказ при выводе обрабатывается по FR-09. Сам SIGTERM не заменяет перенос.

## Нефункциональные требования

| Требование и критерий | Ответственность и код | Команды, тесты и наблюдение | Статус и зависимость |
| --- | --- | --- | --- |
| [NFR-01](../docs/wiki/requirements/nonfunctional/NFR-01.md) Один активный метод, порядок до разрешения записи | [scheduled](src/lib.rs), [settle](src/registry.rs), [resolve](state/src/stand/execution.rs) | Rust. `objects::reactivation_and_invoke_wait_for_the_same_commit`, `a_disconnected_client_cannot_release_an_in_flight_commit`, `absence_is_a_fence_even_when_the_commit_is_still_on_the_wire`, `registry::tests::an_unknown_commit_survives_sweeps_and_cannot_clear_a_later_attempt`. Поздний ответ не разблокировал следующую попытку. | Проверено локально. Сериализация в БД за #5. |
| [NFR-02](../docs/wiki/requirements/nonfunctional/NFR-02.md) Сохранность при отказе исполнителя, primary или VM | [resolve](src/execute.rs), [fence](state/src/stand/transfers.rs) | Rust, Шлюз. `restarts::ten_process_losses_before_and_ten_after_commit`, `primary_loss_cannot_turn_an_unconfirmed_write_into_success`. В тесте 10+10 истечение аренды моделируется. Ниже приведено отдельное время восстановления через шлюз. | Частично. Ориентиры 30 с для ноды и 60 с для primary и VM до долговечного ответа проверяются в #18. |
| [NFR-03](../docs/wiki/requirements/nonfunctional/NFR-03.md) Код, квитанции без TTL, холодный старт | [program, load](src/execute.rs), [lookup](state/src/stand/mod.rs) | Rust, Внешний. `evicted_state_and_bundle_reload_the_pinned_version`, `rejected_init_retains_receipt_without_object_and_allows_new_id`. После смены ноды старое чтение и отказ воспроизведены. | Частично. Хранение PostgreSQL, нехватка диска, перезапуск БД и стоимость квитанций за #5. |
| [NFR-04](../docs/wiki/requirements/nonfunctional/NFR-04.md) Бюджеты и срок до commit | [Config::default](src/lib.rs), [Snapshot::apply](runtime/src/storage.rs), [run](runtime/src/engine.rs), [call](state/src/client.rs) | Rust, Архив. `component_byte_limits_include_manifest_and_quotes`, `full_snapshot_round_trips_and_rejects_an_extra_byte`, `external_buffers_have_an_independent_per_invocation_limit`, `wire_deadline_during_commit_does_not_confirm_a_handler_timeout`, `registry::tests::metadata_pressure_rejects_work_before_the_write`. Снимок 1 МиБ проходит, превышение отклоняется. | Проверено локально. Внешнюю JSON-обёртку ограничивает шлюз, реальные лимиты контейнера задаёт стенд. |
| [NFR-05](../docs/wiki/requirements/nonfunctional/NFR-05.md) Масштабирование при заданных p99 и доле ошибок | [measured_profiles](tests/worker/profiles.rs), [sustained_worker_load](tests/worker/soak.rs) | Архив. `profiles::measured_profiles` и `soak::sustained_worker_load` запускались отдельно по [методике](bench/README.md). На TCP 6000 из 6000 штатных запросов, при длительной нагрузке сверены 98 132 изменения. | Диагностика. В #19 до сравнения нужны цели, 100 тыс. объектов, 10 тыс. активных, 80/20 изменений и чтений, обе политики, 1/2/4 ноды, перекос и отказы, ≥3 повтора по ≥5 мин после 60 с прогрева. |
| [NFR-06](../docs/wiki/requirements/nonfunctional/NFR-06.md) Одно доверенное приложение, локальность данных | [bootstrap](runtime/src/bootstrap.js), [evaluate](runtime/src/engine.rs) | Rust, Шлюз. `only_current_storage_for_init_and_methods`, `objects::identical_keys_and_request_ids_are_local_to_the_object`, `detached_jobs_cannot_change_a_finished_call`. Одинаковые ключи и ID дали разные локальные значения. Без токена получен 401. | Проверено в модели MVP. Изоляция приватной сети за развёртыванием. |
| [NFR-07](../docs/wiki/requirements/nonfunctional/NFR-07.md) Воспроизводимый запуск и несколько экземпляров | [run](src/main.rs), [exercise](e2e/router.py) | Шлюз, Панель. `exercise` запускает две ноды с уникальными UUID, шлюз и etcd, затем проверяет завершение оставшейся ноды. | Частично. Полный Compose, постоянные тома, Patroni, кворум и ≥3 VM требуют инфраструктуры и #5. |
| [NFR-08](../docs/wiki/requirements/nonfunctional/NFR-08.md) JSON, ограниченные метки, графики и отказы | [Event::record, metrics](src/metrics.rs), [Observer.check_recovery](observability/live.py) | Rust, Панель. `readiness_health_load_and_metrics_have_bounded_labels`, `exercise`. Сопоставлены request_id, поколение и transition_id, проверено отсутствие тестовых секретов и данных участника аукциона. 21 запрос вернул конечные значения. | Проверено для исполнителя и связи с контроллером. Метрики хранения за #5. |
| [NFR-09](../docs/wiki/requirements/nonfunctional/NFR-09.md) Независимая сборка и воспроизводимые отказы | [Client](state/src/client.rs), [Stand](state/src/stand/mod.rs) | Rust, Внешний. `conformance::proposed_storage_wire_contract`, `failures_on_each_side_of_commit_have_distinct_resolutions`. Проверены обе стороны записи, сервер заменяется через адрес. | Проверено локально. Общие испытания трёх модулей с реальной БД за #18 и #19. |
| [NFR-10](../docs/wiki/requirements/nonfunctional/NFR-10.md) Инструкции, RFC, единые схемы и пример | [WorkerService](src/service.rs), [инструкции](INTEGRATION.md), [пример](README.md#через-публичный-шлюз) | Rust, Внешний, Шлюз. `examples_are_real_esm_bundles`, `conformance::external_storage_wire_contract`, Go race. Оба приложения загружены без изменения ядра. | Инструкции проверены с адаптером. Согласование #2 и #7, первый вызов с #5 и его срок остаются за командой. |

## Проверка архитектуры

- В #52 добавлены отдельный лимит внешних буферов и проверка завершения Promise. В #50 проверяем ровно два экспорта ESM (`init` и `methods`), включая отклонение лишнего default. Предлагаем закрепить эту строгость при согласовании #7. На isolate действуют 64 МиБ кучи с запасом на завершение и 64 МиБ внешних буферов. Это не предел RSS.
- По умолчанию четыре слота, 100 ожидающих на ID и 1000 на ноду. Бюджеты кода, KV, назначений и незавершённых записей составляют 64, 256, 128 и 64 МиБ соответственно. На горячие ID выделено около 8 МиБ в окне. При насыщении учёта новые ID могут не попасть в выборку до следующего окна. [Настройки](README.md#конфигурация) и [размеры данных](INTEGRATION.md#обязательства-хранения).
- После потери ответа чужая квитанция не подтверждает исход. Проверка `resolving_a_lost_attempt_does_not_confuse_a_different_winner` отличает разрешение от обычного конфликта. При некорректном снимке, квитанции или неполном переходе исполнитель отказывает до использования данных. См. `execute::ambiguous_json_from_storage_never_enters_a_snapshot_or_receipt` и `client::drain_requires_a_consistent_grant_for_the_recorded_phase`.
- Проверены срок после декодирования ответа (`client::a_late_ready_future_does_not_extend_the_rpc_deadline`), отмена до и после старта (`admission_cancellation_deadline_and_drain_are_distinct`, `cancellation_of_caller_keeps_inflight_commit_serialized`), освобождение метаданных и прогресс фонового разрешения (`registry::tests::slow_resolutions_cannot_starve_the_next_batch`). Сетевой таймаут записи сохраняет барьер.

## Шлюз и восстановление

Одна машина, Go 1.27.1, два процесса Rust, отдельный адаптер, etcd 3.6.5. Внешний режим использует адрес отдельно запущенного адаптера. В каждом прогоне получены все 96 остатков от 104 до 9 без повторного списания, 9 интервалов вызовов пересекли запрос переноса. Поколения 1 → 2 → 3. На цели счётчик загрузки KV увеличился на 12 байт. Пауза ниже означает максимальный промежуток между успешными ответами потока. Задержки включают повторы. Восстановление измерено от остановки владельца до ответа на изменение.

| [Архив](bench/verification/gateway) | Перенос, мс | Пауза, мс | p95 / p99, мс | Повторы после 503 | Восстановление, с |
| --- | ---: | ---: | ---: | ---: | ---: |
| [HRW](bench/verification/gateway/hrw/scenarios.json) | 823,370 | 822,429 | 850,370 / 870,431 | 64 | 8,580 |
| [Load](bench/verification/gateway/load/scenarios.json) | 823,134 | 824,444 | 848,963 / 867,321 | 64 | 9,493 |
| [Внешний HRW](bench/verification/gateway/external/hrw/scenarios.json) | 827,341 | 830,923 | 855,899 / 876,526 | 64 | 9,520 |
| [Внешний Load](bench/verification/gateway/external/load/scenarios.json) | 828,833 | 824,947 | 851,982 / 862,629 | 64 | 9,485 |
| [HRW с мониторингом](bench/verification/gateway/observed/hrw/scenarios.json) | 417,404 | 417,919 | 437,681 / 458,930 | 32 | 7,147 |

В каждом каталоге `transfer.json` хранит отдельные попытки логических операций с числом повторов. [Grafana](bench/verification/gateway/observed/hrw/dashboard.json) вернула данные для 16 панелей с двух целей. Prometheus обнаружил падение и активацию на оставшейся ноде. Одиночные прогоны не позволяют ранжировать политики. Долговечность, HA и масштабирование требуют [отдельной приёмки](INTEGRATION.md#решения-и-системная-приёмка).
