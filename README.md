# Duro

Распределённая платформа долговечных объектов для highload-приложений. Разработчик загружает JavaScript-код и вызывает методы по постоянному ID; платформа управляет размещением, сохранением состояния и восстановлением после отказов.

Три модуля работают вместе на локальном стенде. Проверка на независимых VM и сравнительные измерения производительности остаются в [#18](https://github.com/duro-d/duro/issues/18) и [#19](https://github.com/duro-d/duro/issues/19).

## Быстрый запуск

```sh
export DURO_TOKEN=$(openssl rand -hex 32)
export DURO_CONTROLLER_TOKEN=$(openssl rand -hex 32)
docker compose up --build --wait --wait-timeout 240
curl -fsS http://127.0.0.1:8080/readyz
```

[Стенд, примеры вызовов и остановка](deploy/README.md) · [Grafana](http://127.0.0.1:3000/d/duro-storage) · [Prometheus](http://127.0.0.1:9090/targets)

Для проверки отказов на отдельном временном стенде выполни `python3 deploy/check.py`. Для полного локального набора с Go и Rust выполни `bash deploy/acceptance.sh`.

## Документация

- [Общий контракт v0](api/README.md)
- [Результаты и границы приёмки](docs/wiki/Acceptance.md)
- [Обзор документации](docs/wiki/Home.md)
- [Технические решения MVP](docs/wiki/Technical-Decisions.md)
- [Архитектура](docs/wiki/Architecture-MVP.md)
- [Требования к highload](docs/wiki/requirements/nonfunctional/NFR-05.md)
