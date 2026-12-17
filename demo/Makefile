.DEFAULT_GOAL := help
commands := help up down reset status create spend read auction bid close owner move kill heal logs play
.PHONY: $(commands) test web

# Передаём имена аргументов для проверки опечаток. Значения Make экспортирует сам.
export DEMO_ARGS := $(foreach key,$(.VARIABLES),$(if $(filter command,$(origin $(key))),$(key)))

$(commands):
	@python3 -B cli.py $@

web:
	@python3 -B web.py

test:
	@python3 -B -m unittest discover -v
