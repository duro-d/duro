.DEFAULT_GOAL := help
commands := help up down reset status register create describe invoke spend read auction bid close owner move kill heal logs play
.PHONY: $(commands) test web

# CLI проверяет имена аргументов. В JSON, путях и идентификаторах сохраняем $ буквально.
DEMO_ARGS := $(foreach key,$(.VARIABLES),$(if $(filter command,$(origin $(key))),$(key)))
literal_args := $(filter TYPE VERSION FILE METHOD METHODS OBJECT ID INPUT ARG BIDDER,$(DEMO_ARGS))
$(foreach key,$(literal_args),$(eval override $(key) := $$(value $(key))))
export DEMO_ARGS $(literal_args)

$(commands):
	@python3 -B cli.py $@

web:
	@python3 -B web.py

test:
	@python3 -B -m unittest discover -v
