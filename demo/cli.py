"""Команды локального стенда Duro для Make и интерактивной консоли."""

import os
import shlex
import sys

from actions import run
from stand import Stand


BUILTINS = {
    "create": ("OBJECT", "LIMIT", "ID"),
    "spend": ("OBJECT", "AMOUNT", "ID"),
    "read": ("OBJECT",),
    "auction": ("OBJECT", "PRICE", "ID"),
    "bid": ("OBJECT", "BIDDER", "AMOUNT", "ID"),
    "close": ("OBJECT", "ID"),
    "owner": ("OBJECT",),
    "move": ("OBJECT",),
    "kill": ("OBJECT",),
    "heal": (),
    "logs": ("OBJECT", "ID"),
}
ACTIONS = {
    **BUILTINS,
    "register": ("TYPE", "FILE", "METHODS", "VERSION"),
    "create": (*BUILTINS["create"], "TYPE", "VERSION", "INPUT"),
    "describe": ("OBJECT",),
    "invoke": ("OBJECT", "METHOD", "ARG", "ID"),
}
REQUIRED = {
    "register": ("TYPE", "FILE", "METHODS"),
    "describe": ("OBJECT",),
    "invoke": ("OBJECT", "METHOD"),
}
COMMANDS = {**ACTIONS, "up": (), "down": (), "status": (), "reset": ("CONFIRM",)}


def help_text(interactive=False):
    prefix = "" if interactive else "make "
    print(f"""Duro
  {prefix}up                                  запустить стенд без создания объектов
  {prefix}status                              проверить сервисы и узнать адреса
  {prefix}heal                                вернуть остановленного исполнителя
  {prefix}down                                остановить стенд и сохранить данные
  {prefix}reset CONFIRM=yes                   пересоздать стенд и удалить данные

  {prefix}create OBJECT=q LIMIT=10            создать квоту
  {prefix}spend OBJECT=q AMOUNT=3 ID=s1       списать 3 единицы
  {prefix}auction OBJECT=a PRICE=100          открыть аукцион
  {prefix}bid OBJECT=a BIDDER=Ира AMOUNT=120  сделать ставку
  {prefix}close OBJECT=a                      закрыть аукцион

Свой тип объекта
  {prefix}register TYPE=counter FILE=counter.js METHODS=add,value
  {prefix}create TYPE=counter OBJECT=c INPUT='{{"start":1}}'
  {prefix}describe OBJECT=c
  {prefix}invoke OBJECT=c METHOD=add ARG='{{"by":2}}' ID=inc1
  {prefix}invoke OBJECT=c METHOD=value

По умолчанию VERSION=1, INPUT={{}}, ARG=null. Для JSON из файла
укажите INPUT=@input.json или ARG=@arg.json.

Любой тип объекта
  {prefix}read OBJECT=c                       прочитать состояние объекта
  {prefix}logs OBJECT=c ID=inc1               найти запрос в журнале

Только встроенные типы
  {prefix}owner OBJECT=q                      найти владельца объекта
  {prefix}move OBJECT=q                       передать объект другому исполнителю
  {prefix}kill OBJECT=q                       остановить текущего владельца

Для повтора укажите тот же ID. По умолчанию invoke, spend, bid и close
создают новый ID, а create и auction используют init. Без ID команда logs
покажет до 20 строк журнала по объекту.""")
    if interactive:
        print("use q2 выбирает объект для следующих команд. use возвращает q и a.")
        print("help покажет команды. Для выхода без остановки стенда введите exit.")
    else:
        print("make web открывает демо в браузере. make play запускает консоль. make test запускает тесты.")


def make_options(command):
    names = set(os.getenv("DEMO_ARGS", "").split())
    if command in ("up", "reset", "play"):
        names.discard("IMAGES_FROM")  # Stand читает переменную при запуске.
    # Только прежние команды читают параметры из окружения.
    if command != "create" or "TYPE" not in names:
        names.update(key for key in BUILTINS.get(command, ()) if key in os.environ)
    return {name: os.getenv(name, "") for name in names}


def parse_options(words):
    options = {}
    for word in words:
        key, separator, value = word.partition("=")
        if not separator or not key:
            raise ValueError(f"Укажите параметр в виде ИМЯ=значение вместо {word!r}")
        if key in options:
            raise ValueError(f"Параметр {key} указан дважды")
        options[key] = value
    return options


def execute(stand, command, options, selected=None):
    if command not in COMMANDS:
        raise ValueError(f"Неизвестная команда {command!r}. Список команд покажет help")
    allowed = COMMANDS[command]
    for key, value in options.items():
        if key not in allowed:
            hint = "Допустимы " + ", ".join(allowed) if allowed else "Параметры не нужны"
            raise ValueError(f"У команды {command} нет параметра {key}. {hint}")
        if not value.strip():
            raise ValueError(f"Укажите значение {key}")
    if command in ACTIONS:
        if selected and "OBJECT" in allowed:
            options.setdefault("OBJECT", selected)
        required = REQUIRED.get(command, ())
        if command == "create":
            if "TYPE" in options:
                if "LIMIT" in options:
                    raise ValueError("LIMIT задаёт квоту. Для create с TYPE используйте INPUT")
                required = ("OBJECT",)
            elif "INPUT" in options or "VERSION" in options:
                raise ValueError("Для create с INPUT или VERSION укажите TYPE")
        for key in required:
            if key not in options:
                raise ValueError(f"Для {command} укажите {key}")
        if command in ("owner", "move", "kill"):
            run(stand, command, options, verify_type=True)
        else:
            run(stand, command, options)
    elif command == "reset":
        if options.get("CONFIRM") != "yes":
            raise ValueError("reset удалит данные демо. Для подтверждения укажите CONFIRM=yes")
        stand.reset()
    else:
        getattr(stand, command)()


def play(stand):
    try:
        import readline  # Включает историю команд для input().
    except ImportError:
        pass

    selected = None
    help_text(interactive=True)
    while True:
        try:
            line = input(f"duro[{selected}]> " if selected else "duro> ")
            try:
                words = shlex.split(line)
            except ValueError:
                raise ValueError("Проверьте кавычки и обратные косые черты в команде") from None
            if not words:
                continue
            command, *args = words
            if command in ("exit", "help") and args:
                raise ValueError(f"Команда {command} не принимает параметров")
            if command == "exit":
                return
            if command == "help":
                help_text(interactive=True)
            elif command == "use":
                if args and (len(args) != 1 or not args[0].strip() or "=" in args[0]):
                    raise ValueError("Для выбора объекта введите use q2, для сброса введите use")
                selected = args[0] if args else None
            else:
                execute(stand, command, parse_options(args), selected)
        except EOFError:
            print()
            return
        except KeyboardInterrupt:
            print()
        except (ValueError, RuntimeError, OSError) as exc:
            print(f"Ошибка. {exc}", file=sys.stderr)


def main():
    if len(sys.argv) > 2:
        raise ValueError("Передайте параметры через make, например make create OBJECT=q")
    command = sys.argv[1] if len(sys.argv) == 2 else "help"
    options = make_options(command)
    if command in ("help", "play") and options:
        raise ValueError(f"Команда {command} не принимает параметры {', '.join(options)}")
    if command == "help":
        help_text()
    elif command == "play":
        play(Stand())
    else:
        execute(Stand(), command, options)


if __name__ == "__main__":
    try:
        main()
    except KeyboardInterrupt:
        sys.exit(130)
    except (ValueError, RuntimeError, OSError) as exc:
        sys.exit(f"Ошибка. {exc}")
