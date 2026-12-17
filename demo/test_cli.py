import io
import json
import os
from pathlib import Path
import shutil
import subprocess
import tempfile
import unittest
from unittest.mock import call, patch

import cli


class CliTest(unittest.TestCase):
    @patch("cli.run")
    def test_play_preserves_json_and_uses_selected_object(self, run):
        stand = object()
        lines = [
            "use c",
            "register TYPE=counter FILE='my files/counter.js' METHODS=add,value",
            """create TYPE=counter INPUT='{"start": 1}'""",
            "describe",
            """invoke METHOD=add ARG='{"by": 2, "tag": "$a=b"}' ID=inc1""",
            "invoke OBJECT=d METHOD=value",
            "read",
            "use",
            "create LIMIT=3",
            "exit",
        ]
        with patch("builtins.input", side_effect=lines), patch("sys.stdout", io.StringIO()):
            cli.play(stand)
        self.assertEqual(run.call_args_list, [
            call(stand, "register", dict(TYPE="counter", FILE="my files/counter.js", METHODS="add,value")),
            call(stand, "create", dict(TYPE="counter", OBJECT="c", INPUT='{"start": 1}')),
            call(stand, "describe", dict(OBJECT="c")),
            call(stand, "invoke", dict(OBJECT="c", METHOD="add", ARG='{"by": 2, "tag": "$a=b"}', ID="inc1")),
            call(stand, "invoke", dict(OBJECT="d", METHOD="value")),
            call(stand, "read", dict(OBJECT="c")),
            call(stand, "create", dict(LIMIT="3")),
        ])

    @patch("cli.run")
    def test_required_arguments_and_incompatible_options(self, run):
        for command, options, missing in [
            ("register", dict(FILE="c.js", METHODS="add"), "TYPE"),
            ("register", dict(TYPE="counter", METHODS="add"), "FILE"),
            ("register", dict(TYPE="counter", FILE="c.js"), "METHODS"),
            ("create", dict(TYPE="counter"), "OBJECT"),
            ("create", dict(TYPE="counter", OBJECT="c", LIMIT="10"), "LIMIT"),
            ("create", dict(INPUT="{}"), "TYPE"),
            ("create", dict(VERSION="1", LIMIT="5"), "TYPE"),
            ("describe", {}, "OBJECT"),
            ("invoke", dict(METHOD="add"), "OBJECT"),
            ("invoke", dict(OBJECT="c"), "METHOD"),
            ("invoke", dict(OBJECT="c", METHOD=" "), "METHOD"),
            ("invoke", dict(OBJECT="c", METHOD="add", ARGS="null"), "ARGS"),
        ]:
            with self.subTest(command=command, options=options), self.assertRaisesRegex(ValueError, missing):
                cli.execute(None, command, options)
        run.assert_not_called()

    def test_duplicate_option_is_rejected(self):
        with self.assertRaisesRegex(ValueError, "ARG"):
            cli.parse_options(["ARG=null", "ARG=2"])

    @patch("cli.run")
    def test_owner_commands_verify_builtin_type(self, run):
        for command in ("owner", "move", "kill"):
            with self.subTest(command=command):
                cli.execute(None, command, {}, selected="c")
                run.assert_called_with(None, command, {"OBJECT": "c"}, verify_type=True)


class MakeTest(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.demo = Path(temp.name)
        for name in ("Makefile", "cli.py"):
            shutil.copyfile(Path(__file__).with_name(name), self.demo / name)
        # Настоящий Make и CLI с заглушкой на границе стенда.
        (self.demo / "stand.py").write_text("class Stand: pass\n")
        (self.demo / "actions.py").write_text(
            "import json\ndef run(stand, command, options): print(json.dumps([command, options]))\n")

    def make(self, *args, **env):
        result = subprocess.run(
            ["make", "-s", *args], cwd=self.demo, capture_output=True, text=True,
            env={"PATH": os.environ["PATH"], "PYTHONUTF8": "1", **env})
        self.assertEqual(result.returncode, 0, result.stderr)
        return json.loads(result.stdout)

    def test_path_and_json_reach_actions_without_make_expansion(self):
        path = "dir with spaces/$counter #1.js"
        data = r'{"tag":"$X $(HOME) $$ #1","text":"a\nb=c"}'
        self.assertEqual(self.make("register", "TYPE=counter", "FILE=" + path, "METHODS=add,value", "VERSION=2"),
                         ["register", dict(TYPE="counter", FILE=path, METHODS="add,value", VERSION="2")])
        self.assertEqual(self.make("create", "TYPE=counter", "OBJECT=c", "INPUT=" + data),
                         ["create", dict(TYPE="counter", OBJECT="c", INPUT=data)])
        self.assertEqual(self.make("invoke", "OBJECT=c", "METHOD=add", "ARG=" + data, "ID=$id"),
                         ["invoke", dict(OBJECT="c", METHOD="add", ARG=data, ID="$id")])
        self.assertEqual(self.make("invoke", "OBJECT=c", "METHOD=add", "ARG=@" + path),
                         ["invoke", dict(OBJECT="c", METHOD="add", ARG="@" + path)])

    def test_environment_cannot_select_type_or_supply_generic_arguments(self):
        env = dict(TYPE="other", VERSION="3", INPUT="bad", OBJECT="q2", LIMIT="8", ID="old")
        self.assertEqual(self.make("create", "LIMIT=4", **env),
                         ["create", dict(OBJECT="q2", LIMIT="4", ID="old")])
        self.assertEqual(self.make("create", "TYPE=counter", "OBJECT=c", **env),
                         ["create", dict(TYPE="counter", OBJECT="c")])
        self.assertEqual(self.make("describe", "OBJECT=c"), ["describe", dict(OBJECT="c")])
        self.assertEqual(self.make("invoke", "OBJECT=c", "METHOD=value", ARG="bad", ID="old"),
                         ["invoke", dict(OBJECT="c", METHOD="value")])
