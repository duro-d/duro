import json
import os
from pathlib import Path
import subprocess
import tempfile
import unittest
from unittest.mock import Mock, patch

import logs
import stand


class StandTest(unittest.TestCase):
    def setUp(self):
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.file = Path(folder.name) / ".stand.json"
        self.services = {"router": {"ports": [{"host_ip": "127.0.0.1"}], "command": ["-policy=load"]}}
        self.cached = False
        self.loki = ""
        self.calls = []

        def docker(cmd, **kwargs):
            if cmd[1] == "image":
                return subprocess.CompletedProcess(cmd, int(not self.cached))
            self.calls.append((cmd, kwargs))
            if cmd[-2:] == ["--quiet", "loki"]:
                return subprocess.CompletedProcess(cmd, 0, self.loki)
            return subprocess.CompletedProcess(cmd, 0, json.dumps({"services": self.services}))

        addresses = [f"127.0.0.1:{port}" for port in (5001, 5002, 5003)]
        for mock in (patch.object(stand, "CONFIG", self.file), patch.object(stand, "ports", return_value=addresses),
                     patch.dict(os.environ, IMAGES_FROM="", COMPOSE_PROJECT_NAME="other"),
                     patch("subprocess.run", side_effect=docker), patch("builtins.print")):
            mock.start()
            self.addCleanup(mock.stop)

    def test_require_setup(self):
        env = stand.Stand()
        env.status()
        for operation in (env.down, env.reset, lambda: env.url, lambda: env.token, lambda: env.compose("kill")):
            with self.assertRaisesRegex(RuntimeError, "make up"):
                operation()
        self.assertFalse(self.calls)
        self.assertFalse(self.file.exists())

    def test_cached_restart(self):
        stand.Stand().up()
        self.assertIn("--build", self.calls[1][0])
        self.assertEqual(self.file.stat().st_mode & 0o777, 0o600)
        self.cached = True
        env = stand.Stand()
        env.down()
        self.assertEqual(self.calls[-1][0][-1], "down")
        stand.Stand().up()
        self.assertEqual(self.calls[-2][0][-6:-3], ["--no-build", "--pull", "never"])
        self.assertEqual(stand.Stand().token, env.token)
        self.assertEqual(stand.Stand().url, "http://127.0.0.1:5001/v1/")

    def test_reset_uses_saved_images_and_project(self):
        with patch.dict(os.environ, IMAGES_FROM="test-build"):
            stand.Stand().up()
        self.calls.clear()
        stand.Stand().reset()
        self.assertEqual(self.calls[0][0][-2:], ["down", "--volumes"])
        self.assertIn("--no-build", self.calls[-2][0])
        project = json.loads(self.file.read_text())["project"]
        for cmd, kwargs in self.calls:
            self.assertEqual(cmd[cmd.index("-p") + 1], project)
            self.assertNotIn("COMPOSE_PROJECT_NAME", kwargs["env"])
            self.assertEqual(json.loads(kwargs["input"])["services"]["router"]["image"], "test-build-router")

    def test_refuse_foreign_project_before_down(self):
        config = stand.new_config()
        for project in ("duro", "duro-demo-" + "0" * 16):
            self.file.write_text(json.dumps(dict(config, project=project)))
            with self.assertRaises(RuntimeError):
                stand.Stand().reset()
        self.assertFalse(self.calls)

    def test_refuse_external_port(self):
        self.services["router"]["ports"][0]["host_ip"] = "0.0.0.0"
        with self.assertRaisesRegex(RuntimeError, "127.0.0.1"):
            stand.Stand().up()
        self.assertEqual(len(self.calls), 1)

    def test_build_failure_shows_cause_without_tokens(self):
        config = stand.new_config()
        failed = subprocess.CompletedProcess([], 1, "worker1: compile failed\n",
            f"router: missing dependency\n{config['token']}\nexit code 1 {config['controller_token']}")
        with patch("subprocess.run", return_value=failed), self.assertRaises(RuntimeError) as caught:
            stand.Stand().compose("up", "--build")
        message = str(caught.exception)
        self.assertIn("compile failed", message)
        self.assertIn("missing dependency", message)
        self.assertIn("exit code 1", message)
        self.assertNotIn(config["token"], message)
        self.assertNotIn(config["controller_token"], message)

    def test_status_in_separate_console_finds_web_dashboard(self):
        stand.new_config()
        env = stand.Stand()
        table = "SERVICE   STATUS\nrouter    Up 1 minute\nloki    Up 1 minute"
        with patch.object(env, "compose", return_value=table), patch("builtins.print") as output:
            env.status()
        self.assertTrue(any(env.grafana_logs in call.args[0] for call in output.call_args_list))

    def test_pull_only_loki_with_saved_images(self):
        self.services["loki"] = {"image": "grafana/loki:test"}
        with patch.dict(os.environ, IMAGES_FROM="cached"):
            env = stand.Stand()
            env.up(logs=True)
        self.assertEqual(self.calls[1][0][-2:], ["pull", "loki"])
        self.assertIn("--no-build", self.calls[2][0])
        self.assertTrue(all("demo/compose.logs.yaml" in cmd for cmd, _ in self.calls))
        self.assertIn("127.0.0.1:5003/d/duro-logs", env.grafana_logs)
        with patch.object(env, "compose", return_value="0.0.0.0:3100"):
            with self.assertRaisesRegex(RuntimeError, "Loki"):
                env.start_logs()

    def test_cached_web_does_not_pull_or_build(self):
        self.services["loki"] = {"image": "grafana/loki:test"}
        self.cached = True
        stand.Stand().up(logs=True)
        self.assertEqual(self.calls[1][0][-6:-3], ["--no-build", "--pull", "never"])
        self.loki = "loki-container-id\n"
        stand.Stand().up()
        self.assertIn("demo/compose.logs.yaml", self.calls[-2][0])

    def test_only_web_configures_load_and_checks_compose_command(self):
        self.cached = True
        env = stand.Stand()
        with patch.dict(os.environ, DURO_POLICY="load"):
            env.up()
        self.assertEqual(env.policy, "hrw")
        self.assertTrue(all("DURO_POLICY" not in opts["env"] for _, opts in self.calls))
        self.calls.clear()
        self.services["loki"] = {"image": "grafana/loki:test"}
        self.services["router"]["command"] = ["-policy=hrw"]
        with self.assertRaisesRegex(RuntimeError, "политика load"):
            env.up(logs=True)
        self.assertEqual(len(self.calls), 1)
        self.services["router"]["command"] = ["-policy=load"]
        env.up(logs=True)
        self.assertEqual(env.policy, "load")
        self.assertTrue(all(opts["env"]["DURO_POLICY"] == "load" for _, opts in self.calls))


class LogsTest(unittest.TestCase):
    @patch("logs.loki")
    def test_saturated_storage_tail_recovers_commit_before_filtered_noise(self, loki):
        cursor = dict.fromkeys(logs.SERVICES, 0)
        env = Mock()

        def entry(index, rpc):
            payload = json.dumps(dict(rpc=rpc, outcome="OK", request_id=f"r-{index}", payload="secret"))
            return f"storage-1 | 2026-01-01T10:01:02.{index:09d}Z {payload}"

        # Весь первый хвост состоит из служебных записей, которые не попадают в Loki.
        rows = [entry(i, "CommitExecution" if i == 135 else "ListPlacements") for i in range(1, 973)]

        def read(*args):
            tail = args.index("--tail")
            return "\n".join(reversed(rows[-int(args[tail + 1]):]))

        env.compose.side_effect = read
        logs.publish(env, "local", cursor)
        self.assertEqual(env.compose.call_count, 2)
        expanded = env.compose.call_args.args
        self.assertEqual(expanded[expanded.index("--tail")+2:], ("storage",))
        values = loki.call_args.args[2]["streams"][0]["values"]
        self.assertEqual([v[1] for v in values], ["storage CommitExecution OK request_id=r-135"])
        self.assertEqual(cursor["storage"], int(values[0][0]) + 972 - 135)

        # Пока источник молчит, достаточно короткого опроса.
        env.compose.reset_mock()
        loki.reset_mock()
        logs.publish(env, "local", cursor)
        env.compose.assert_called_once()
        loki.assert_not_called()

        # В ответах на оба чтения есть одна и та же свежая запись.
        rows.extend(entry(i, "CommitExecution" if i in (1040, 1900) else "ListPlacements")
                    for i in range(973, 1945))
        logs.publish(env, "local", cursor)
        loki.assert_called_once()
        values = loki.call_args.args[2]["streams"][0]["values"]
        self.assertEqual([v[1] for v in values], ["storage CommitExecution OK request_id=r-1040",
                                               "storage CommitExecution OK request_id=r-1900"])
        logs.publish(env, "local", cursor)
        loki.assert_called_once()

    def test_only_controller_reasons_appear_in_transfer_logs(self):
        row = dict(target="new", source="old", status="OK")
        for reason in ("plan-load", "plan-manual", "plan-hrw", "recover"):
            self.assertIn("reason=" + reason, logs.line("router", dict(row, reason=reason)))
        self.assertNotIn("secret", logs.line("router", dict(row, reason="secret")))
        self.assertNotIn("reason=", logs.line("worker1", dict(operation="invoke", reason="recover")))

    @patch("builtins.print")
    @patch("logs.time.monotonic", side_effect=[0, 3, 32])
    @patch("logs.latest", side_effect=RuntimeError)
    def test_warn_only_after_loki_warmup(self, latest, monotonic, output):
        def wait(_):
            if latest.call_count == 1:
                output.assert_not_called()
            else:
                raise StopIteration

        with patch("logs.time.sleep", side_effect=wait), self.assertRaises(StopIteration):
            logs.collect(Mock(), "local")
        self.assertEqual(latest.call_count, 2)
        output.assert_called_once()

    def test_only_selected_fields_and_operations(self):
        row = dict(operation="invoke", object_id="q-test", request_id="first", token="secret",
                   payload={"secret": "secret"}, result={"value": "secret"}, level="secret", error="secret")
        self.assertEqual(logs.line("worker2", row), "worker2 invoke object_id=q-test request_id=first")
        self.assertIsNone(logs.line("storage", dict(rpc="ListPlacements")))
        self.assertIsNone(logs.line("worker1", dict(operation="poll")))
        self.assertEqual(logs.line("storage", dict(rpc="CommitExecution", duration=1067000, outcome="OK")),
                         "storage CommitExecution OK duration_ms=1.067")

    @patch("logs.loki")
    def test_cursor_survives_worker_restart_and_failed_push(self, loki):
        env = Mock()
        cursor = dict.fromkeys(logs.SERVICES, 0)
        first = '2026-01-01T10:01:02.000000001Z {"operation":"invoke","request_id":"one","code":"OK"}'
        env.compose.return_value = f'router-1  | {first}\nworker1-1 | {first}\ninvalid\nother-1 | {first}\n'
        loki.side_effect = RuntimeError
        with self.assertRaises(RuntimeError):
            logs.publish(env, "local", cursor)
        self.assertFalse(any(cursor.values()))
        loki.side_effect = None
        logs.publish(env, "local", cursor)
        batch = loki.call_args.args[2]["streams"]
        self.assertEqual([s["stream"] for s in batch], [{"service_name": "router"}, {"service_name": "worker1"}])
        loki.reset_mock()
        logs.publish(env, "local", cursor)
        loki.assert_not_called()
        env.compose.return_value += 'worker1-1 | 2026-01-01T10:01:02.000000002Z {"operation":"start","worker_id":"new"}\n'
        logs.publish(env, "local", cursor)
        batch = loki.call_args.args[2]["streams"]
        self.assertEqual(batch[0]["values"], [[str(cursor["router"] + 1), "worker1 start worker_id=new"]])
