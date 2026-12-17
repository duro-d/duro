import io
import json
import unittest
from unittest.mock import Mock, call, patch
from urllib.error import URLError

import actions


def lines(*records):
    return "\n".join(json.dumps(record) for record in records)


class ActionsTest(unittest.TestCase):
    def setUp(self):
        self.stand = Mock(url="http://127.0.0.1:8080/v1/", token="secret")
        self.compose = self.stand.compose
        self.output = self.replace("sys.stdout", io.StringIO())
        self.request = self.replace("actions.request")
        self.replace("routing.e2e.run.time.sleep")

    def replace(self, *args):
        patcher = patch(*args)
        self.addCleanup(patcher.stop)
        return patcher.start()

    def test_retry_reuses_generated_id_and_separates_receipt_from_read(self):
        replies = iter([(503, '{"code":"UNAVAILABLE"}'), (503, '{"code":"OVERLOADED"}'),
                        (200, '{"result":{"remaining":7}}'), (200, '{"kv":{"remaining":5}}')])

        def send(url, body, token):
            if url.endswith("/invoke"):
                self.assertIn("ID=" + body["request_id"], self.output.getvalue())
            return next(replies)

        self.request.side_effect = send
        actions.run(self.stand, "spend", {})
        first, second, third, read = self.request.call_args_list
        self.assertEqual(first, second)
        self.assertEqual(second, third)
        self.assertEqual(first.args[1]["argument"], {"amount": 3})
        self.assertEqual(read, call(self.stand.url + "read", {"object_id": "q"}, "secret"))
        self.assertEqual(self.output.getvalue().count("Повторяем invoke с тем же ID="), 1)
        self.assertIn("invoke OK через", self.output.getvalue())
        self.assertRegex(self.output.getvalue(), r'Квитанция .*"remaining": 7.*\nread .*"remaining": 5')

    def test_refused_connection_fails_fast(self):
        self.request.side_effect = URLError(ConnectionRefusedError())
        with self.assertRaisesRegex(RuntimeError, "make up"):
            actions.run(self.stand, "read", {})
        self.request.assert_called_once()

    def test_bad_reply_shape_fails_without_exposing_payload_or_retrying(self):
        for status, body in [(200, '["secret"]'), (200, '{"result":null}'), (503, '["secret"]')]:
            with self.subTest(status=status, body=body):
                self.request.reset_mock()
                self.request.return_value = status, body
                with self.assertRaises(RuntimeError) as caught:
                    actions.run(self.stand, "spend", {"ID": "first"})
                self.assertNotIn("secret", str(caught.exception))
                self.request.assert_called_once()

    def test_no_retry_for_conflict_rejection_or_unknown_failure(self):
        for status, code in [(409, "REQUEST_ID_CONFLICT"), (422, "DOMAIN_REJECTED"),
                             (504, "EXECUTION_TIMEOUT"), (503, "UNKNOWN")]:
            with self.subTest(status=status):
                self.request.reset_mock()
                self.request.return_value = status, json.dumps({"code": code})
                with self.assertRaisesRegex(RuntimeError, f"HTTP {status} {code}"):
                    actions.run(self.stand, "spend", {"ID": "first", "AMOUNT": "4"})
                self.request.assert_called_once_with(self.stand.url + "invoke", dict(
                    object_id="q", request_id="first", argument={"amount": 4}, method="spend"), "secret")

    def test_create_registers_matching_fixture(self):
        for command, kind, obj, data in [("create", "quota", "q", {"limit": 10}),
                                          ("auction", "auction", "a", {"startPrice": 100})]:
            self.request.reset_mock()
            manifest = actions.package(kind, actions.METHODS[kind])["manifest"]
            self.request.side_effect = [(200, json.dumps(manifest)),
                                        (200, json.dumps({"object_id": obj})), (200, '{"kv":{}}')]
            actions.run(self.stand, command, {})
            register, create, read = self.request.call_args_list
            self.assertEqual(register.args[1]["manifest"]["type"], kind)
            self.assertEqual(create.args[1], dict(
                type=kind, version="1", object_id=obj, request_id="init", input=data))
            self.assertEqual(read.args[1], {"object_id": obj})

    def test_registration_must_confirm_package_digest_before_create(self):
        manifest = actions.package("quota", actions.METHODS["quota"])["manifest"]
        self.request.return_value = (200, json.dumps(dict(manifest, sha256="0" * 64)))
        with self.assertRaisesRegex(actions.ApiError, "SHA-256"):
            actions.run(self.stand, "create", {})
        self.request.assert_called_once()
        self.request.reset_mock()
        with patch("actions.package", return_value=dict(manifest=manifest, bundle="YWJj")):
            with self.assertRaisesRegex(actions.ApiError, "SHA-256"):
                actions.run(self.stand, "create", {})
        self.request.assert_not_called()

    def test_compute_package_and_empty_initial_input(self):
        package = actions.bundle("compute")
        manifest = package["manifest"]
        self.assertEqual(manifest["methods"], ["step", "getSummary"])
        self.request.side_effect = [(200, json.dumps(manifest)), (200, '{"object_id":"c"}')]
        registered = actions.write(self.stand, "compute", "c", {"ID": "init"})
        self.assertEqual(registered, package)
        self.assertEqual(self.request.call_args.args[1], dict(
            object_id="c", type="compute", version="1", request_id="init", input={}))

    def test_kill_uses_fresh_read_only_call_and_latest_worker_start(self):
        self.replace("actions.secrets.token_hex").return_value = "fresh"
        self.request.side_effect = [(200, '{"type":"auction","methods":["getSummary"]}'),
                                    (200, '{"result":{"price":100}}')]
        event = dict(operation="invoke", code="OK", object_id="lot", request_id="owner-fresh",
                     worker_id="second", epoch=8)
        self.compose.side_effect = [
            lines(dict(event, request_id="old", worker_id="first"),
                  dict(event, code="UNAVAILABLE", worker_id="first"), event),
            lines(dict(operation="start", worker_id="second"), dict(operation="start", worker_id="first")),
            lines(dict(operation="start", worker_id="second")), "", "",
        ]
        actions.run(self.stand, "kill", {"OBJECT": "lot"})
        self.assertEqual(self.request.call_args_list, [
            call(self.stand.url + "describe", {"object_id": "lot"}, "secret"),
            call(self.stand.url + "invoke", dict(object_id="lot", request_id="owner-fresh",
                                                method="getSummary", argument=None), "secret")])
        self.assertEqual(self.compose.call_args_list[-2].args[:3], ("exec", "-T", "worker1"))
        self.assertEqual(self.compose.call_args_list[-1], call("kill", "worker2"))

    def test_kill_refuses_to_stop_last_ready_worker(self):
        self.replace("actions.owner").return_value = "worker1", 1
        self.compose.side_effect = RuntimeError("worker2 is stopped")
        with self.assertRaisesRegex(RuntimeError, "worker2 не готов"):
            actions.run(self.stand, "kill", {})
        self.compose.assert_called_once()
        self.assertEqual(self.compose.call_args.args[:3], ("exec", "-T", "worker2"))
        self.assertTrue(self.compose.call_args.args[-1].endswith("/readyz"))

    def test_move_retries_same_target_and_checks_epoch(self):
        self.replace("actions.owner").side_effect = [("worker1", 1), ("worker2", 1)]
        self.compose.side_effect = ["", lines(dict(operation="start", worker_id="second")),
                                    "HTTP/1.1 503", "HTTP/1.1 204"]
        with self.assertRaisesRegex(RuntimeError, "epoch больше 1"):
            actions.run(self.stand, "move", {})
        first, second = self.compose.call_args_list[-2:]
        self.assertEqual(first, second)
        self.assertEqual(json.loads(first.args[-1]), {"object_id": "q", "target": "second"})

    def test_heal_starts_only_exited_workers(self):
        self.compose.side_effect = ["worker2\npg1\n", "", "", ""]
        actions.run(self.stand, "heal", {})
        actions.run(self.stand, "heal", {})
        starts = [item for item in self.compose.call_args_list if item.args[0] == "start"]
        self.assertEqual(starts, [call("start", "worker2")])

    def test_logs_filters_by_object_and_id_without_printing_secrets(self):
        row = dict(time="2026-12-17T09:17:45Z", operation="invoke", object_id="q", request_id="one",
                   code="UNAVAILABLE", worker_id="old", epoch=1, token="secret")
        self.compose.side_effect = [
            lines(dict(operation="start", worker_id="old"), dict(operation="start", worker_id="new")),
            lines(dict(operation="start", worker_id="second")),
            lines(*[row] * 30, dict(row, object_id="a"), dict(row, request_id="two"),
                  dict(row, code="OK", worker_id="second", epoch=2)),
        ]
        actions.run(self.stand, "logs", {"ID": "one"})
        self.assertEqual(self.output.getvalue().split(), [
            "09:17:45", "invoke", "one", "UNAVAILABLE", "×30", "worker1", "epoch", "1",
            "09:17:45", "invoke", "one", "OK", "worker2", "epoch", "2"])

    def test_transfer_log(self):
        self.compose.side_effect = [lines(dict(operation="start", worker_id="x")),
                                    lines(dict(operation="start", worker_id="y")),
                                    lines(dict(object_id="q", status="OK", epoch=2, reason="plan-manual",
                                               source="x", target="y"))]
        actions.run(self.stand, "logs", {})
        self.assertEqual(self.output.getvalue().split(), [
            "transfer", "plan-manual", "OK", "worker1", "→", "worker2", "epoch", "2"])
