import base64
import hashlib
import io
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import Mock, call, mock_open, patch
from urllib.error import HTTPError, URLError

import actions


def lines(*records):
    return "\n".join(json.dumps(record) for record in records)


def response(payload):
    stream = io.BytesIO(json.dumps(payload).encode())
    stream.status = 200
    return stream


class ActionsTest(unittest.TestCase):
    def setUp(self):
        self.stand = Mock(url="http://127.0.0.1:8080/v1/", token="secret")
        self.compose = self.stand.compose
        self.output = self.replace("sys.stdout", io.StringIO())
        self.request = self.replace("actions.request")
        self.open = self.replace("actions.HTTP.open")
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

    def test_register_uses_exact_file_bytes_and_selected_version(self):
        source = "// Счётчик\r\nexport async function init() {}\r\n".encode()
        digest = hashlib.sha256(source).hexdigest()
        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder) / "my counter.js"
            path.write_bytes(source)
            for version in ("1", "v2"):
                self.request.reset_mock()
                self.request.return_value = 200, json.dumps(dict(type="counter", version=version, sha256=digest))
                options = dict(TYPE="counter", METHODS=" add, value ", FILE=str(path))
                if version != "1":
                    options["VERSION"] = version
                actions.run(self.stand, "register", options)
                self.request.assert_called_once()
                url, code, token = self.request.call_args.args
                self.assertEqual((url, token), (self.stand.url + "registerType", "secret"))
                self.assertEqual(base64.b64decode(code["bundle"]), source)
                self.assertEqual(code["manifest"], dict(type="counter", version=version, methods=["add", "value"],
                                                        format="esm", runtime="javascript-v8", sha256=digest))
                self.assertIn(digest, self.output.getvalue())

    def test_register_rejects_empty_methods_duplicates_and_non_utf8(self):
        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder) / "bad.js"
            options = dict(TYPE="counter", FILE=str(path), METHODS="add")
            for methods in (",add", "add,", " add, ,value", "add, add", ""):
                with self.subTest(methods=methods), self.assertRaisesRegex(ValueError, "METHODS"):
                    actions.run(self.stand, "register", dict(options, METHODS=methods))
            for source in (b"", b"  ", b"\xff"):
                path.write_bytes(source)
                with self.assertRaisesRegex(ValueError, "FILE"):
                    actions.run(self.stand, "register", options)
        self.request.assert_not_called()
        self.open.assert_not_called()

    def test_custom_create_does_not_register_or_read_and_preserves_input(self):
        options = dict(TYPE="counter", OBJECT="my-counter")
        self.open.side_effect = [response({"object_id": options["OBJECT"]}) for _ in range(2)]
        actions.run(self.stand, "create", options)
        self.assertEqual(json.loads(self.open.call_args.args[0].data), dict(
            object_id="my-counter", request_id="init", type="counter", version="1", input={}))
        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder) / "input.json"
            payload = '{"label":"текст","ratio":0.12345678901234567890123}\r\n'.encode()
            path.write_bytes(payload)
            actions.run(self.stand, "create", dict(options, INPUT="@" + str(path), VERSION="v2", ID="first"))
            req = self.open.call_args.args[0]
            self.assertEqual(req.full_url, self.stand.url + "create")
            self.assertEqual(req.get_header("Authorization"), "Bearer secret")
            self.assertIn(payload, req.data)
            self.assertEqual(json.loads(req.data)["version"], "v2")
            self.assertEqual(json.loads(req.data)["request_id"], "first")
        self.request.assert_not_called()
        self.assertEqual(self.open.call_count, 2)

    def test_files_are_read_only_up_to_one_byte_over_contract_limit(self):
        for command, options, name, limit in [
                ("register", dict(TYPE="counter", FILE="code.js", METHODS="add"), "FILE", 1 << 20),
                ("create", dict(TYPE="counter", OBJECT="c", INPUT="@data"), "INPUT", 64 << 10),
                ("invoke", dict(OBJECT="c", METHOD="add", ARG="@data"), "ARG", 64 << 10)]:
            with self.subTest(name=name), patch.object(Path, "open", mock_open(read_data=b"x" * (limit + 10))) as file:
                with self.assertRaisesRegex(ValueError, name):
                    actions.run(self.stand, command, options)
                file().read.assert_called_once_with(limit + 1)
            data = b"x" * limit
            with patch.object(Path, "open", mock_open(read_data=data)):
                self.assertEqual(actions.argument_file(name, "path"), data)
        self.open.assert_not_called()
        self.request.assert_not_called()

    def test_internal_error_hint_only_for_user_code(self):
        for command, options in [("create", dict(TYPE="counter", OBJECT="c", INPUT="1e9999")),
                                 ("invoke", dict(OBJECT="c", METHOD="echo", ARG="1e9999"))]:
            self.open.side_effect = HTTPError(self.stand.url, 500, "", {}, io.BytesIO(b'{"code":"INTERNAL_ERROR"}'))
            with self.assertRaisesRegex(actions.ApiError, "INTERNAL_ERROR.*JavaScript.*JSON"):
                actions.run(self.stand, command, options)
            self.assertIn(b"1e9999", self.open.call_args.args[0].data)
        self.request.return_value = 500, '{"code":"INTERNAL_ERROR"}'
        with self.assertRaises(actions.ApiError) as caught:
            actions.run(self.stand, "spend", {})
        self.assertNotIn("JavaScript", str(caught.exception))

    def test_custom_invoke_allows_any_json_result_even_for_step(self):
        for value in (None, {}, [], "Привет", 0, False, [1, {"ok": True}]):
            with self.subTest(value=value):
                self.open.return_value = response(dict(result=value))
                result = actions.run(self.stand, "invoke", dict(OBJECT="c", METHOD="step", ID="step-id"))
                self.assertEqual(json.loads(self.open.call_args.args[0].data),
                                 dict(object_id="c", request_id="step-id", method="step", argument=None))
                self.assertEqual(result, value)
                self.assertIn(json.dumps(value, ensure_ascii=False), self.output.getvalue())
        self.open.return_value = response({"unrelated": 1})
        with self.assertRaisesRegex(RuntimeError, "квитанцию"):
            actions.run(self.stand, "invoke", dict(OBJECT="c", METHOD="step"))
        self.request.return_value = 200, '{"result":{}}'
        with self.assertRaisesRegex(RuntimeError, "квитанцию"):
            actions.api(self.stand, "invoke", dict(method="step", request_id="preset"))

    def test_generic_version_errors_and_conflicts_are_not_retried(self):
        self.request.return_value = 409, '{"code":"CODE_VERSION_CONFLICT"}'
        with self.assertRaisesRegex(actions.ApiError, "CODE_VERSION_CONFLICT.*VERSION"):
            actions.register_package(self.stand, actions.package("counter", ["add"], source=b"source"))
        self.request.assert_called_once()
        self.open.side_effect = [
            HTTPError(self.stand.url, 404, "", {}, io.BytesIO(b'{"code":"NOT_FOUND"}')),
            HTTPError(self.stand.url, 409, "", {}, io.BytesIO(b'{"code":"REQUEST_ID_CONFLICT"}'))]
        with self.assertRaisesRegex(actions.ApiError, "NOT_FOUND.*TYPE.*VERSION"):
            actions.run(self.stand, "create", dict(TYPE="counter", VERSION="2", OBJECT="c"))
        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder) / "arg.json"
            path.write_text('{"by": 2}', encoding="utf-8")
            with self.assertRaisesRegex(actions.ApiError, "REQUEST_ID_CONFLICT"):
                actions.run(self.stand, "invoke", dict(OBJECT="c", METHOD="add", ARG="@" + str(path), ID="first"))
            self.assertEqual(json.loads(self.open.call_args.args[0].data)["argument"], {"by": 2})
        self.assertEqual(self.open.call_count, 2)

    def test_generic_retry_preserves_raw_argument_and_generated_id(self):
        self.replace("actions.secrets.token_hex").return_value = "fresh"
        self.open.side_effect = [HTTPError(self.stand.url, 503, "", {}, io.BytesIO(b'{"code":"UNAVAILABLE"}')),
                                 response({"result": 42})]
        arg = '[1.0000000000000000001, -0, 7e-500, {"note":"$var"}]'
        self.assertEqual(actions.run(self.stand, "invoke", dict(OBJECT="c", METHOD="add", ARG=arg)), 42)
        first, second = [entry.args[0] for entry in self.open.call_args_list]
        self.assertEqual(first.full_url, self.stand.url + "invoke")
        self.assertEqual(first.data, second.data)
        self.assertIn(arg.encode(), first.data)
        self.assertEqual(json.loads(first.data)["request_id"], "fresh")
        self.assertIn("Квитанция ID=fresh  42", self.output.getvalue())
        self.request.assert_not_called()

    def test_reject_ambiguous_or_malformed_json_before_sending(self):
        for raw in ("NaN", "[Infinity]", "-Infinity", '{"a":1,"a":2}', r'[{"a":1,"\u0061":2}]',
                    r'"\ud800"', "null null", '{"k":}', "@"):
            with self.subTest(raw=raw), self.assertRaisesRegex(ValueError, "ARG"):
                actions.run(self.stand, "invoke", dict(OBJECT="c", METHOD="x", ARG=raw))
        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder) / "bad input"
            for raw in (b"\xff", b'{"a":1,"a":2}'):
                path.write_bytes(raw)
                with self.assertRaisesRegex(ValueError, "INPUT"):
                    actions.run(self.stand, "create", dict(TYPE="counter", OBJECT="c", INPUT="@" + str(path)))
        self.open.assert_not_called()
        self.request.assert_not_called()

    def test_describe_does_not_call_user_methods(self):
        meta = dict(object_id="c", type="counter", version="3", methods=["getSummary"])
        self.request.return_value = 200, json.dumps(meta)
        actions.run(self.stand, "describe", dict(OBJECT="c"))
        self.request.assert_called_once_with(self.stand.url + "describe", {"object_id": "c"}, "secret")
        self.assertEqual(json.loads(self.output.getvalue()), meta)

    def test_cli_owner_refuses_custom_type_version_methods_or_code(self):
        builtin = dict(object_id="c", type="quota", version="1", methods=["spend", "getRemaining"])
        for command in ("owner", "move", "kill"):
            for meta in (dict(builtin, type="counter"), dict(builtin, version="2"),
                         dict(builtin, methods=["getRemaining"]), builtin):
                self.request.reset_mock()
                self.request.side_effect = [(200, json.dumps(meta)), (409, '{"code":"CODE_VERSION_CONFLICT"}')]
                with self.subTest(command=command, meta=meta), self.assertRaises(RuntimeError):
                    actions.run(self.stand, command, {"OBJECT": "c"}, verify_type=True)
                expected = ["describe", "registerType"] if meta == builtin else ["describe"]
                self.assertEqual([entry.args[0] for entry in self.request.call_args_list],
                                 [self.stand.url + op for op in expected])
        self.compose.assert_not_called()
        self.open.assert_not_called()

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
