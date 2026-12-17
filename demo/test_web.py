from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
import hashlib
import io
import json
import threading
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch

import web


def registered(kind):
    manifest = web.actions.bundle(kind)["manifest"]
    return 200, json.dumps({key: manifest[key] for key in ("type", "version", "sha256")})


class SessionTest(unittest.TestCase):
    def setUp(self):
        self.stand = Mock(url="http://127.0.0.1:8000/v1/", grafana="http://127.0.0.1:3000/", token="secret")
        self.stand.grafana_logs = self.stand.grafana + "logs"
        self.stand.policy = "load"
        self.session = web.Session(self.stand)
        output = patch("sys.stdout", io.StringIO())
        output.start()
        self.addCleanup(output.stop)
        request = patch("actions.request")
        self.request = request.start()
        self.addCleanup(request.stop)
        self.request.side_effect = [registered("quota"), (200, '{"object_id":"q"}'),
                                    (200, '{"kv":{"remaining":10}}'), registered("quota"),
                                    (200, '{"object_id":"q2"}'), (200, '{"kv":{"remaining":20}}'), registered("auction"),
                                    (200, '{"object_id":"a"}'), (200, '{"kv":{"auction":{"price":100}}}'),
                                    registered("compute"), (200, '{"object_id":"c"}'),
                                    (200, '{"kv":{"estimate":0,"samples":0,"steps":0}}')]
        self.session.prepare()
        self.quota, self.other, self.auction, self.calc = self.session.objects.values()
        self.run_job = dict(kind="compute", command="run", object_id=self.calc["id"], id="demo")
        self.spend = dict(kind="quota", object_id=self.quota["id"], command="spend", id="abcde01234", amount=3)
        self.kill = dict(kind="quota", object_id=self.quota["id"], command="kill", owner="worker1", epoch=1)
        self.request.reset_mock()

    def test_create_adds_an_independent_object_only_on_success(self):
        self.request.side_effect = [registered("quota"), (422, '{"code":"DOMAIN_REJECTED"}'),
                                    registered("quota"), (200, '{"object_id":"q3"}'),
                                    (200, '{"kv":{"remaining":30}}')]
        create = dict(kind="quota", command="create", amount=30)
        self.assertEqual(self.session.action(create)[0], 422)
        self.assertEqual(len(self.session.objects), 4)
        status, response = self.session.action(create)
        self.assertEqual(status, 200)
        current = self.session.objects[response["object_id"]]
        self.assertEqual(current["id"], self.request.call_args.args[1]["object_id"])
        self.assertNotEqual(current["id"], self.quota["id"])
        self.stand.compose.return_value = ""
        state = self.session.state()
        self.assertEqual([item["initial"] for item in state["items"]], [10, 20, 100, 0, 30])
        self.assertEqual(state["items"][0]["id"], self.quota["id"])
        self.assertNotIn("code", state["items"][0])
        self.assertEqual(state["grafana_logs"], self.stand.grafana_logs)

    def test_receipt_survives_failed_read_replay_and_conflict(self):
        receipt = 200, '{"result":{"remaining":7}}'
        self.request.side_effect = [receipt, ConnectionRefusedError(), receipt,
                                    (200, '{"kv":{"remaining":5}}'), (409, '{"code":"REQUEST_ID_CONFLICT"}')]
        self.assertEqual(self.session.action(self.spend)[0], 200)
        self.assertEqual(self.quota["receipt"]["result"], {"remaining": 7})
        self.assertIsNone(self.quota["kv"])
        self.assertEqual(self.session.action(self.spend)[0], 200)
        self.assertEqual(self.quota["kv"], {"remaining": 5})
        status, response = self.session.action(dict(self.spend, amount=4))
        self.assertEqual(status, 409)
        self.assertFalse(response["ok"])
        self.assertIn("REQUEST_ID_CONFLICT", response["message"])
        self.assertEqual(len(self.quota["history"]), 1)
        self.assertEqual(self.quota["receipt"]["result"]["remaining"], 7)
        self.assertEqual(self.request.call_args_list[0], self.request.call_args_list[2])

    def test_invalid_read_payload_does_not_hide_confirmed_receipt(self):
        self.request.side_effect = [(200, '{"result":{"remaining":7}}'), (200, '{"missing":"kv"}')]
        status, response = self.session.action(self.spend)
        self.assertEqual(status, 200)
        self.assertIn("не удалось", response["message"])
        self.assertIsNone(self.quota["kv"])
        self.assertEqual(self.quota["receipt"]["result"], {"remaining": 7})

    def test_close_receipt_contains_only_arguments_sent_to_duro(self):
        auction = dict(price=100, bidder=None, closed=True)
        self.request.side_effect = [(200, json.dumps(dict(result=auction))),
                                    (200, json.dumps(dict(kv=dict(auction=auction))))]
        status, _ = self.session.action(dict(kind="auction", command="close", object_id=self.auction["id"],
                                             bidder="Ира", amount=150))
        self.assertEqual(status, 200)
        self.assertIsNone(self.request.call_args_list[0].args[1]["argument"])
        self.assertIsNone(self.auction["receipt"]["amount"])
        self.assertIsNone(self.auction["receipt"]["bidder"])

    def test_restart_outside_web_between_polls_refreshes_worker_names(self):
        self.quota.update(owner="worker1", epoch=1)
        self.session.services = {"router": "healthy", "worker1": "healthy", "worker2": "healthy"}
        self.session.workers = {"old": "worker1", "second": "worker2"}
        transfer = dict(object_id=self.quota["id"], source="old", target="new", epoch=2, status="OK")

        def compose(*args):
            if args[0] == "ps":
                return "router\trunning\thealthy\nworker1\trunning\thealthy\nworker2\trunning\thealthy\n"
            if args[-1] == "router":
                return json.dumps(transfer)
            return json.dumps(dict(operation="start", worker_id="new" if args[-1] == "worker2" else "old"))

        self.stand.compose.side_effect = compose
        item = self.session.state()["items"][0]
        self.assertEqual((item["owner"], item["epoch"]), ("worker2", 2))
        self.stand.compose.reset_mock()
        self.session.refresh()
        self.assertEqual(self.stand.compose.call_count, 2)

    def test_simultaneous_spends_with_same_request_id_are_independent(self):
        reached = threading.Barrier(3)
        finish = threading.Event()
        self.stand.compose.return_value = ""

        def send(url, body, token):
            balance = 7 if body["object_id"] == self.quota["id"] else 17
            if url.endswith("/invoke"):
                reached.wait(timeout=3)
                self.assertTrue(finish.wait(timeout=3))
                return 200, json.dumps(dict(result=dict(remaining=balance)))
            return 200, json.dumps(dict(kv=dict(remaining=balance)))

        self.request.side_effect = send
        with ThreadPoolExecutor(max_workers=2) as pool:
            tasks = [pool.submit(self.session.action, dict(self.spend, object_id=o["id"]))
                     for o in (self.quota, self.other)]
            try:
                reached.wait(timeout=3)
                pending = self.session.state()["pending"]
                self.assertEqual({p["object_id"] for p in pending}, {self.quota["id"], self.other["id"]})
                self.assertEqual(self.session.action(self.spend)[0], 409)
            finally:
                finish.set()
            self.assertEqual([task.result()[0] for task in tasks], [200, 200])
        self.assertEqual([o["history"][0]["result"]["remaining"] for o in (self.quota, self.other)], [7, 17])
        self.assertFalse(self.auction["history"])
        self.assertFalse(self.session.pending)

    def test_control_operations_are_exclusive_across_objects(self):
        def check(stand, obj):
            for command in ("move", "kill", "heal"):
                body = dict(kind="quota", command=command, object_id=self.other["id"])
                if command == "kill":
                    body.update(owner="worker2", epoch=1)
                self.assertEqual(self.session.action(body)[0], 409)
            return "worker1", 1

        with patch("actions.owner", side_effect=check):
            self.assertEqual(self.session.action(self.kill)[0], 200)
        self.assertEqual(self.stand.compose.call_count, 2)

    def test_compute_reports_confirmed_progress_and_stops_without_blocking_quota(self):
        entered = threading.Event()
        release = threading.Event()
        calls = []
        self.stand.compose.return_value = ""
        stop = dict(kind="compute", command="stop", object_id=self.calc["id"])
        self.assertEqual(self.session.action(stop)[0], 409)

        def send(url, body, token):
            if body["object_id"] == self.quota["id"]:
                return 200, '{"result":{"remaining":7},"kv":{"remaining":7}}'
            if url.endswith("/read"):
                return 200, '{"kv":{"steps":2,"estimate":3.14,"samples":200,"inside":157}}'
            calls.append(body["request_id"])
            self.assertEqual((body["method"], body["argument"]), ("step", {"ms": 300}))
            if len(calls) == 2:
                entered.set()
                self.assertTrue(release.wait(3))
            return 200, json.dumps(dict(result=dict(steps=len(calls), estimate=3.14, samples=len(calls)*100)))

        self.request.side_effect = send
        with ThreadPoolExecutor(max_workers=1) as pool:
            job = pool.submit(self.session.action, self.run_job)
            try:
                self.assertTrue(entered.wait(3))
                snapshot = self.session.state()
                task, = snapshot["pending"]
                self.assertEqual((task["id"], task["done"], task["total"]), ("demo", 1, 24))
                self.assertEqual(snapshot["items"][-1]["kv"]["samples"], 100)
                self.assertEqual(self.session.action(self.run_job)[0], 409)
                self.assertEqual(self.session.action(self.spend)[0], 200)
                self.assertEqual(self.session.action(dict(stop, id="old-tab"))[0], 409)
                self.assertFalse(self.session.state()["pending"][0]["stopping"])
                self.assertEqual(self.session.action(dict(stop, id=task["id"]))[0], 200)
            finally:
                release.set()
            status, result = job.result()
        self.assertEqual(status, 200)
        self.assertEqual((result["done"], result["total"], result["stopped"]), (2, 24, True))
        self.assertEqual(task["done"], 1)
        self.assertEqual(calls, ["demo-01", "demo-02"])
        self.assertEqual(self.calc["kv"]["inside"], 157)
        item = self.session.state()["items"][-1]
        self.assertEqual(item["last_run"], dict(id="demo", done=2, total=24, stopped=True, ok=True))
        self.assertEqual(item["receipt"]["id"], "demo-02")
        self.assertEqual(item["receipt"]["result"]["steps"], 2)
        self.assertFalse(self.session.pending)

    def test_compute_keeps_last_result_after_failed_step_or_read(self):
        step = 200, '{"result":{"steps":1,"estimate":3.14,"samples":100}}'
        self.request.side_effect = [(503, '{"code":"UNAVAILABLE"}'), step, (504, '{"code":"EXECUTION_TIMEOUT"}')]
        with patch("routing.e2e.run.time.sleep"):
            status, result = self.session.action(dict(self.run_job, amount=2))
        self.assertEqual(self.request.call_args_list[0], self.request.call_args_list[1])
        self.assertEqual((status, result["done"], result["total"]), (504, 1, 2))
        self.assertEqual(self.calc["last_run"], dict(id="demo", done=1, total=2, stopped=False, ok=False))
        self.assertEqual(self.calc["kv"]["steps"], 1)
        self.request.side_effect = [step, ConnectionRefusedError()]
        status, result = self.session.action(dict(self.run_job, amount=1))
        self.assertEqual(status, 200)
        self.assertIn("не удалось", result["message"])
        self.assertEqual(self.calc["kv"]["samples"], 100)
        self.assertFalse(self.session.pending)

    def test_compute_rejects_bad_limits_and_foreign_commands(self):
        for amount in (True, None, "1", 1.5, 0, 61):
            self.assertEqual(self.session.action(dict(self.run_job, amount=amount))[0], 400)
        for body in (dict(self.run_job, kind="quota"), dict(self.run_job, command="step"),
                     dict(self.run_job, id=None), dict(self.run_job, ms=600),
                     dict(kind="compute", command="compute", amount=10)):
            self.assertEqual(self.session.action(body)[0], 400)
        self.assertEqual(self.session.action(dict(self.run_job, object_id=self.other["id"]))[0], 409)
        self.request.assert_not_called()

    def test_code_uses_registered_bundle_and_checks_describe_without_reading_files(self):
        for obj in (self.quota, self.auction, self.calc):
            manifest = obj["code"]["manifest"]
            query = "object_id=" + obj["id"]
            meta = dict(object_id=obj["id"], type=obj["kind"], version="1", methods=manifest["methods"])
            self.request.side_effect = [(200, json.dumps(meta)), (200, json.dumps(dict(meta, version="2")))]
            with patch("actions.package", side_effect=AssertionError("reloaded fixture")):
                status, result = self.session.code(query)
                self.assertEqual(status, 200)
                self.assertEqual(result["kind"], obj["kind"])
                self.assertEqual(hashlib.sha256(result["source"].encode()).hexdigest(), manifest["sha256"])
                self.assertEqual(result["sha256"], manifest["sha256"])
                self.assertEqual(self.session.code(query)[0], 409)
        self.assertTrue(all(call.args[0].endswith("/describe") for call in self.request.call_args_list))

    def test_code_rejects_foreign_ids_and_paths(self):
        for query in ("", "object_id=", "path=quota.js", "object_id=other", "object_id=../.stand.json",
                      "object_id=" + self.quota["id"] + "&path=foo"):
            status, result = self.session.code(query)
            self.assertIn(status, (400, 404))
            self.assertNotIn("source", result)
        self.request.assert_not_called()

    def test_log_rotation_does_not_clear_an_observed_owner(self):
        self.quota.update(owner="worker2", epoch=5)
        self.stand.compose.side_effect = ["router\trunning\thealthy\n", ""]
        item = self.session.state()["items"][0]
        self.assertEqual((item["owner"], item["epoch"]), ("worker2", 5))

    def test_journal_survives_lab_flood_and_outage_without_reapplying_owner(self):
        healthy = "router\trunning\thealthy\n"
        row = dict(time="2026-12-17T00:00:00Z", object_id=self.quota["id"], operation="invoke",
                   request_id="first", code="OK", epoch=1, worker_id="old", token="secret")
        self.session.workers = {"old": "worker1"}
        entries = json.dumps(row)
        lab = "\n".join([json.dumps(dict(row, object_id="lab-object"))] * 512)
        self.stand.compose.side_effect = [
            healthy, entries, healthy, lab, "", RuntimeError("offline"), healthy, entries]

        def poll():
            self.session.next_poll = 0
            return self.session.state()

        with patch("web.observe", wraps=web.observe) as observe:
            first = poll()
            self.assertEqual(len(first["logs"]), 1)
            self.assertNotIn("secret", json.dumps(first))
            self.assertEqual(poll()["logs"], first["logs"])
            for _ in range(2):
                offline = poll()
                self.assertTrue(offline["error"])
                self.assertFalse(offline["logs"])
            restored = poll()
            self.assertIsNone(restored["error"])
            self.assertEqual(restored["logs"], first["logs"])
            observe.assert_called_once()

    def test_overlapping_windows_and_late_record_split_transient_group(self):
        row = dict(object_id=self.quota["id"], operation="invoke", code="UNAVAILABLE", request_id="same")
        first = dict(row, time="2026-12-17T00:00:00.1Z")
        second = dict(row, time="2026-12-17T00:00:00.100000003Z")
        third = dict(row, time="2026-12-17T00:00:00.100000004Z")
        delayed = dict(row, time="2026-12-17T00:00:00.100000002Z", code="OK", request_id="other")
        self.session.update_logs([first, second])
        initial = self.session.logs
        self.session.update_logs([second, third])
        self.assertEqual(initial[0]["count"], 2)
        self.assertEqual(self.session.logs[0]["count"], 3)
        self.session.update_logs([second, third, delayed])
        self.session.update_logs([third, delayed])
        self.assertEqual([(e["request_id"], e["count"]) for e in self.session.logs],
                         [("same", 1), ("other", 1), ("same", 2)])

    def test_journal_limits_visible_groups_and_preserves_a_long_retry(self):
        row = dict(object_id=self.quota["id"], operation="invoke", code="OK", request_id="same")
        rows = [dict(row, time=f"2026-12-17T00:00:00.{index:09d}Z") for index in range(700)]
        self.session.update_logs(rows[:80])
        self.assertEqual(len(self.session.logs), 60)
        self.assertEqual(self.session.logs[0]["time"], rows[20]["time"])
        attempts = [dict(r, code="UNAVAILABLE") for r in rows[80:]]
        self.session.update_logs(attempts[:512])
        self.session.update_logs(attempts[-512:])
        self.session.update_logs(attempts[-512:])
        self.assertLessEqual(len(self.session.log_window), 512)
        self.assertEqual(len(self.session.logs), 60)
        self.assertEqual(self.session.logs[0]["time"], rows[21]["time"])
        self.assertEqual(self.session.logs[-1]["count"], 620)

    def test_state_during_invoke_and_recovery(self):
        def send(url, body, token):
            if url.endswith("/read"):
                return 200, '{"kv":{"remaining":7}}'
            self.assertEqual(self.session.action(self.kill)[0], 409)
            state = self.session.state()
            self.assertEqual(state["pending"], [dict(command="spend", kind="quota", id=self.spend["id"],
                                                   object_id=self.quota["id"])])
            self.assertEqual(state["services"]["worker1"], "exited")
            self.assertEqual(state["services"]["worker2"], "healthy")
            self.assertEqual(state["services"]["pg1"], "running")
            self.assertEqual(state["logs"][0]["count"], 2)
            self.assertEqual(state["logs"][1]["count"], 1)
            self.assertIsNone(state["logs"][1]["worker"])
            self.assertEqual(len(state["logs"]), 3)
            self.assertNotIn("secret", json.dumps(state))
            obj = state["items"][0]
            self.assertEqual((obj["owner"], obj["epoch"]), ("worker2", 2))
            self.assertTrue(59 <= obj["move_wait"] <= 60)
            return 200, '{"result":{"remaining":7}}'

        row = dict(time=datetime.now(timezone.utc).isoformat(), operation="invoke", code="UNAVAILABLE",
                   object_id=self.quota["id"], request_id=self.spend["id"], worker_id="old", epoch=1, token="secret")
        transfer = dict(time=row["time"], object_id=row["object_id"], reason="recover", status="OK",
                        epoch=2, source="old", target="new")
        self.stand.compose.side_effect = [
            "router\trunning\thealthy\nworker1\texited\tunhealthy\nworker2\trunning\thealthy\npg1\trunning\t\n",
            "\n".join(map(json.dumps, [dict(row, object_id="secret"), row, row,
                                      dict(row, worker_id="", epoch=0), transfer])),
            '{"operation":"start","worker_id":"old"}', '{"operation":"start","worker_id":"new"}']
        self.request.side_effect = send
        self.assertEqual(self.session.action(self.spend)[0], 200)
        self.assertFalse(self.session.pending)
        self.assertEqual(self.session.action(dict(kind="quota", command="move", object_id=self.quota["id"]))[0], 409)
        for call in self.stand.compose.call_args_list[1:]:
            self.assertIn("--tail", call.args)

    def test_invalid_commands_never_reach_duro(self):
        for body in ([], {}, dict(self.spend, kind="auction"), dict(self.spend, command="down"),
                     dict(self.spend, amount=True), dict(self.spend, amount=2**53),
                     dict(self.spend, id="\n"), dict(self.spend, object_id=None), dict(self.spend, extra=True),
                     dict(self.kill, owner="router"), dict(self.kill, epoch=True), dict(self.kill, epoch=0),
                     dict(kind="auction", command="bid", object_id="lot", amount=101, bidder="  ")):
            with self.subTest(body=body):
                self.assertEqual(self.session.action(body)[0], 400)
        self.request.assert_not_called()
        self.stand.compose.assert_not_called()

    def test_last_worker_cannot_be_killed(self):
        with patch("actions.owner", return_value=("worker1", 1)):
            self.stand.compose.side_effect = RuntimeError("secret")
            status, response = self.session.action(self.kill)
        self.assertEqual(status, 409)
        self.assertNotIn("secret", response["message"])
        self.stand.compose.assert_called_once()
        self.assertEqual(self.stand.compose.call_args.args[0], "exec")

    def test_foreign_object_or_wrong_kind_cannot_be_used(self):
        for stale in (dict(self.spend, object_id="old"), dict(self.kill, object_id=self.auction["id"]),
                      dict(kind="quota", object_id="old", command="heal")):
            status, response = self.session.action(stale)
            self.assertEqual(status, 409)
            self.assertIn("объект", response["message"])
        self.request.assert_not_called()
        self.stand.compose.assert_not_called()

    def test_kill_requires_confirmation_and_live_owner_with_same_epoch(self):
        self.quota.update(owner="worker1", epoch=1)
        for key in ("object_id", "owner", "epoch"):
            missing = self.kill.copy()
            del missing[key]
            self.assertEqual(self.session.action(missing)[0], 400)
        self.request.assert_not_called()
        for fresh in (("worker2", 1), ("worker1", 2)):
            with patch("actions.owner", return_value=fresh) as owner:
                status, response = self.session.action(self.kill)
                self.assertEqual(status, 409)
                self.assertIn("Назначение изменилось", response["message"])
                owner.assert_called_once_with(self.stand, self.quota["id"])
        self.stand.compose.assert_not_called()
        with patch("actions.owner", return_value=("worker1", 1)):
            self.assertEqual(self.session.action(self.kill)[0], 200)
            self.assertEqual(self.stand.compose.call_args.args, ("kill", "worker1"))

    def test_stopped_or_missing_router_does_not_show_old_healthy_status(self):
        for current in ("", "worker1\trunning\thealthy\n", RuntimeError("secret")):
            self.session.services = {"router": "healthy"}
            self.session.next_poll = 0
            self.stand.compose.side_effect = [current]
            state = self.session.state()
            self.assertTrue(state["error"])
            self.assertNotIn("secret", state["error"])
            self.assertNotIn("router", state["services"])

    def test_transfer_timestamp_with_variable_fractional_seconds(self):
        base = datetime(2026, 12, 17, tzinfo=timezone.utc).timestamp()
        for fraction in ("", ".1", ".12", ".123", ".1234", ".12345", ".123456", ".123456789"):
            with self.subTest(fraction=fraction):
                event = dict(operation="transfer", code="OK", epoch=2, target="worker2",
                             time=f"2026-12-17T00:00:00{fraction}Z")
                web.observe(self.quota, event)
                self.assertEqual(self.quota["movable_at"], base + 60 + float("0" + fraction[:7]))

    def test_transient_group_ends_when_worker_or_epoch_changes(self):
        row = dict(object_id=self.quota["id"], operation="invoke", code="UNAVAILABLE", worker_id="a", epoch=1)
        rows = [row, row, dict(row, worker_id="b"), dict(row, worker_id="b", epoch=2)]
        self.session.workers = {"a": "worker1", "b": "worker2"}
        self.session.update_logs(rows)
        self.session.update_logs(rows)
        result = self.session.logs
        self.assertEqual([event["count"] for event in result], [2, 1, 1])

    def test_trace_filters_both_ids_maps_time_and_exposes_only_selected_fields(self):
        obj = self.quota["id"]
        row = dict(object_id=obj, request_id="first", token="secret", epoch=2)
        worker = dict(row, timestamp="2026-12-17T01:00:00.012+01:00", operation="invoke", result="OK",
                      duration_ms=15.201067)
        commit = dict(row, time="2026-12-17T00:00:00.009123456Z", rpc="CommitExecution", outcome="OK",
                      duration=6517177)
        self.stand.compose.side_effect = [
            json.dumps(worker), json.dumps(dict(worker, object_id=self.auction["id"])),
            "\n".join(map(json.dumps, [dict(commit, request_id="first-2"), commit]))]
        status, result = self.session.trace(f"object_id={obj}&id=first")
        self.assertEqual(status, 200)
        self.assertEqual(result["events"], [
            dict(service="storage", time=commit["time"], operation="CommitExecution", code="OK",
                 epoch=2, duration_ms=6.517177),
            dict(service="worker1", time=worker["timestamp"], operation="invoke", code="OK",
                 epoch=2, duration_ms=15.201067)])
        self.assertEqual([call.args[-3:] for call in self.stand.compose.call_args_list],
                         [("--tail", "512", "worker1"), ("--tail", "512", "worker2"), ("--tail", "4096", "storage")])

    def test_trace_rejects_missing_ambiguous_or_foreign_ids_before_reading_logs(self):
        obj = self.quota["id"]
        for query in ("", "id=first", f"object_id={obj}", f"object_id={obj}&id=%20",
                      f"object_id={obj}&id=first&id=second", "object_id=&id=f", "object_id=other&id=first"):
            status, result = self.session.trace(query)
            self.assertIn(status, (400, 409))
            self.assertNotIn("events", result)
        self.stand.compose.assert_not_called()
        self.stand.compose.side_effect = ["", "", RuntimeError("secret")]
        status, result = self.session.trace(f"object_id={obj}&id=first")
        self.assertEqual(status, 503)
        self.assertNotIn("events", result)
        self.assertNotIn("secret", result["message"])

    def test_restart_between_polls_cannot_inherit_the_previous_epoch(self):
        self.quota.update(owner="worker1", epoch=1)
        self.session.services = {"router": "healthy", "worker1": "healthy", "worker2": "healthy"}
        self.session.workers = {"old": "worker1", "second": "worker2"}
        status = "router\trunning\thealthy\nworker1\trunning\thealthy\nworker2\trunning\thealthy\n"
        create = dict(object_id=self.quota["id"], operation="create", code="OK", epoch=1, worker_id="old")
        transfer = dict(object_id=self.quota["id"], source="old", target="new", epoch=2, status="OK")
        self.stand.compose.side_effect = [
            "worker1\n", "", "", status, json.dumps(create), '{"operation":"start","worker_id":"new"}',
            status, json.dumps(transfer)]
        self.assertEqual(self.session.action(dict(kind="quota", command="heal", object_id=self.quota["id"]))[0], 200)
        self.assertIsNone(self.session.state()["items"][0]["owner"])
        self.session.next_poll = 0
        obj = self.session.state()["items"][0]
        self.assertEqual((obj["owner"], obj["epoch"]), ("worker1", 2))


class HandlerTest(unittest.TestCase):
    def setUp(self):
        self.server = SimpleNamespace(server_port=8123, session=Mock())
        self.server.session.action.return_value = web.reply(200, "OK")
        self.server.session.state.return_value = {"busy": None}

    def request(self, method="POST", path="/api/action", body=b"{}", **headers):
        values = {"Host": "127.0.0.1:8123", "Origin": "http://127.0.0.1:8123",
                  "X-Duro-Demo": "1", "Content-Type": "application/json", "Content-Length": len(body)}
        values.update(headers)
        fields = "".join(f"{key}: {value}\r\n" for key, value in values.items() if value is not None)
        sock = Mock()
        sock.makefile.return_value = io.BytesIO(f"{method} {path} HTTP/1.1\r\n{fields}\r\n".encode() + body)
        response = io.BytesIO()
        sock.sendall.side_effect = response.write
        web.Handler(sock, ("127.0.0.1", 8124), self.server)
        header, data = response.getvalue().split(b"\r\n\r\n", 1)
        self.assertIn(b"X-Frame-Options: DENY", header)
        self.assertNotIn(b"Access-Control-Allow-Origin", header)
        return int(header.split()[1]), json.loads(data)

    def test_lab_uses_same_origin_and_request_limits(self):
        lab = self.server.session.lab
        lab.state.return_value = {"phase": "idle"}
        lab.action.return_value = web.reply(200, "OK")
        self.assertEqual(self.request("GET", "/api/lab", Origin=None), (200, {"phase": "idle"}))
        for headers in ({"Origin": "https://example.com"}, {"X-Duro-Demo": None}, {"Host": "example.com"}):
            self.assertEqual(self.request(path="/api/lab", **headers)[0], 403)
        self.assertEqual(self.request(path="/api/lab", body=b"x"*4097)[0], 413)
        self.assertEqual(self.request(path="/api/lab", **{"Content-Type": "text/plain"})[0], 415)
        lab.action.assert_not_called()
        self.assertEqual(self.request(path="/api/lab", body=b'{"command":"stop","run":"abc123"}')[0], 200)
        lab.action.assert_called_once_with({"command": "stop", "run": "abc123"})
        self.server.session.action.assert_not_called()

    def test_local_requests_only(self):
        for headers in ({"Origin": None}, {"Origin": "https://example.com"}, {"Host": "example.com"},
                        {"X-Duro-Demo": None}, {"X-Duro-Demo": "0"}):
            self.assertEqual(self.request(**headers)[0], 403)
        self.assertEqual(self.request(**{"Content-Type": "text/plain"})[0], 415)
        self.assertEqual(self.request(body=b"x" * 4097)[0], 413)
        self.assertEqual(self.request(body=b'{"command":"kill"}', **{"Content-Length": "256"})[0], 400)
        self.assertEqual(self.request(body=b"[")[0], 400)
        self.assertEqual(self.request(path="/api/reset")[0], 404)
        self.assertEqual(self.request("GET", "/../.stand.json", Origin=None)[0], 404)
        self.assertEqual(self.request("GET", "/api/state", Origin=None), (200, {"busy": None}))
        self.server.session.trace.return_value = (200, {"events": []})
        self.assertEqual(self.request("GET", "/api/trace?object_id=q&id=s1", Origin=None),
                         (200, {"events": []}))
        self.server.session.trace.assert_called_once_with("object_id=q&id=s1")
        self.server.session.action.assert_not_called()
        self.assertEqual(self.request(body=b'{"command":"heal","kind":"quota","object_id":"q"}')[0], 200)
        self.server.session.action.assert_called_once_with({"command": "heal", "kind": "quota", "object_id": "q"})
