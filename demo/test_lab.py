import json
import threading
import time
import unittest
from unittest.mock import Mock, patch

import lab


class LabTest(unittest.TestCase):
    def setUp(self):
        self.stand = Mock(policy="load", config={"ports": [8080, 9090, 3000]}, grafana="", grafana_logs="")
        self.lab = lab.Lab(self.stand)

    def test_validate_before_start(self):
        for body in (None, {}, {"command": "move"}, {"command": "stop", "hot": 2},
                     dict(command="start", hot=True), dict(command="start", hot=0), dict(command="start", hot=9),
                     dict(command="start", count=True), dict(command="start", count=23), dict(command="start", count=501),
                     dict(command="start", count=500.0), dict(command="start", count="500"), dict(command="stop", count=24),
                     dict(command="start", seconds=9), dict(command="start", seconds=31),
                     dict(command="start", seconds=20.0), dict(command="start", ms=500)):
            self.assertEqual(self.lab.action(body)[0], 400)
        self.stand.policy = "hrw"
        self.assertEqual(self.lab.action(dict(command="start"))[0], 409)
        self.assertEqual(self.lab.state()["phase"], "idle")

    @patch("lab.threading.Thread")
    def test_run_ids_and_stop_during_preparation(self, thread):
        start = dict(command="start", hot=8, seconds=10)
        self.assertEqual(self.lab.action(start)[0], 200)
        first = self.lab.state()
        self.assertEqual(first["phase"], "preparing")
        self.assertEqual(first["count"], 500)
        first["objects"].append({})
        self.assertEqual(self.lab.state()["objects"], [])
        self.assertEqual(self.lab.action(start)[0], 409)
        self.assertEqual(self.lab.action(dict(command="stop", run=first["run"]))[0], 200)
        self.assertEqual(self.lab.state()["phase"], "stopping")
        self.lab._run()
        self.assertEqual(self.lab.state()["phase"], "done")
        self.lab.action(start)
        self.assertNotEqual(first["run"], self.lab.state()["run"])

    @patch("lab.threading.Thread")
    def test_stale_tab_cannot_stop_next_run(self, thread):
        self.lab.action(dict(command="start", count=24))
        old = self.lab.state()["run"]
        self.assertEqual(self.lab.action(dict(command="stop", run=old))[0], 200)
        self.lab._run()
        self.assertEqual(self.lab.action(dict(command="start"))[0], 200)
        new = self.lab.state()["run"]
        for body in (dict(command="stop"), dict(command="stop", run=None), dict(command="stop", run=""),
                     dict(command="stop", run=new, count=500), dict(command="stop", run=123)):
            self.assertEqual(self.lab.action(body)[0], 400)
        self.assertEqual(self.lab.action(dict(command="stop", run=old))[0], 409)
        self.assertFalse(self.lab.stop.is_set())
        self.assertEqual(self.lab.state()["phase"], "preparing")
        self.assertEqual(self.lab.action(dict(command="stop", run=new))[0], 200)
        self.assertTrue(self.lab.stop.is_set())

    @patch("lab.metrics", return_value=(lab.empty_metrics(), "load"))
    @patch("lab.actions.ready", return_value=True)
    @patch("lab.actions.register")
    @patch("lab.actions.records")
    @patch("lab.actions.api")
    def test_only_hot_objects_on_larger_worker_receive_steps(self, api, records, register, ready, metrics):
        rows, calls = [], []
        release, started = threading.Event(), threading.Event()

        def action(stand, operation, body, timeout):
            if operation == "create":
                owner = "one" if len(rows) < 9 else "two"
                rows.append(dict(operation="create", object_id=body["object_id"], epoch=1, code="OK", worker_id=owner))
            else:
                calls.append(body)
                if len(calls) == 6:
                    started.set()
                release.wait(2)

        api.side_effect = action
        by_name = {"router": rows, "worker1": [dict(operation="start", worker_id="one")],
                   "worker2": [dict(operation="start", worker_id="two")]}
        records.side_effect = lambda stand, name, tail=None: by_name[name]
        self.lab.action(dict(command="start", count=24))
        try:
            self.assertTrue(started.wait(2))
            self.assertEqual(self.lab.action(dict(command="stop", run=self.lab.state()["run"]))[0], 200)
        finally:
            release.set()
        deadline = time.monotonic() + 2
        while self.lab.state()["phase"] in lab.ACTIVE and time.monotonic() < deadline:
            time.sleep(.01)
        state = self.lab.state()
        register.assert_called_once_with(self.stand, "compute")
        self.assertEqual((state["phase"], state["source"], state["calls"]), ("done", "worker2", 6))
        self.assertEqual(len(state["objects"]), 24)
        self.assertEqual([o["label"] for o in state["objects"]], [f"{i:02d}" for i in range(1, 25)])
        hot = [o for o in state["objects"] if o["hot"]]
        self.assertEqual({o["worker"] for o in hot}, {"worker2"})
        self.assertEqual({o["id"] for o in hot}, {body["object_id"] for body in calls})
        self.assertEqual(len({body["request_id"] for body in calls}), 6)
        self.assertTrue(all(b["method"] == "step" and b["argument"] == {"ms": 170} for b in calls))
        self.assertEqual({c.args[1] for c in api.call_args_list}, {"create", "invoke"})

    @patch("lab.actions.ready", return_value=True)
    @patch("lab.actions.register")
    @patch("lab.actions.records")
    @patch("lab.actions.api")
    def test_prepare_500_in_order_despite_concurrent_responses_and_unrelated_traffic(self, api, records, register, ready):
        created, snapshots = [], []
        self.lab.data.update(run="trial", phase="preparing")
        second = threading.Event()

        def create(stand, operation, body, timeout):
            oid = body["object_id"]
            if oid.endswith("-001"):
                second.wait(2)
            created.append(oid)
            if oid.endswith("-002"):
                second.set()

        def events(stand, name, tail):
            if name != "router":
                # Старт процесса уже за границей доступного журнала.
                return [dict(operation="create", worker_id=name + "-id")]
            snapshots.append(sum(bool(obj["worker"]) for obj in self.lab.state()["objects"]))
            rows = [dict(operation="create", object_id=oid, worker_id="worker1-id" if oid.endswith("0") else "worker2-id",
                         code="OK", epoch=1) for oid in created]
            noise = 2300 if len(created) == 500 else 700
            return (rows + [dict(object_id="other")] * noise)[-tail:]

        api.side_effect = create
        records.side_effect = events
        hot = self.lab._prepare(lab.History())
        state = self.lab.state()
        self.assertEqual(state["count"], 500)
        self.assertEqual(api.call_count, 500)
        self.assertTrue(all(c.args[1] == "create" for c in api.call_args_list))
        self.assertEqual(len({c.args[2]["request_id"] for c in api.call_args_list}), 500)
        self.assertEqual([o["id"] for o in state["objects"]], [f"lab-trial-{i:03d}" for i in range(1, 501)])
        self.assertTrue(all(o["worker"] and o["epoch"] == 1 for o in state["objects"]))
        self.assertEqual([o["label"] for o in hot], ["001", "002", "003", "004", "005", "006"])
        self.assertTrue(any(0 < n < 500 for n in snapshots))
        self.assertTrue(all(c.kwargs["tail"] for c in records.call_args_list))
        register.assert_called_once_with(self.stand, "compute")

    @patch("lab.actions.ready", return_value=True)
    @patch("lab.actions.register")
    @patch("lab.actions.records")
    @patch("lab.actions.api")
    def test_stop_and_create_failure_finish_inflight_without_sending_more(self, api, records, register, ready):
        for fail in (False, True):
            with self.subTest(fail=fail):
                api.reset_mock()
                records.reset_mock()
                entered, released = threading.Event(), threading.Event()
                sent, returned = [], []

                def create(stand, operation, body, timeout):
                    sent.append(body["object_id"])
                    if len(sent) == lab.CREATE_PARALLELISM:
                        entered.set()
                    released.wait(2)
                    if fail and body["object_id"].endswith("-001"):
                        raise RuntimeError("create failed")
                    self.lab.stop.wait(2)
                    returned.append(body["object_id"])

                def events(stand, name, tail):
                    if name != "router":
                        return [dict(operation="start", worker_id=name + "-id")]
                    return [dict(operation="create", object_id=oid, worker_id="worker1-id", code="OK", epoch=1)
                            for oid in returned]

                api.side_effect = create
                records.side_effect = events
                self.assertEqual(self.lab.action(dict(command="start"))[0], 200)
                try:
                    self.assertTrue(entered.wait(2))
                    if not fail:
                        self.assertEqual(self.lab.action(dict(command="stop", run=self.lab.state()["run"]))[0], 200)
                        self.assertEqual(self.lab.state()["phase"], "stopping")
                finally:
                    released.set()
                deadline = time.monotonic() + 2
                while self.lab.state()["phase"] in lab.ACTIVE and time.monotonic() < deadline:
                    time.sleep(.01)
                state = self.lab.state()
                self.assertEqual(state["phase"], "error" if fail else "done")
                self.assertEqual(api.call_count, lab.CREATE_PARALLELISM)
                self.assertEqual(len(returned), lab.CREATE_PARALLELISM - int(fail))
                self.assertEqual([o["id"] for o in state["objects"]], sorted(returned))
                self.assertEqual({(o["worker"], o["epoch"]) for o in state["objects"]}, {("worker1", 1)})
                self.assertEqual(sum(call.args[1] == "router" for call in records.call_args_list), 1)

    @patch("lab.HTTPConnection")
    def test_collect_real_samples_and_expose_missing_data(self, http):
        response = http.return_value.getresponse.return_value
        response.status = 200

        def sample(metric, value, **labels):
            return dict(metric=dict(__name__=metric, instance="worker2:9200", **labels), values=[[347, value]])

        response.read.return_value = json.dumps(dict(data=dict(result=[
            sample("duro_worker_current", "4", kind="running"), sample("duro_worker_current", "2", kind="waiting"),
            sample("duro_worker_busy_fraction", "0.91"), sample("duro_routing_is_controller", "1", policy="hrw")])))
        workers, policy = lab.metrics(self.stand)
        self.assertEqual(policy, "hrw")
        self.assertEqual(workers["worker2"], dict(running=4, waiting=2, busy=.91, sampled_at=347))
        self.assertIsNone(workers["worker1"]["busy"])
        with self.assertRaisesRegex(RuntimeError, "hrw"):
            self.lab._sample(Mock(started=341))
        response.status = 503
        self.assertEqual(lab.metrics(self.stand), (lab.empty_metrics(), None))

    @patch("lab.time.monotonic", return_value=108)
    @patch("lab.metrics")
    def test_timer_tracks_elapsed_time_while_chart_tracks_scrapes(self, metrics, clock):
        self.lab.started = 100
        self.lab.data.update(phase="running", source="worker1")
        history = Mock(started=1000)
        workers = lab.empty_metrics()
        workers["worker1"].update(busy=.94, sampled_at=1004.25)
        metrics.return_value = workers, "load"
        self.lab._sample(history)
        clock.return_value = 110
        self.lab._sample(history)
        self.assertEqual(self.lab.state()["elapsed"], 10)
        self.assertEqual(self.lab.state()["samples"], [dict(time=4.25, worker1=.94, worker2=None)])
        metrics.return_value = lab.empty_metrics(), None
        self.lab._sample(history)
        self.assertEqual(len(self.lab.state()["samples"]), 1)
        self.assertIn("метрик", self.lab.state()["message"])
        clock.return_value = 200
        self.assertEqual(self.lab.state()["elapsed"], 18)


class HistoryTest(unittest.TestCase):
    def setUp(self):
        self.history = lab.History()
        self.history.started = lab.stamp("2026-12-17T10:01:00Z")
        self.history.names = {"x": "worker1", "y": "worker2"}
        self.history.current = {"worker1": "x", "worker2": "y"}
        self.obj = dict(id="lab-01", worker=None, epoch=0)
        self.state = dict(objects=[self.obj], moves=[])
        self.transfer = dict(object_id="lab-01", source="x", target="y", epoch=2, status="OK",
                             reason="plan-load", time="2026-12-17T10:01:03.1251234Z")
        self.invoke = dict(object_id="lab-01", operation="invoke", worker_id="y", epoch=2,
                           time="2026-12-17T10:01:04Z", code="OK", request_id="step-1")

    def test_deduplicate_and_confirm_only_later_success_on_same_target_and_generation(self):
        rows = [dict(self.transfer, status="Unavailable"), dict(self.transfer, object_id="other")]
        self.history.observe(self.state, rows)
        self.assertEqual(self.state["moves"], [])
        rows = [self.transfer, dict(self.invoke, worker_id="x"), dict(self.invoke, epoch=1),
                dict(self.invoke, time="2026-12-17T10:01:02Z"), dict(self.invoke, code="UNAVAILABLE")]
        self.history.observe(self.state, rows)
        self.history.observe(self.state, rows)
        move, = self.state["moves"]
        self.assertFalse(move["confirmed"])
        self.assertEqual((move["reason"], move["time"], move["target"]), ("plan-load", 3.13, "worker2"))
        self.history.observe(self.state, [self.invoke])
        self.assertTrue(move["confirmed"])
        self.assertEqual(move["request_id"], "step-1")
        self.assertEqual((self.obj["worker"], self.obj["epoch"]), ("worker2", 2))

    def test_restart_and_other_transfer_reasons(self):
        self.history.observe(self.state, [self.invoke])
        self.history.current["worker2"] = "new"
        self.history.observe(self.state, [])
        self.assertIsNone(self.obj["worker"])
        self.history.observe(self.state, [self.invoke])
        self.assertIsNone(self.obj["worker"])
        self.history.observe(self.state, [dict(self.transfer, reason="recover", epoch=3, source="y", target="x"),
                                          dict(self.transfer, reason="plan-manual", epoch=4)])
        self.assertEqual([m["reason"] for m in self.state["moves"]], ["recover", "plan-manual"])

    def test_worker_first_seen_after_transfer(self):
        self.history.names.pop("y")
        self.history.observe(self.state, [self.transfer])
        self.assertIsNone(self.state["moves"][0]["target"])
        self.history.names["y"] = "worker2"
        self.history.observe(self.state, [self.transfer])
        move, = self.state["moves"]
        self.assertEqual(move["target"], "worker2")
        self.assertFalse(move["confirmed"])
        self.history.observe(self.state, [self.invoke])
        self.assertTrue(move["confirmed"])

    @patch("lab.actions.records")
    def test_refresh_workers_only_on_unknown_process_in_this_run(self, records):
        records.return_value = [self.invoke, dict(self.invoke, object_id="unrelated", worker_id="other")]
        self.history.refresh(None, {"lab-01"})
        records.assert_called_once_with(None, "router", tail=512)
        records.reset_mock()
        services = {"router": [dict(self.transfer, target="z")], "worker1": [dict(worker_id="x")],
                    "worker2": [dict(operation="start", worker_id="y"), dict(operation="create", worker_id="z")]}
        records.side_effect = lambda stand, name, tail: services[name][-tail:]
        self.history.refresh(None, {"lab-01"})
        self.history.refresh(None, {"lab-01"})
        self.assertEqual(records.call_count, 4)
        self.assertEqual(self.history.current["worker2"], "z")
