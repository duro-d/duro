#!/usr/bin/env python3
import argparse
import json
import os
from pathlib import Path
import subprocess
import time
import traceback
import uuid


IMAGE = "postgres:18-alpine"
CRASH = 86


def crash_at_boundary(work):
    child = os.fork()
    if child == 0:
        try:
            work()
        except BaseException:
            traceback.print_exc()
            os._exit(1)
        os._exit(CRASH)
    _, status = os.waitpid(child, 0)
    if os.waitstatus_to_exitcode(status) != CRASH:
        raise RuntimeError("Child failed before the selected crash point")


def main(output):
    output.mkdir(parents=True, exist_ok=False)
    rows = []

    def docker(*args, label="", stdin=None, check=True):
        argv = ["docker", *args]
        result = subprocess.run(argv, capture_output=True, text=True, input=stdin, timeout=40)
        with (output / "commands.jsonl").open("a") as log:
            log.write(json.dumps(dict(label=label, argv=argv, stdin=stdin, rc=result.returncode,
                                      stdout=result.stdout, stderr=result.stderr)) + "\n")
        if check:
            result.check_returncode()
        return result

    digest = docker("image", "inspect", IMAGE, "--format", "{{index .RepoDigests 0}}").stdout.strip()
    version = docker("version", "--format", "{{.Server.Version}}").stdout.strip()
    container = docker("run", "--pull=never", "-d", "--network=none",
                       "--name", "duro-pg-split-" + uuid.uuid4().hex[:12],
                       "-e", "POSTGRES_HOST_AUTH_METHOD=trust", digest,
                       "postgres", "-c", "listen_addresses=").stdout.strip()

    def sql(db, stmt, label):
        return docker("exec", "-i", container, "psql", "-XAtq", "-v", "ON_ERROR_STOP=1",
                      "-U", "postgres", "-d", db, label=label, stdin=stmt).stdout.strip()

    def lookup(db, obj):
        return sql(db, f"SELECT worker, epoch FROM placement WHERE object_id = {obj};",
                   f"{db} lookup").split("|")

    def invoke(obj, req, route, gateway):
        worker, epoch = route
        return sql("state", f"SELECT apply_request({obj}, '{req}', '{worker}', {epoch});", gateway)

    try:
        for _ in range(90):
            # The official image uses a temporary postmaster during init; wait for its replacement.
            if docker("exec", container, "sh", "-c",
                      'test "$(cat /proc/1/comm)" = postgres && pg_isready -U postgres', check=False).returncode == 0:
                break
            time.sleep(0.5)
        else:
            raise RuntimeError("PostgreSQL did not initialize")
        engine = sql("postgres", "SHOW server_version;", "version")
        sql("postgres", "CREATE DATABASE gateway;\nCREATE DATABASE state;", "create separate databases")
        sql("state", Path(__file__).with_name("schema.sql").read_text(), "create state schema")
        sql("gateway", "CREATE TABLE placement (object_id integer PRIMARY KEY, worker text, epoch integer);",
            "create gateway schema")
        for repeat in range(1, 4):
            for first_commit in ("state", "gateway"):
                for first_applied in (False, True):
                    for policy in ("gateway_route_only", "refresh_from_state"):
                        obj = len(rows) + 1
                        req = f"increment-{obj}"
                        for db in ("state", "gateway"):
                            sql(db, f"INSERT INTO placement (object_id, worker, epoch) VALUES ({obj}, 'w1', 1);",
                                "initialize " + db)

                        def first_attempt():
                            route = lookup("gateway", obj)
                            if route != ["w1", "1"]:
                                raise RuntimeError("incorrect initial route")
                            if first_applied and invoke(obj, req, route, "gateway A") != "APPLIED:1":
                                raise RuntimeError("first request did not commit")

                        # Gateway A disappears before forwarding, or after state commits but before the reply.
                        crash_at_boundary(first_attempt)

                        def first_move_transaction():
                            sql(first_commit,
                                f"BEGIN; UPDATE placement SET worker='w2', epoch=2 WHERE object_id={obj}; COMMIT;",
                                "mover commits " + first_commit)

                        # Terminate mover between independent connections, before the second commit.
                        crash_at_boundary(first_move_transaction)
                        hint = lookup("gateway", obj)
                        owner = lookup("state", obj)
                        expected_hint = ["w1", "1"] if first_commit == "state" else ["w2", "2"]
                        expected_owner = ["w2", "2"] if first_commit == "state" else ["w1", "1"]
                        if hint != expected_hint or owner != expected_owner:
                            raise RuntimeError("unexpected crash state")
                        initial = invoke(obj, req, hint, "gateway B via gateway table")
                        reply = initial
                        if policy == "refresh_from_state" and initial == "STALE":
                            resolved = lookup("state", obj)
                            reply = invoke(obj, req, resolved, "gateway B via refreshed route")
                        totals = sql("state", f"""
SELECT effects, (SELECT count(*) FROM receipt WHERE object_id = {obj}),
       COALESCE((SELECT reply::text FROM receipt WHERE object_id={obj} AND request_id='{req}'), '')
FROM placement WHERE object_id = {obj};
""", "verify effects and receipt").split("|")
                        expected = ("REPLAY:1" if first_applied else
                                    "APPLIED:1" if policy == "refresh_from_state" else "STALE")
                        expected_totals = ["0", "0", ""] if expected == "STALE" else ["1", "1", "1"]
                        if initial != ("REPLAY:1" if first_applied else "STALE") or reply != expected or totals != expected_totals:
                            raise RuntimeError(f"Unexpected result: {initial}, {reply}, {totals}")
                        row = dict(repeat=repeat, object_id=obj, request_id=req, first_commit=first_commit,
                                   first_request_committed=first_applied, policy=policy, gateway_route=hint,
                                   state_route=owner, first_retry_reply=initial, final_reply=reply,
                                   effects=int(totals[0]), receipts=int(totals[1]), saved_reply=totals[2])
                        rows.append(row)
                        with (output / "cases.jsonl").open("a") as cases:
                            cases.write(json.dumps(row) + "\n")
    finally:
        docker("rm", "-f", "-v", container, label="remove lab container and volumes")
    (output / "summary.json").write_text(json.dumps(dict(engine=engine, image=digest, docker=version,
        cases=len(rows), final_replies={reply: sum(r["final_reply"] == reply for r in rows)
                                       for reply in ("APPLIED:1", "REPLAY:1", "STALE")}), indent=2) + "\n")


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("output", type=Path, help="new directory for cases and SQL transcript")
    main(parser.parse_args().output)
