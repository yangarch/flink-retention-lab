#!/usr/bin/env python3
"""Run, feed and inspect a local Kafka -> Flink -> PostgreSQL D1 retention lab."""
import argparse
import hashlib
import json
import subprocess
import time
import urllib.error
import urllib.request
from datetime import datetime, timezone
from pathlib import Path

from scenario import batch_reference, fixture

ROOT = Path(__file__).resolve().parent


class Lab:
    def __init__(self, args):
        docker = ["docker"]
        if args.docker_config:
            docker += ["--config", args.docker_config]
        if args.docker_host:
            docker += ["--host", args.docker_host]
        self.compose = docker + ["compose", "-f", str(ROOT / "compose.yaml")]
        self.output = ROOT / "results" / "latest"
        self.output.mkdir(parents=True, exist_ok=True)
        self.trace, self.events = [], []
        self.started = False

    def cmd(self, *args, data=None, timeout=120):
        p = subprocess.run(self.compose + list(args), input=data, text=True,
                           stdout=subprocess.PIPE, stderr=subprocess.PIPE, timeout=timeout)
        if p.returncode:
            raise RuntimeError(f"Compose {args[:2]}: {p.stderr[-3000:]} {p.stdout[-1000:]}")
        return p.stdout

    def api(self, path, body=None):
        request = urllib.request.Request("http://127.0.0.1:18082" + path,
            data=None if body is None else json.dumps(body).encode(), headers={"Content-Type": "application/json"})
        with urllib.request.urlopen(request, timeout=5) as response:
            return json.load(response)

    @staticmethod
    def wait(label, predicate, timeout=90):
        deadline, last = time.monotonic() + timeout, None
        while time.monotonic() < deadline:
            try:
                value = predicate()
                if value:
                    return value
                last = value
            except (urllib.error.URLError, TimeoutError, ConnectionError, RuntimeError) as exc:
                last = str(exc)
            time.sleep(0.3)
        raise TimeoutError(f"{label}: unmet after {timeout}s; last={last}")

    def sql(self, query):
        return self.cmd("exec", "-T", "postgres", "psql", "-U", "lab", "-d", "lab", "-tA", "-c", query).strip()

    def table(self, name):
        orders = {"retention_metrics": "game_id, cohort_date", "retention_dashboard": "game_id, cohort_date",
                  "event_audit": "game_id, user_id, event_id, reason"}
        if name not in orders:
            raise ValueError(name)
        return json.loads(self.sql(f"SELECT COALESCE(json_agg(t),'[]'::json) FROM (SELECT * FROM {name} ORDER BY {orders[name]}) t"))

    def start(self):
        if self.cmd("ps", "-aq").strip():
            raise RuntimeError("Existing lab containers found; inspect them or use 'reset' before starting fresh.")
        self.started = True
        self.cmd("up", "-d", "--wait", "--wait-timeout", "120", timeout=180)
        self.wait("TaskManager registration", lambda: self.api("/overview")["slots-total"] > 0)
        self.cmd("exec", "-T", "kafka", "/opt/kafka/bin/kafka-topics.sh", "--bootstrap-server", "kafka:9092",
                 "--create", "--topic", "retention-events", "--partitions", "1", "--replication-factor", "1")
        self.cmd("exec", "-T", "jobmanager", "/opt/flink/bin/flink", "run", "-d", "/opt/flink/usrlib/retention-lab.jar")
        jobs = self.wait("job submission", lambda: self.api("/jobs/overview")["jobs"])
        if len(jobs) != 1:
            raise RuntimeError(f"Expected one lab job: {jobs}")
        job = jobs[0]["jid"]
        self.wait("RUNNING", lambda: self.api(f"/jobs/{job}")["state"] == "RUNNING")
        return job

    def send(self, events, phase="external"):
        self.cmd("exec", "-T", "kafka", "/opt/kafka/bin/kafka-console-producer.sh",
            "--bootstrap-server", "kafka:9092", "--topic", "retention-events", "--producer-property", "acks=all",
            data="".join(json.dumps(e) + "\n" for e in events))
        self.events.extend(events)
        self.trace.append(dict(phase=phase, records=events))
        print(f"Sent {phase}: {len(events)} events", flush=True)

    def phase(self, name):
        self.send(fixture()[name], name)
        self.wait(name + " batch equality", lambda: self.table("retention_metrics") == batch_reference(self.events))
        # Wait until every new logical input reached audit, even if the metric did not change.
        expected = {(e["game_id"], e["user_id"], e["event_id"]) for e in self.events}
        self.wait(name + " audit barrier", lambda: expected <= {
            (e["game_id"], e["user_id"], e["event_id"]) for e in self.table("event_audit")})
        self.trace.append(dict(check=name, expected=batch_reference(self.events), actual=self.table("retention_metrics")))
        self.status()

    def status(self):
        rows = self.table("retention_dashboard")
        for r in rows:
            print(f"  {r['game_id']} cohort={r['cohort_date']} D1={r['activity_date']} "
                  f"{r['returned_users']}/{r['installed_users']} = {r['d1_percent']}%", flush=True)
        return rows

    def assert_alpha(self, installed, returned):
        rows = self.table("retention_metrics")
        row = next(r for r in rows if r["game_id"] == "alpha" and r["cohort_date"] == "2026-12-07")
        assert (row["installed_users"], row["returned_users"]) == (installed, returned), row

    def checkpoint(self, job):
        request_id = self.api(f"/jobs/{job}/checkpoints", {"checkpointType": "CONFIGURED"})["request-id"]
        def completed():
            r = self.api(f"/jobs/{job}/checkpoints/{request_id}")
            if r["status"]["id"] != "COMPLETED":
                return None
            if r.get("operation", {}).get("failureCause"):
                raise RuntimeError(str(r))
            return r
        self.wait("checkpoint", completed)
        return self.api(f"/jobs/{job}/checkpoints")["latest"]["completed"]

    def verify(self):
        for name in ("report.json", "failure.json", "jobmanager.log", "taskmanager.log"):
            (self.output / name).unlink(missing_ok=True)
        job = self.start()
        self.phase("installs"); self.assert_alpha(3, 0)
        self.phase("first_return"); self.assert_alpha(3, 1)
        self.phase("login_before_install"); self.assert_alpha(3, 1)
        self.phase("late_install_d"); self.assert_alpha(4, 2)
        self.phase("late_install_e"); self.assert_alpha(5, 2)
        checkpoint = self.checkpoint(job)
        self.phase("after_checkpoint"); self.assert_alpha(5, 3)
        assert self.api(f"/jobs/{job}/checkpoints")["latest"]["completed"]["id"] == checkpoint["id"]
        self.cmd("kill", "-s", "SIGKILL", "taskmanager")
        self.wait("TaskManager removed", lambda: self.api("/overview")["taskmanagers"] == 0)
        self.send(fixture()["during_outage"], "during_outage")
        self.cmd("up", "-d", "taskmanager")
        restored = self.wait("checkpoint restore", lambda: self.api(f"/jobs/{job}/checkpoints")["latest"].get("restored"))
        assert restored["id"] == checkpoint["id"]
        self.wait("replayed metrics", lambda: self.table("retention_metrics") == batch_reference(self.events))
        self.assert_alpha(5, 4)
        self.trace.append(dict(check="recovered", actual=self.table("retention_metrics")))
        # f's login arrived before the checkpoint; only its install arrives after recovery.
        self.phase("install_after_recovery"); self.assert_alpha(6, 5)
        self.phase("day_boundary"); self.assert_alpha(6, 5)
        self.phase("delayed_day1"); self.assert_alpha(6, 6)
        self.phase("conflicts"); self.assert_alpha(6, 6)
        expected_classifications = {("a", "a-login", "duplicate_event"), ("a", "a-repeat", "repeat_login"),
            ("b", "b-same-day", "outside_d1"), ("d", "d-early-login", "pending_install"),
            ("f", "f-install", "installed_with_pending_return"), ("e", "e-day2", "outside_d1"),
            ("e", "e-late", "returned_d1"), ("a", "a-login", "conflicting_event"),
            ("b", "b-repeat-install", "repeat_install"), ("b", "b-conflict-install", "conflicting_install")}
        self.wait("edge classifications", lambda: expected_classifications <= {
            (a["user_id"], a["event_id"], a["reason"]) for a in self.table("event_audit") if a["game_id"] == "alpha"})
        report = dict(status="passed", executed_at=datetime.now(timezone.utc).isoformat(), job_id=job,
            checkpoint=checkpoint, restored=restored, expected=batch_reference(self.events),
            actual=self.table("retention_metrics"), dashboard=self.status(), audit=self.table("event_audit"),
            trace=self.trace, source_sha256=self.hashes(), images=self.cmd("images", "--format", "json"),
            guarantee="Checkpointed state + at-least-once absolute JDBC upserts; final equality, no transactional E2E claim")
        (self.output / "report.json").write_text(json.dumps(report, ensure_ascii=False, indent=2) + "\n")
        print(f"PASS: {len(self.events)} input events; all intermediate/final batch comparisons and checkpoint recovery", flush=True)

    @staticmethod
    def hashes():
        files = [ROOT / n for n in ("pom.xml", "Dockerfile", "compose.yaml", "schema.sql", "lab.py", "scenario.py")]
        files += list((ROOT / "src").rglob("*.java"))
        return {str(p.relative_to(ROOT)): hashlib.sha256(p.read_bytes()).hexdigest() for p in sorted(files)}

    def capture(self):
        for service in ("jobmanager", "taskmanager"):
            (self.output / f"{service}.log").write_text(self.cmd("logs", "--no-color", service))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--docker-config")
    parser.add_argument("--docker-host")
    sub = parser.add_subparsers(dest="command", required=True)
    for command in ("start", "verify", "status", "stop", "reset"):
        sub.add_parser(command)
    sub.add_parser("send").add_argument("file", type=Path)
    args = parser.parse_args()
    lab = Lab(args)
    if args.command == "verify":
        try:
            lab.verify()
        except Exception as exc:
            failure = dict(error=repr(exc), trace=lab.trace, source_sha256=lab.hashes())
            if lab.started:
                try:
                    failure.update(actual=lab.table("retention_metrics"), audit=lab.table("event_audit"))
                except (RuntimeError, subprocess.TimeoutExpired) as diagnostic:
                    failure["diagnostic_error"] = str(diagnostic)
            (lab.output / "failure.json").write_text(json.dumps(failure, indent=2) + "\n")
            raise
        finally:
            if lab.started:
                try:
                    lab.capture()
                finally:
                    lab.cmd("stop", timeout=60)
    elif args.command == "start":
        try:
            print("Started job", lab.start())
        except Exception:
            if lab.started:
                lab.cmd("stop", timeout=60)
            raise
    elif args.command == "send":
        lab.send([json.loads(line) for line in args.file.read_text().splitlines() if line.strip()])
    elif args.command == "status":
        lab.status()
    elif args.command == "stop":
        lab.cmd("stop", timeout=60)
    elif args.command == "reset":
        lab.cmd("down", "-v", timeout=60)


if __name__ == "__main__":
    main()
