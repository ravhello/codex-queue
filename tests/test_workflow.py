import contextlib
import datetime as dt
import io
import json
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from codex_queue import app, web


class WorkflowTests(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        self.paths = app.resolve_paths(str(self.root))
        self.paths.codex_home.mkdir()
        (self.paths.codex_home / "auth.json").write_text(
            json.dumps({"tokens": {"account_id": "test-account"}}), encoding="utf-8"
        )
        self.session = "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa"
        self.transcript = self.paths.codex_home / "rollout.jsonl"
        self.transcript.touch()
        self.account = app.active_codex_account(self.paths)
        self.task = app.Chat(
            session_id=self.session, title="Test task", cwd=str(self.root), permission_mode=None,
            model="gpt-test", jsonl_path=self.transcript, last_timestamp=None,
            message_count=0, last_prompt=None, account_key=self.account.key, sandbox_mode="read-only",
        )
        self.executable = self.root / "fake_cli.py"
        self.executable.write_text(
            """#!/usr/bin/env python3
import datetime, json, os, sys
from pathlib import Path
home = Path(os.environ["CODEX_HOME"])
prompt = sys.stdin.read()
timestamp = datetime.datetime.now(datetime.timezone.utc).isoformat()
with (home / "rollout.jsonl").open("a", encoding="utf-8") as file:
    file.write(json.dumps({"timestamp": timestamp, "type": "event_msg",
        "payload": {"type": "user_message", "message": prompt}}) + "\\n")
with (home / "sent.jsonl").open("a", encoding="utf-8") as file:
    file.write(json.dumps({"prompt": prompt, "args": sys.argv[1:]}) + "\\n")
marker = home / "limited"
if not marker.exists() and prompt == "prima":
    marker.touch()
    sys.stderr.write("Usage limit reached. Try again in 1 minute.\\n")
    sys.exit(1)
print("ok")
""",
            encoding="utf-8",
        )
        mock_discovery = patch.object(app, "discover_agent_chats", return_value=[self.task])
        self.executable.chmod(0o700)
        mock_discovery.start()
        self.addCleanup(mock_discovery.stop)
        self.state = web.WebState(self.paths, self.executable)
        self.handler = object.__new__(web.QueueRequestHandler)
        self.handler.state = self.state

    def run_cli(self, *args):
        with contextlib.redirect_stdout(io.StringIO()):
            return app.main(["--windows-home", str(self.root), "--codex", str(self.executable), *args])

    def sent(self):
        path = self.paths.codex_home / "sent.jsonl"
        return [json.loads(line) for line in path.read_text().splitlines()] if path.exists() else []

    def test_limit_retries_same_prompt_then_queue_in_order(self):
        result = self.handler.api_add({"session_id": self.session, "messages": "prima\n---\nseconda"})
        self.assertEqual(result["added"], 2)
        self.assertEqual(self.run_cli("run", "--dry-run"), 0)
        self.assertEqual(len(app.pending_items(app.load_queue(self.paths.queue_file))), 2)
        self.assertEqual(self.run_cli("run", "--once"), app.RATE_LIMIT_EXIT)
        self.assertEqual([entry["prompt"] for entry in self.sent()], ["prima"])
        queue = app.load_queue(self.paths.queue_file)
        wait_until = app.parse_iso(queue["recovery"]["not_before"])
        self.assertGreater(wait_until - dt.datetime.now(dt.timezone.utc), dt.timedelta(seconds=60))
        self.assertEqual(self.run_cli("run", "--once"), app.RATE_LIMIT_EXIT)
        self.assertEqual(len(self.sent()), 1)

        queue = app.load_queue(self.paths.queue_file)
        queue["recovery"]["not_before"] = "2020-01-01T00:00:00+00:00"
        app.save_queue(self.paths.queue_file, queue)
        failed_turn = {
            "id": "turn-1", "status": "failed",
            "items": [{"type": "userMessage", "content": [{"type": "text", "text": "prima"}]}],
        }

        def rollback(*args, **kwargs):
            self.transcript.write_text("", encoding="utf-8")
            return True

        with patch.object(app, "codex_thread_turns", return_value=[failed_turn]), patch.object(
            app, "apply_codex_rollback", side_effect=rollback
        ) as applied:
            self.assertEqual(self.run_cli("run", "--once", "--dry-run"), 0)
            applied.assert_not_called()
            self.assertEqual(self.run_cli("run"), 0)
            applied.assert_called_once()

        self.assertEqual([entry["prompt"] for entry in self.sent()], ["prima", "prima", "seconda"])
        self.assertTrue(all("sandbox_mode='read-only'" in entry["args"] for entry in self.sent()))
        self.assertEqual(app.load_queue(self.paths.queue_file)["recovery"], None)
        recorded = [app.codex_user_message_from_object(row) for row in app.codex_tail_objects(self.transcript)]
        self.assertEqual(recorded, ["prima", "seconda"])

    def test_other_account_blocks_processing_before_recovery_preparation(self):
        self.handler.api_add({"session_id": self.session, "messages": "prima"})
        self.assertEqual(self.run_cli("run", "--once"), app.RATE_LIMIT_EXIT)
        queue = app.load_queue(self.paths.queue_file)
        queue["recovery"]["not_before"] = "2020-01-01T00:00:00+00:00"
        app.save_queue(self.paths.queue_file, queue)
        (self.paths.codex_home / "auth.json").write_text(
            json.dumps({"tokens": {"account_id": "different-account"}}), encoding="utf-8"
        )
        with patch.object(app, "prepare_codex_recovery_state") as prepare:
            self.assertEqual(self.run_cli("run", "--once"), 1)
            prepare.assert_not_called()
        self.assertEqual(len(self.sent()), 1)

    def test_weekly_limit_from_another_task_holds_new_prompts_without_attempts(self):
        now = dt.datetime.now(dt.timezone.utc)
        reset = (now + dt.timedelta(days=2)).replace(microsecond=0)
        index = app.load_account_index(self.paths)
        app.register_active_codex_account(self.paths, index)
        index["accounts"][self.account.key]["limit_status"] = app.codex_limit_status({
            "primary": {"used_percent": 26, "window_minutes": 300},
            "secondary": {"used_percent": 100, "window_minutes": 10080, "resets_at": reset.timestamp()},
        })
        app.save_account_index(self.paths, index)

        self.handler.api_add({"session_id": self.session, "messages": "first\n---\nsecond"})
        self.assertEqual(self.run_cli("run", "--once"), app.RATE_LIMIT_EXIT)
        queue = app.load_queue(self.paths.queue_file)
        self.assertEqual(len(queue["items"]), 2)
        self.assertTrue(all(
            app.parse_iso(item["limit_wait_until"]) == reset + dt.timedelta(minutes=1)
            and item["attempts"] == 0
            for item in queue["items"]
        ))
        self.assertFalse(self.sent())

        next_day = (now + dt.timedelta(days=3)).isoformat()
        queue["items"][0]["not_before"] = next_day
        app.save_queue(self.paths.queue_file, queue)
        with patch.object(app.dt, "datetime", wraps=app.dt.datetime) as clock:
            clock.now.return_value = reset + dt.timedelta(minutes=2)
            self.assertFalse(app.item_ready(queue["items"][0]))
            self.assertTrue(app.item_ready(queue["items"][1]))

    def test_weekly_limit_recorded_after_enqueue_is_checked_before_sending(self):
        self.handler.api_add({"session_id": self.session, "messages": "first"})
        now = dt.datetime.now(dt.timezone.utc)
        reset = now + dt.timedelta(hours=1)
        self.transcript.write_text(json.dumps({
            "timestamp": now.isoformat(),
            "type": "event_msg",
            "payload": {
                "type": "token_count",
                "rate_limits": {
                    "primary": {"used_percent": 100, "window_minutes": 300, "resets_at": now.timestamp()},
                    "secondary": {"used_percent": 100, "window_minutes": 10080, "resets_at": reset.timestamp()},
                    "rate_limit_reached_type": "primary",
                },
            },
        }) + "\n", encoding="utf-8")
        self.assertEqual(self.run_cli("run", "--once"), app.RATE_LIMIT_EXIT)
        item = app.load_queue(self.paths.queue_file)["items"][0]
        self.assertEqual(app.parse_iso(item["limit_wait_until"]), reset + dt.timedelta(minutes=1))
        self.assertEqual(item["attempts"], 0)
        self.assertFalse(self.sent())

    def test_queue_keeps_concurrent_addition_when_runner_saves_result(self):
        self.handler.api_add({"session_id": self.session, "messages": "first"})
        runner_queue = app.load_queue(self.paths.queue_file)
        self.handler.api_add({"session_id": self.session, "messages": "second"})
        runner_queue["items"][0]["status"] = app.STATUS_DONE
        app.save_queue(self.paths.queue_file, runner_queue)
        self.assertEqual(
            [(item["prompt"], item["status"]) for item in app.load_queue(self.paths.queue_file)["items"]],
            [("first", "done"), ("second", "pending")],
        )

    def test_only_codex_items_import_and_stay_blocked(self):
        source = self.root / "legacy"
        source.mkdir()
        original = json.dumps({
            "items": [
                {"id": "one", "provider": "codex", "status": "pending", "prompt": "keep"},
                {"id": "two", "provider": "claude", "status": "pending", "prompt": "ignore"},
                {"id": "three", "status": "pending", "prompt": "unknown"},
            ],
            "auto_continue": {"provider": "codex", "session_id": self.session, "enabled": True},
        })
        (source / "queue.json").write_text(original, encoding="utf-8")
        for _ in range(2):
            self.assertEqual(self.run_cli("import-legacy", str(source)), 0)
        queue = app.load_queue(self.paths.queue_file)
        self.assertEqual([(item["id"], item["status"]) for item in queue["items"]], [("one", "blocked")])
        self.assertFalse(app.active_auto_continues(queue))
        self.assertEqual((source / "queue.json").read_text(encoding="utf-8"), original)
