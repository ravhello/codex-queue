"""Serve a disposable weekly-reset demo with a local fake Codex CLI."""
import argparse
import json
import os
import sqlite3
import tempfile
from pathlib import Path

from codex_queue import app, web


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--reset-in", type=int, default=45, help="Seconds until the simulated weekly reset")
    parser.add_argument("--port", type=int, default=8766)
    args = parser.parse_args()
    with tempfile.TemporaryDirectory(prefix="codex-queue-demo-") as directory:
        root = Path(directory)
        paths = app.resolve_paths(str(root))
        sessions = paths.codex_home / "sessions"
        sessions.mkdir(parents=True)
        account_path = paths.codex_home / "auth.json"
        account_path.write_text(json.dumps({"tokens": {"account_id": "demo", "id_token": "header.eyJlbWFpbCI6ImRlbW9AZXhhbXBsZS5jb20ifQ.sig"}}), encoding="utf-8")
        observed_auth = account_path.stat()
        os.utime(account_path, (observed_auth.st_atime - 3600, observed_auth.st_mtime - 3600))
        connection = sqlite3.connect(paths.codex_home / "state_5.sqlite")
        with connection:
            connection.execute(
                "CREATE TABLE threads (id TEXT, title TEXT, rollout_path TEXT, cwd TEXT, "
                "source TEXT, updated_at TEXT, model TEXT, reasoning_effort TEXT, "
                "sandbox_policy TEXT, approval_mode TEXT, archived INTEGER)"
            )
            samples = [
                ("Fix CSV import", "Check how the importer handles duplicate rows."),
                ("Write release notes", "Summarize the changes for the next release."),
            ]
            reset_at = app.local_now() + app.dt.timedelta(seconds=args.reset_in)
            for number, (title, prompt) in enumerate(samples, 1):
                task_id = f"{number:08d}-1111-4111-8111-aaaaaaaaaaaa"
                rollout = sessions / f"rollout-2026-01-02T10-00-00-{task_id}.jsonl"
                observed = app.dt.datetime.now(app.UTC) - app.dt.timedelta(minutes=number)
                limits = {
                    "type": "token_count",
                    "rate_limits": {
                        "secondary": {
                            "used_percent": 100,
                            "window_minutes": 10080,
                            "resets_at": reset_at.timestamp(),
                        }
                    },
                }
                rollout.write_text(
                    "".join(
                        json.dumps({"timestamp": observed.isoformat(), "type": "event_msg", "payload": event}) + "\n"
                        for event in ({"type": "user_message", "message": prompt}, limits)
                    ),
                    encoding="utf-8",
                )
                connection.execute(
                    "INSERT INTO threads VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                    (task_id, title, str(rollout), str(root), "vscode", int(observed.timestamp()),
                     "gpt-5.4", "high", "workspace-write", "on-request", 0),
                )
        connection.close()

        executable = root / "fake_cli.py"
        executable.write_text(
            """#!/usr/bin/env python3
import datetime
import json
import os
import sys
import time
from pathlib import Path

if "--version" in sys.argv:
    print("codex-cli (demo)")
    sys.exit(0)

home = Path(os.environ["CODEX_HOME"])
rollout = next((home / "sessions").glob(f"*{sys.argv[-2]}.jsonl"))
prompt = sys.stdin.read()
timestamp = datetime.datetime.now(datetime.timezone.utc).isoformat()
time.sleep(2)
with rollout.open("a", encoding="utf-8") as handle:
    for event in (
        {"type": "user_message", "message": prompt},
        {"type": "token_count", "rate_limits": {
            "secondary": {"used_percent": 1, "window_minutes": 10080,
                          "resets_at": time.time() + 604800}
        }},
    ):
        handle.write(json.dumps({"timestamp": timestamp, "type": "event_msg", "payload": event}) + "\\n")
print("Demo prompt recorded in the existing task.")
""",
            encoding="utf-8",
        )
        executable.chmod(0o700)

        class DemoState(web.WebState):
            def start_runner(self, poll_seconds=60, *, manual=True):
                return super().start_runner(1, manual=manual)

        state = DemoState(paths, executable)
        state._chats_cache = app.discover_agent_chats(paths, executable)
        state._chats_cache_at = app.time.monotonic()
        state.sync_linked_accounts_once()
        state.start_account_sync_monitor(1)
        state.start_runner_monitor(1)

        class Handler(web.QueueRequestHandler):
            def send_json(self, payload, status=web.HTTPStatus.OK):
                # All data is synthetic, including the displayed worktree.
                for chat in payload.get("chats", []):
                    chat["cwd"] = "work/csv-tool"
                super().send_json(payload, status)

        Handler.state = state
        server = web.ThreadingHTTPServer(("127.0.0.1", args.port), Handler)
        print(f"http://127.0.0.1:{server.server_port}/ (reset {reset_at.isoformat()})", flush=True)
        try:
            server.serve_forever()
        except KeyboardInterrupt:
            pass
        finally:
            state.stop_runner_monitor()
            state.stop_runner()
            state.stop_account_sync_monitor()
            server.server_close()


if __name__ == "__main__":
    main()
