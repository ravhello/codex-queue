"""Serve a disposable dashboard with synthetic data for visual checks."""
import dataclasses
import json
import os
import sqlite3
import tempfile
from pathlib import Path

from codex_queue import app, web


def main():
    with tempfile.TemporaryDirectory(prefix="codex-queue-demo-") as directory:
        root = Path(directory)
        paths = app.resolve_paths(str(root))
        sessions = paths.codex_home / "sessions"
        sessions.mkdir(parents=True)
        account_path = paths.codex_home / "auth.json"
        account_path.write_text(json.dumps({"tokens": {"account_id": "demo"}}), encoding="utf-8")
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
                ("Audit import pipeline", "Check duplicate records before enabling the importer."),
                ("Refine release diagnostics", "Show the next quota reset in local time."),
                ("Add regression tests", "Cover account changes while jobs are queued."),
            ]
            for number, (title, prompt) in enumerate(samples, 1):
                task_id = f"{number:08d}-1111-4111-8111-aaaaaaaaaaaa"
                rollout = sessions / f"rollout-2026-01-02T10-00-00-{task_id}.jsonl"
                observed = app.dt.datetime.now(app.UTC) - app.dt.timedelta(minutes=number)
                limits = {
                    "type": "token_count",
                    "rate_limits": {
                        "primary": {
                            "used_percent": 82,
                            "window_minutes": 300,
                            "resets_at": (observed + app.dt.timedelta(hours=1)).timestamp(),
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
        executable.write_text('#!/usr/bin/env python3\nprint("codex-cli (demo)")\n', encoding="utf-8")
        state = web.WebState(paths, executable)
        tasks = app.discover_agent_chats(paths, executable)
        state._chats_cache = [dataclasses.replace(task, cwd="work/sample-project") for task in tasks]
        state._chats_cache_at = float("inf")
        state.start_account_sync_monitor(1)

        class Handler(web.QueueRequestHandler):
            pass

        Handler.state = state
        server = web.ThreadingHTTPServer(("127.0.0.1", 8766), Handler)
        print("http://127.0.0.1:8766/", flush=True)
        try:
            server.serve_forever()
        except KeyboardInterrupt:
            pass
        finally:
            state.stop_account_sync_monitor()
            server.server_close()


if __name__ == "__main__":
    main()
