from __future__ import annotations

import json
import os
import sqlite3
import tempfile
import threading
import time
import unittest
from pathlib import Path
from unittest.mock import patch

from codex_queue import app
from codex_queue import web


class AccountSyncTests(unittest.TestCase):

    @staticmethod
    def _paths(root: Path) -> app.Paths:
        state_dir = root / ".state"
        return app.Paths(
            windows_home=root,

            state_dir=state_dir,
            queue_file=state_dir / "queue.json",
            log_dir=state_dir / "logs",
        )

    @staticmethod
    def _claude_fixture(
        root: Path,
        *,
        active_account: str = "account-a",
        other_account: str = "account-b",
        workspace: str = "workspace",
    ) -> tuple[app.Paths, Path, Path, Path]:
        paths = AccountSyncTests._paths(root)
        (paths.claude_home / "projects").mkdir(parents=True)
        app_root = (
            root
            / "AppData"
            / "Local"
            / "Packages"
            / "Claude_test"
            / "LocalCache"
            / "Roaming"
            / "Claude"
        )
        app_root.mkdir(parents=True)
        (app_root / "config.json").write_text(
            json.dumps({"lastKnownAccountUuid": active_account}),
            encoding="utf-8",
        )
        sessions_root = app_root / "claude-code-sessions"
        active_dir = sessions_root / active_account / workspace
        other_dir = sessions_root / other_account / workspace
        active_dir.mkdir(parents=True)
        other_dir.mkdir(parents=True)
        return paths, app_root, active_dir, other_dir

    @staticmethod
    def _write_claude_session(
        destination: Path,
        session_id: str,
        cwd: Path,
        *,
        archived: bool = False,
        title: str = "Shared test chat",
    ) -> Path:
        destination.parent.mkdir(parents=True, exist_ok=True)
        app.write_desktop_session_json(
            destination,
            {
                "sessionId": destination.stem,
                "cliSessionId": session_id,
                "title": title,
                "cwd": str(cwd),
                "lastActivityAt": 1_800_000_000_000,
                "model": "claude-test",
                "effort": "high",
                "permissionMode": "default",
                "isArchived": archived,
            },
        )
        return destination

    @staticmethod
    def _set_archived(path: Path, archived: bool) -> None:
        previous_mtime = path.stat().st_mtime_ns
        data = json.loads(path.read_text(encoding="utf-8"))
        data["isArchived"] = archived
        app.write_desktop_session_json(path, data)
        changed_mtime = max(time.time_ns(), previous_mtime + 10_000_000)
        os.utime(path, ns=(changed_mtime, changed_mtime))

    @staticmethod
    def _read(path: Path) -> dict[str, object]:
        return json.loads(path.read_text(encoding="utf-8"))

    @staticmethod
    def _write_transcript(paths: app.Paths, session_id: str, cwd: Path) -> Path:
        project = paths.claude_home / "projects" / "fixture"
        project.mkdir(parents=True, exist_ok=True)
        transcript = project / f"{session_id}.jsonl"
        transcript.write_text(
            json.dumps(
                {
                    "type": "assistant",
                    "sessionId": session_id,
                    "timestamp": "2026-07-12T10:00:00Z",
                    "cwd": str(cwd),
                    "message": {"role": "assistant", "model": "claude-test", "content": "ok"},
                }
            )
            + "\n",
            encoding="utf-8",
        )
        return transcript

    @staticmethod
    def _write_artifact_transcript(
        paths: app.Paths,
        session_id: str,
        cwd: Path,
        source_file: Path,
        slug: str,
    ) -> Path:
        project = paths.claude_home / "projects" / "fixture"
        project.mkdir(parents=True, exist_ok=True)
        transcript = project / f"{session_id}.jsonl"
        rows = [
            {
                "type": "assistant",
                "sessionId": session_id,
                "timestamp": "2026-07-17T10:00:00Z",
                "cwd": str(cwd),
                "message": {
                    "role": "assistant",
                    "model": "claude-test",
                    "content": [
                        {
                            "type": "tool_use",
                            "id": "artifact-call",
                            "name": "Artifact",
                            "input": {
                                "file_path": str(source_file),
                                "description": "Test artifact",
                                "favicon": "T",
                                "label": "Test",
                            },
                        }
                    ],
                },
            },
            {
                "type": "frame-link",
                "sessionId": session_id,
                "path": str(source_file),
                "frameUrl": f"https://claude.ai/code/artifact/{slug}",
                "title": "Account-safe artifact",
                "timestamp": "2026-07-17T10:00:01Z",
            },
            {
                "type": "last-prompt",
                "sessionId": session_id,
                "lastPrompt": "continue the artifact work",
            },
        ]
        transcript.write_text(
            "".join(json.dumps(row) + "\n" for row in rows),
            encoding="utf-8",
        )
        return transcript

    @staticmethod
    def _codex_rollout(codex_home: Path, session_id: str, *, archived: bool = False) -> Path:
        root = codex_home / ("archived_sessions" if archived else "sessions") / "2026" / "07" / "12"
        root.mkdir(parents=True, exist_ok=True)
        rollout = root / f"rollout-2026-07-12T10-00-00-{session_id}.jsonl"
        rollout.write_text(
            json.dumps(
                {
                    "timestamp": "2026-07-12T10:00:00Z",
                    "type": "session_meta",
                    "payload": {"id": session_id},
                }
            )
            + "\n",
            encoding="utf-8",
        )
        return rollout

    @staticmethod
    def _linked_index(source_id: str, destination_id: str) -> dict[str, object]:
        return {
            "version": 1,
            "accounts": {},
            "sessions": {},
            "codex_links": {
                "group-1": {
                    "provider": app.PROVIDER_CODEX,
                    "state": app.DESKTOP_STATE_ACTIVE,
                    "threads": {
                        source_id: {
                            "account_key": "codex:source",
                            "last_state": app.DESKTOP_STATE_ACTIVE,
                            "missing_scans": 0,
                        },
                        destination_id: {
                            "account_key": "codex:destination",
                            "last_state": app.DESKTOP_STATE_ACTIVE,
                            "missing_scans": 0,
                            "forked_from": source_id,
                        },
                    },
                }
            },
        }

    def test_atomic_replace_retries_a_transient_windows_sharing_error(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            source = root / "new.json"
            destination = root / "state.json"
            source.write_text("new", encoding="utf-8")
            destination.write_text("old", encoding="utf-8")
            replace = os.replace
            attempts = 0

            def transient_replace(source_path: Path, destination_path: Path) -> None:
                nonlocal attempts
                attempts += 1
                if attempts == 1:
                    raise PermissionError(13, "sharing violation")
                replace(source_path, destination_path)

            with (
                patch.object(app.os, "replace", side_effect=transient_replace),
                patch.object(app.time, "sleep") as sleep,
            ):
                app.atomic_replace_with_retry(source, destination)

            self.assertEqual(destination.read_text(encoding="utf-8"), "new")
            self.assertFalse(source.exists())
            sleep.assert_called_once_with(app.ATOMIC_REPLACE_RETRY_DELAYS[0])

    @unittest.skipUnless(os.name == "nt", "Windows path conversion")
    def test_windows_to_local_path_accepts_a_wsl_mount_path_on_windows(self) -> None:
        self.assertEqual(
            app.windows_to_local_path("/mnt/c/Users/Example/file.jsonl"),
            Path(r"C:\Users\Example\file.jsonl"),
        )

    def test_web_codex_version_timeout_is_concise_and_allows_hidden_proxy_startup(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            state = web.WebState(self._paths(Path(tmp)), Path("codex.exe"))
            error = web.subprocess.TimeoutExpired(
                cmd=["powershell.exe", "-EncodedCommand", "secret-command"],
                timeout=30,
            )

            with patch.object(app, "run_codex_cli_command", side_effect=error) as run:
                version = state.codex_version()

            self.assertEqual(version, "verifica versione non disponibile")
            self.assertEqual(run.call_args.kwargs["timeout"], 30)
            self.assertNotIn("EncodedCommand", version)

    def test_codex_linked_account_copies_are_one_logical_chat_after_account_switch(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            paths = self._paths(Path(tmp))
            source_id = "51515151-5151-4151-8151-515151515151"
            replica_id = "52525252-5252-4252-8252-525252525252"
            app.save_account_index(
                paths,
                {
                    "version": 1,
                    "accounts": {},
                    "sessions": {},
                    "codex_links": {
                        "logical-group": {
                            "provider": app.PROVIDER_CODEX,
                            "source_session_id": source_id,
                            "state": app.DESKTOP_STATE_ACTIVE,
                            "threads": {
                                source_id: {"account_key": "codex:a", "last_state": app.DESKTOP_STATE_ACTIVE},
                                replica_id: {"account_key": "codex:b", "last_state": app.DESKTOP_STATE_ACTIVE},
                            },
                        }
                    },
                },
            )
            source = app.Chat(
                session_id=source_id,
                title="Shared Codex task",
                cwd=str(paths.windows_home),
                permission_mode="danger-full-access",
                model="gpt-5",
                jsonl_path=paths.codex_home / "source.jsonl",
                last_timestamp="2026-07-18T01:00:00Z",
                message_count=-1,
                last_prompt="original prompt",
                provider=app.PROVIDER_CODEX,
                account_key="codex:a",
                account_label="Account A",
                account_status="active",
                account_copies=("Account A",),
                can_queue=True,
            )
            replica = app.dataclasses.replace(
                source,
                session_id=replica_id,
                jsonl_path=paths.codex_home / "replica.jsonl",
                account_key="codex:b",
                account_label="Account B",
                account_status="other",
                account_copies=("Account B",),
                can_queue=False,
            )

            account_a = app.merge_codex_linked_chats(paths, [source, replica])
            account_b = app.merge_codex_linked_chats(
                paths,
                [
                    app.dataclasses.replace(source, account_status="other", can_queue=False),
                    app.dataclasses.replace(replica, account_status="active", can_queue=True),
                ],
            )

            self.assertEqual(len(account_a), 1)
            self.assertEqual(len(account_b), 1)
            self.assertEqual(account_a[0].logical_session_id, source_id)
            self.assertEqual(account_b[0].logical_session_id, source_id)
            self.assertEqual(account_a[0].session_id, source_id)
            self.assertEqual(account_b[0].session_id, replica_id)
            self.assertEqual(set(account_a[0].account_copies), {"Account A", "Account B"})
            self.assertEqual(set(account_b[0].account_copies), {"Account A", "Account B"})
            self.assertIs(app.find_chat_by_session(account_b, source_id), account_b[0])
            self.assertIs(app.find_chat_by_session(account_a, replica_id), account_a[0])
            self.assertEqual(web.chat_to_dict(account_a[0])["short_id"], source_id[:8])
            self.assertEqual(web.chat_to_dict(account_b[0])["short_id"], source_id[:8])

            index = app.load_account_index(paths)
            index["codex_links"]["logical-group"]["state"] = app.DESKTOP_STATE_DELETED
            app.save_account_index(paths, index)
            self.assertEqual(app.merge_codex_linked_chats(paths, [source, replica]), [])

    def test_codex_discovery_uses_store_union_but_drops_ghosts_and_subagents(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            paths = self._paths(root)
            codex_home = paths.codex_home
            codex_home.mkdir()
            indexed_id = "aaaaaaaa-1111-4111-8111-aaaaaaaaaaaa"
            database_only_id = "bbbbbbbb-2222-4222-8222-bbbbbbbbbbbb"
            rollout_only_id = "cccccccc-3333-4333-8333-cccccccccccc"
            ghost_id = "dddddddd-4444-4444-8444-dddddddddddd"
            subagent_id = "eeeeeeee-5555-4555-8555-eeeeeeeeeeee"
            indexed_rollout = self._codex_rollout(codex_home, indexed_id)
            database_rollout = self._codex_rollout(codex_home, database_only_id)
            self._codex_rollout(codex_home, rollout_only_id, archived=True)
            subagent_rollout = self._codex_rollout(codex_home, subagent_id)
            (codex_home / "session_index.jsonl").write_text(
                "\n".join(
                    [
                        json.dumps(
                            {
                                "id": indexed_id,
                                "thread_name": "Indexed task",
                                "updated_at": "2026-07-12T10:00:00Z",
                            }
                        ),
                        json.dumps(
                            {
                                "id": ghost_id,
                                "thread_name": "Deleted ghost",
                                "updated_at": "2026-07-12T10:00:00Z",
                            }
                        ),
                    ]
                )
                + "\n",
                encoding="utf-8",
            )
            connection = sqlite3.connect(codex_home / "state_5.sqlite")
            try:
                connection.execute(
                    "CREATE TABLE threads ("
                    "id TEXT, rollout_path TEXT, cwd TEXT, title TEXT, first_user_message TEXT, "
                    "source TEXT, thread_source TEXT, archived INTEGER)"
                )
                connection.executemany(
                    "INSERT INTO threads VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
                    [
                        (
                            indexed_id,
                            str(indexed_rollout),
                            str(root),
                            "Database indexed title",
                            "indexed prompt",
                            "cli",
                            "cli",
                            0,
                        ),
                        (
                            database_only_id,
                            str(database_rollout),
                            str(root),
                            "Database-only task",
                            "database prompt",
                            "cli",
                            "cli",
                            0,
                        ),
                        (
                            subagent_id,
                            str(subagent_rollout),
                            str(root),
                            "Internal subagent",
                            "subagent prompt",
                            "subagent",
                            "subagent",
                            0,
                        ),
                    ],
                )
                connection.commit()
            finally:
                connection.close()

            with patch.object(app, "find_codex_executable", return_value=None):
                chats = app.discover_codex_app_sessions(paths)

            by_id = {chat.session_id: chat for chat in chats}
            self.assertEqual(set(by_id), {indexed_id, database_only_id, rollout_only_id})
            self.assertEqual(by_id[indexed_id].title, "Indexed task")
            self.assertEqual(by_id[database_only_id].title, "Database-only task")
            self.assertTrue(by_id[rollout_only_id].archived)
            self.assertNotIn(ghost_id, by_id)
            self.assertNotIn(subagent_id, by_id)

    def test_codex_transfer_forks_with_app_server_and_records_link_ledger(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            paths = self._paths(root)
            source_id = "ffffffff-6666-4666-8666-ffffffffffff"
            destination_id = "abababab-7777-4777-8777-abababababab"
            source_rollout = root / "source.jsonl"
            source_rollout.write_text("{}\n", encoding="utf-8")
            destination_rollout = root / "destination.jsonl"
            destination_rollout.write_text("{}\n", encoding="utf-8")
            chat = app.Chat(
                session_id=source_id,
                title="Transfer this task",
                cwd=str(root),
                permission_mode="workspace-write",
                model="gpt-test-codex",
                jsonl_path=source_rollout,
                last_timestamp="2026-07-12T10:00:00Z",
                message_count=-1,
                last_prompt="test transfer",
                source="Codex App",
                source_key="codex_app",
                provider=app.PROVIDER_CODEX,
                account_key="codex:source",
                account_label="Source account",
                account_status="other",
            )
            active = app.AccountInfo(
                key="codex:destination",
                label="Destination account",
                account_uuid_hash="destination",
                organization_uuid_hash=None,
                email_hash=None,
                source_changed_at=None,
            )

            with (
                patch.object(app, "active_codex_account", side_effect=lambda _: active),
                patch.object(app, "find_codex_executable", return_value=root / "codex"),
                patch.object(
                    app,
                    "codex_app_server_request",
                    return_value={"thread": {"id": destination_id}},
                ) as app_server,
                patch.object(
                    app,
                    "codex_local_thread_states",
                    return_value={
                        source_id: app.DESKTOP_STATE_ACTIVE,
                        destination_id: app.DESKTOP_STATE_ACTIVE,
                    },
                ),
                patch.object(
                    app,
                    "codex_thread_rows",
                    return_value={destination_id: {"rollout_path": str(destination_rollout)}},
                ),
            ):
                result = app.transfer_codex_chat_to_active_account(paths, chat)

            self.assertEqual(result["status"], "forked")
            self.assertEqual(result["session_id"], destination_id)
            app_server.assert_called_once_with(
                root / "codex",
                "thread/fork",
                {"threadId": source_id, "excludeTurns": True},
                codex_home=paths.codex_home,
            )
            index = app.load_account_index(paths)
            self.assertEqual(index["sessions"][f"codex:local:{source_id}"]["account_key"], "codex:source")
            self.assertEqual(
                index["sessions"][f"codex:local:{destination_id}"]["account_key"],
                "codex:destination",
            )
            self.assertEqual(index["sessions"][f"codex:local:{destination_id}"]["forked_from"], source_id)
            self.assertEqual(len(index["codex_links"]), 1)
            link = next(iter(index["codex_links"].values()))
            self.assertEqual(link["state"], app.DESKTOP_STATE_ACTIVE)
            self.assertEqual(set(link["threads"]), {source_id, destination_id})
            self.assertEqual(link["threads"][destination_id]["forked_from"], source_id)

    def test_codex_transfer_reuses_existing_copy_for_active_account(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            paths = self._paths(root)
            source_id = "fafafafa-6666-4666-8666-fafafafafafa"
            destination_id = "acacacac-7777-4777-8777-acacacacacac"
            source_rollout = root / "source.jsonl"
            source_rollout.write_text("{}\n", encoding="utf-8")
            chat = app.Chat(
                session_id=source_id,
                title="Already transferred task",
                cwd=str(root),
                permission_mode="workspace-write",
                model="gpt-test-codex",
                jsonl_path=source_rollout,
                last_timestamp="2026-07-12T10:00:00Z",
                message_count=-1,
                last_prompt="test transfer reuse",
                source="Codex App",
                source_key="codex_app",
                provider=app.PROVIDER_CODEX,
                account_key="codex:source",
                account_label="Source account",
                account_status="other",
            )
            active = app.AccountInfo(
                key="codex:destination",
                label="Destination account",
                account_uuid_hash="destination",
                organization_uuid_hash=None,
                email_hash=None,
                source_changed_at=None,
            )
            app.save_account_index(paths, self._linked_index(source_id, destination_id))

            with (
                patch.object(app, "active_codex_account", side_effect=lambda _: active),
                patch.object(app, "find_codex_executable", return_value=root / "codex"),
                patch.object(
                    app,
                    "codex_local_thread_states",
                    return_value={
                        source_id: app.DESKTOP_STATE_ACTIVE,
                        destination_id: app.DESKTOP_STATE_ACTIVE,
                    },
                ),
                patch.object(app, "codex_thread_rows", return_value={}),
                patch.object(app, "codex_app_server_request") as app_server,
            ):
                result = app.transfer_codex_chat_to_active_account(paths, chat)

            self.assertEqual(result["status"], "already_copied")
            self.assertEqual(result["session_id"], destination_id)
            app_server.assert_not_called()

    def test_codex_linked_archive_uses_cli_for_the_other_account_copy(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            paths = self._paths(root)
            source_id = "12121212-8888-4888-8888-121212121212"
            destination_id = "34343434-9999-4999-8999-343434343434"
            app.save_account_index(paths, self._linked_index(source_id, destination_id))
            states = {
                source_id: app.DESKTOP_STATE_ARCHIVED,
                destination_id: app.DESKTOP_STATE_ACTIVE,
            }
            commands: list[list[str]] = []

            def fake_cli(
                _: Path,
                arguments: list[str],
                timeout: int = 15,
                *,
                codex_home: Path | None = None,
            ) -> app.subprocess.CompletedProcess[str]:
                self.assertEqual(codex_home, paths.codex_home)
                commands.append(arguments)
                if arguments[0] == "archive":
                    states[arguments[-1]] = app.DESKTOP_STATE_ARCHIVED
                elif arguments[0] == "unarchive":
                    states[arguments[-1]] = app.DESKTOP_STATE_ACTIVE
                return app.subprocess.CompletedProcess(arguments, 0, "", "")

            with (
                patch.object(app, "find_codex_executable", return_value=root / "codex"),
                patch.object(app, "codex_local_thread_states", side_effect=lambda _: dict(states)),
                patch.object(app, "run_codex_cli_command", side_effect=fake_cli),
                patch.object(
                    app,
                    "active_codex_account",
                    return_value=app.AccountInfo("codex:destination", "destination", None, None, None, None),
                ),
            ):
                result = app.sync_codex_linked_threads(paths)

            self.assertEqual(result["updated"], 1)
            self.assertFalse(result["errors"])
            self.assertEqual(commands, [["archive", destination_id]])
            group = app.load_account_index(paths)["codex_links"]["group-1"]
            self.assertEqual(group["state"], app.DESKTOP_STATE_ARCHIVED)
            self.assertEqual(group["threads"][source_id]["last_state"], app.DESKTOP_STATE_ARCHIVED)
            self.assertEqual(group["threads"][destination_id]["last_state"], app.DESKTOP_STATE_ARCHIVED)

    def test_codex_linked_timeout_stays_pending_without_a_raw_error(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            paths = self._paths(root)
            source_id = "13131313-8888-4888-8888-131313131313"
            destination_id = "35353535-9999-4999-8999-353535353535"
            app.save_account_index(paths, self._linked_index(source_id, destination_id))
            states = {
                source_id: app.DESKTOP_STATE_ARCHIVED,
                destination_id: app.DESKTOP_STATE_ACTIVE,
            }
            timeout = app.subprocess.TimeoutExpired(
                ["powershell.exe", "-EncodedCommand", "secret-command"],
                60,
            )

            with (
                patch.object(app, "find_codex_executable", return_value=root / "codex"),
                patch.object(app, "codex_local_thread_states", side_effect=lambda _: dict(states)),
                patch.object(app, "run_codex_cli_command", side_effect=timeout) as cli,
                patch.object(
                    app,
                    "active_codex_account",
                    return_value=app.AccountInfo("codex:destination", "destination", None, None, None, None),
                ),
            ):
                result = app.sync_codex_linked_threads(paths)

            self.assertGreaterEqual(result["pending"], 1)
            self.assertFalse(result["errors"])
            self.assertEqual(cli.call_args.kwargs["timeout"], 60)
            group = app.load_account_index(paths)["codex_links"]["group-1"]
            self.assertEqual(
                group["threads"][destination_id]["pending_state"],
                app.DESKTOP_STATE_ARCHIVED,
            )
            self.assertIsNone(group["last_error"])

    def test_codex_linked_lifecycle_waits_until_destination_account_is_active(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            paths = self._paths(root)
            source_id = "45454545-aaaa-4aaa-8aaa-454545454545"
            destination_id = "67676767-bbbb-4bbb-8bbb-676767676767"
            app.save_account_index(paths, self._linked_index(source_id, destination_id))
            states = {
                source_id: app.DESKTOP_STATE_ARCHIVED,
                destination_id: app.DESKTOP_STATE_ACTIVE,
            }
            commands: list[list[str]] = []
            active = app.AccountInfo("codex:source", "source", None, None, None, None)

            def fake_cli(_: Path, arguments: list[str], timeout: int = 15, **__: object) -> app.subprocess.CompletedProcess[str]:
                commands.append(arguments)
                states[arguments[-1]] = app.DESKTOP_STATE_ARCHIVED
                return app.subprocess.CompletedProcess(arguments, 0, "", "")

            with (
                patch.object(app, "find_codex_executable", return_value=root / "codex"),
                patch.object(app, "codex_local_thread_states", side_effect=lambda _: dict(states)),
                patch.object(app, "run_codex_cli_command", side_effect=fake_cli),
                patch.object(app, "active_codex_account", side_effect=lambda _: active),
            ):
                waiting = app.sync_codex_linked_threads(paths)
                commands_after_waiting = list(commands)
                active = app.dataclasses.replace(active, key="codex:destination", label="destination")
                applied = app.sync_codex_linked_threads(paths)

            self.assertGreaterEqual(waiting["pending"], 1)
            self.assertFalse(commands_after_waiting)
            self.assertEqual(applied["updated"], 1)
            self.assertEqual(commands, [["archive", destination_id]])

    def test_codex_linked_lifecycle_waits_when_active_account_is_unknown(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            paths = self._paths(root)
            source_id = "46464646-aaaa-4aaa-8aaa-464646464646"
            destination_id = "68686868-bbbb-4bbb-8bbb-686868686868"
            app.save_account_index(paths, self._linked_index(source_id, destination_id))
            states = {
                source_id: app.DESKTOP_STATE_ARCHIVED,
                destination_id: app.DESKTOP_STATE_ACTIVE,
            }

            with (
                patch.object(app, "find_codex_executable", return_value=root / "codex"),
                patch.object(app, "codex_local_thread_states", side_effect=lambda _: dict(states)),
                patch.object(app, "active_codex_account", return_value=None),
                patch.object(app, "run_codex_cli_command") as cli,
            ):
                waiting = app.sync_codex_linked_threads(paths)

            self.assertGreaterEqual(waiting["pending"], 1)
            cli.assert_not_called()
            group = app.load_account_index(paths)["codex_links"]["group-1"]
            self.assertEqual(group["state"], app.DESKTOP_STATE_ARCHIVED)
            self.assertEqual(
                group["threads"][destination_id]["pending_state"],
                app.DESKTOP_STATE_ARCHIVED,
            )

    def test_codex_linked_archive_propagates_from_destination_to_source(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            paths = self._paths(root)
            source_id = "14141414-8888-4888-8888-141414141414"
            destination_id = "36363636-9999-4999-8999-363636363636"
            app.save_account_index(paths, self._linked_index(source_id, destination_id))
            states = {
                source_id: app.DESKTOP_STATE_ACTIVE,
                destination_id: app.DESKTOP_STATE_ARCHIVED,
            }
            commands: list[list[str]] = []

            def fake_cli(
                _: Path,
                arguments: list[str],
                timeout: int = 15,
                *,
                codex_home: Path | None = None,
            ) -> app.subprocess.CompletedProcess[str]:
                self.assertEqual(codex_home, paths.codex_home)
                commands.append(arguments)
                states[arguments[-1]] = app.DESKTOP_STATE_ARCHIVED
                return app.subprocess.CompletedProcess(arguments, 0, "", "")

            with (
                patch.object(app, "find_codex_executable", return_value=root / "codex"),
                patch.object(app, "codex_local_thread_states", side_effect=lambda _: dict(states)),
                patch.object(app, "run_codex_cli_command", side_effect=fake_cli),
                patch.object(
                    app,
                    "active_codex_account",
                    return_value=app.AccountInfo("codex:source", "source", None, None, None, None),
                ),
            ):
                result = app.sync_codex_linked_threads(paths)

            self.assertEqual(result["updated"], 1)
            self.assertFalse(result["errors"])
            self.assertEqual(commands, [["archive", source_id]])
            group = app.load_account_index(paths)["codex_links"]["group-1"]
            self.assertEqual(group["state"], app.DESKTOP_STATE_ARCHIVED)
            self.assertEqual(group["threads"][source_id]["last_state"], app.DESKTOP_STATE_ARCHIVED)
            self.assertEqual(group["threads"][destination_id]["last_state"], app.DESKTOP_STATE_ARCHIVED)

    def test_codex_linked_unarchive_propagates_to_the_other_account_copy(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            paths = self._paths(root)
            source_id = "16161616-8888-4888-8888-161616161616"
            destination_id = "38383838-9999-4999-8999-383838383838"
            index = self._linked_index(source_id, destination_id)
            group = index["codex_links"]["group-1"]
            group["state"] = app.DESKTOP_STATE_ARCHIVED
            group["threads"][source_id]["last_state"] = app.DESKTOP_STATE_ARCHIVED
            group["threads"][destination_id]["last_state"] = app.DESKTOP_STATE_ARCHIVED
            app.save_account_index(paths, index)
            states = {
                source_id: app.DESKTOP_STATE_ARCHIVED,
                destination_id: app.DESKTOP_STATE_ACTIVE,
            }
            commands: list[list[str]] = []

            def fake_cli(
                _: Path,
                arguments: list[str],
                timeout: int = 15,
                *,
                codex_home: Path | None = None,
            ) -> app.subprocess.CompletedProcess[str]:
                self.assertEqual(codex_home, paths.codex_home)
                commands.append(arguments)
                states[arguments[-1]] = app.DESKTOP_STATE_ACTIVE
                return app.subprocess.CompletedProcess(arguments, 0, "", "")

            with (
                patch.object(app, "find_codex_executable", return_value=root / "codex"),
                patch.object(app, "codex_local_thread_states", side_effect=lambda _: dict(states)),
                patch.object(app, "run_codex_cli_command", side_effect=fake_cli),
                patch.object(
                    app,
                    "active_codex_account",
                    return_value=app.AccountInfo("codex:source", "source", None, None, None, None),
                ),
            ):
                result = app.sync_codex_linked_threads(paths)

            self.assertEqual(result["updated"], 1)
            self.assertFalse(result["errors"])
            self.assertEqual(commands, [["unarchive", source_id]])
            group = app.load_account_index(paths)["codex_links"]["group-1"]
            self.assertEqual(group["state"], app.DESKTOP_STATE_ACTIVE)
            self.assertEqual(group["threads"][source_id]["last_state"], app.DESKTOP_STATE_ACTIVE)
            self.assertEqual(group["threads"][destination_id]["last_state"], app.DESKTOP_STATE_ACTIVE)

    def test_codex_linked_delete_waits_two_scans_then_uses_cli_for_remaining_copy(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            paths = self._paths(root)
            source_id = "56565656-aaaa-4aaa-8aaa-565656565656"
            destination_id = "78787878-bbbb-4bbb-8bbb-787878787878"
            app.save_account_index(paths, self._linked_index(source_id, destination_id))
            states = {destination_id: app.DESKTOP_STATE_ACTIVE}
            commands: list[list[str]] = []

            def fake_cli(
                _: Path,
                arguments: list[str],
                timeout: int = 15,
                *,
                codex_home: Path | None = None,
            ) -> app.subprocess.CompletedProcess[str]:
                self.assertEqual(codex_home, paths.codex_home)
                commands.append(arguments)
                if arguments[0] == "delete":
                    states.pop(arguments[-1], None)
                return app.subprocess.CompletedProcess(arguments, 0, "", "")

            with (
                patch.object(app, "find_codex_executable", return_value=root / "codex"),
                patch.object(app, "codex_local_thread_states", side_effect=lambda _: dict(states)),
                patch.object(app, "run_codex_cli_command", side_effect=fake_cli),
                patch.object(
                    app,
                    "active_codex_account",
                    return_value=app.AccountInfo("codex:destination", "destination", None, None, None, None),
                ),
            ):
                first = app.sync_codex_linked_threads(paths)
                commands_after_first = list(commands)
                second = app.sync_codex_linked_threads(paths)
                settled = app.sync_codex_linked_threads(paths)

            self.assertEqual(first["pending"], 1)
            self.assertEqual(first["deleted"], 0)
            self.assertFalse(commands_after_first)
            self.assertEqual(second["deleted"], 1)
            self.assertFalse(second["errors"])
            self.assertEqual(commands, [["delete", "--force", destination_id]])
            self.assertNotIn(destination_id, states)
            group = app.load_account_index(paths)["codex_links"]["group-1"]
            self.assertEqual(group["state"], app.DESKTOP_STATE_DELETED)
            self.assertEqual(group["threads"][source_id]["last_state"], app.DESKTOP_STATE_DELETED)
            self.assertEqual(group["threads"][destination_id]["last_state"], app.DESKTOP_STATE_DELETED)
            self.assertFalse(settled["errors"])
            self.assertEqual(settled["deleted"], 0)

    def test_codex_linked_delete_from_destination_removes_source_after_two_scans(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            paths = self._paths(root)
            source_id = "58585858-aaaa-4aaa-8aaa-585858585858"
            destination_id = "80808080-bbbb-4bbb-8bbb-808080808080"
            app.save_account_index(paths, self._linked_index(source_id, destination_id))
            states = {source_id: app.DESKTOP_STATE_ACTIVE}
            commands: list[list[str]] = []

            def fake_cli(
                _: Path,
                arguments: list[str],
                timeout: int = 15,
                *,
                codex_home: Path | None = None,
            ) -> app.subprocess.CompletedProcess[str]:
                self.assertEqual(codex_home, paths.codex_home)
                commands.append(arguments)
                states.pop(arguments[-1], None)
                return app.subprocess.CompletedProcess(arguments, 0, "", "")

            with (
                patch.object(app, "find_codex_executable", return_value=root / "codex"),
                patch.object(app, "codex_local_thread_states", side_effect=lambda _: dict(states)),
                patch.object(app, "run_codex_cli_command", side_effect=fake_cli),
                patch.object(
                    app,
                    "active_codex_account",
                    return_value=app.AccountInfo("codex:source", "source", None, None, None, None),
                ),
            ):
                first = app.sync_codex_linked_threads(paths)
                second = app.sync_codex_linked_threads(paths)
                settled = app.sync_codex_linked_threads(paths)

            self.assertEqual(first["pending"], 1)
            self.assertEqual(second["deleted"], 1)
            self.assertEqual(commands, [["delete", "--force", source_id]])
            self.assertFalse(states)
            self.assertFalse(second["errors"])
            self.assertFalse(settled["errors"])
            group = app.load_account_index(paths)["codex_links"]["group-1"]
            self.assertEqual(group["state"], app.DESKTOP_STATE_DELETED)
            self.assertEqual(group["threads"][source_id]["last_state"], app.DESKTOP_STATE_DELETED)
            self.assertEqual(group["threads"][destination_id]["last_state"], app.DESKTOP_STATE_DELETED)

    def test_codex_linked_deleted_copy_cannot_reappear(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            paths = self._paths(root)
            source_id = "59595959-aaaa-4aaa-8aaa-595959595959"
            destination_id = "81818181-bbbb-4bbb-8bbb-818181818181"
            index = self._linked_index(source_id, destination_id)
            group = index["codex_links"]["group-1"]
            group["state"] = app.DESKTOP_STATE_DELETED
            group["threads"][source_id]["last_state"] = app.DESKTOP_STATE_DELETED
            group["threads"][destination_id]["last_state"] = app.DESKTOP_STATE_DELETED
            app.save_account_index(paths, index)
            states = {destination_id: app.DESKTOP_STATE_ACTIVE}
            commands: list[list[str]] = []

            def fake_cli(
                _: Path,
                arguments: list[str],
                timeout: int = 15,
                **__: object,
            ) -> app.subprocess.CompletedProcess[str]:
                commands.append(arguments)
                states.pop(arguments[-1], None)
                return app.subprocess.CompletedProcess(arguments, 0, "", "")

            with (
                patch.object(app, "find_codex_executable", return_value=root / "codex"),
                patch.object(app, "codex_local_thread_states", side_effect=lambda _: dict(states)),
                patch.object(app, "run_codex_cli_command", side_effect=fake_cli),
                patch.object(
                    app,
                    "active_codex_account",
                    return_value=app.AccountInfo("codex:destination", "destination", None, None, None, None),
                ),
            ):
                result = app.sync_codex_linked_threads(paths)

            self.assertEqual(result["deleted"], 1)
            self.assertEqual(commands, [["delete", "--force", destination_id]])
            self.assertFalse(states)
            persisted = app.load_account_index(paths)["codex_links"]["group-1"]
            self.assertEqual(persisted["state"], app.DESKTOP_STATE_DELETED)
            self.assertEqual(
                persisted["threads"][destination_id]["last_state"],
                app.DESKTOP_STATE_DELETED,
            )

    def test_codex_empty_store_pauses_instead_of_deleting_linked_copies(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            paths = self._paths(root)
            source_id = "89898989-cccc-4ccc-8ccc-898989898989"
            destination_id = "90909090-dddd-4ddd-8ddd-909090909090"
            app.save_account_index(paths, self._linked_index(source_id, destination_id))

            with (
                patch.object(app, "codex_local_thread_states", return_value={}),
                patch.object(app, "run_codex_cli_command") as cli,
            ):
                first = app.sync_codex_linked_threads(paths)
                second = app.sync_codex_linked_threads(paths)

            self.assertTrue(first["errors"])
            self.assertTrue(second["errors"])
            cli.assert_not_called()
            group = app.load_account_index(paths)["codex_links"]["group-1"]
            self.assertEqual(group["state"], app.DESKTOP_STATE_ACTIVE)
            self.assertEqual(group["threads"][source_id]["missing_scans"], 0)
            self.assertEqual(group["threads"][destination_id]["missing_scans"], 0)

    def test_corrupt_account_index_blocks_mutation_and_preserves_link_data(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            paths = self._paths(root)
            index_path = app.account_index_path(paths)
            index_path.parent.mkdir(parents=True, exist_ok=True)
            corrupt = '{"version": 1, "codex_links": {"group-keep": {}}'
            index_path.write_text(corrupt, encoding="utf-8")
            active = app.AccountInfo("codex:active", "active", None, None, None, None)

            with (
                patch.object(app, "active_codex_account", return_value=active),
                self.assertRaises(app.StateFileError),
            ):
                app.register_active_codex_account(paths)

            self.assertEqual(index_path.read_text(encoding="utf-8"), corrupt)

    def test_web_runner_monitor_starts_pending_work_without_browser(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            paths = self._paths(Path(tmp))
            queue = app.load_queue(paths.queue_file)
            queue["items"].append({"id": "pending-1", "status": app.STATUS_PENDING, "provider": "codex"})
            app.save_queue(paths.queue_file, queue)
            state = web.WebState(paths, None)
            observed = threading.Event()

            def start_runner(*, manual: bool) -> dict[str, object]:
                self.assertFalse(manual)
                observed.set()
                return {"running": True, "exit_code": None}

            with patch.object(state, "start_runner", side_effect=start_runner):
                started = state.start_runner_monitor(poll_seconds=60)
                self.assertTrue(observed.wait(timeout=2))
                stopped = state.stop_runner_monitor()

            self.assertTrue(started["automatic"])
            self.assertFalse(stopped["automatic"])
            self.assertIsNotNone(stopped["automatic_last_check_at"])
            self.assertIsNone(stopped["automatic_last_error"])

    def test_web_runner_monitor_leaves_empty_queue_idle(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            paths = self._paths(Path(tmp))
            state = web.WebState(paths, None)

            with patch.object(state, "start_runner") as start_runner:
                result = state.ensure_runner_for_pending_work()

            self.assertFalse(result["required"])
            self.assertIsNone(result["error"])
            start_runner.assert_not_called()
