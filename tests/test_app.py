from __future__ import annotations

import base64
import datetime as dt
import json
import shutil
import sqlite3
import subprocess
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from codex_queue import app, web


class QueueAppTests(unittest.TestCase):

    def test_find_codex_executable_prefers_windows_cmd_inside_wsl(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            command = root / "AppData" / "Local" / "npm" / "codex.cmd"
            command.parent.mkdir(parents=True)
            command.write_text("@echo off\n", encoding="utf-8")
            paths = app.Paths(root, root / ".state", root / ".state" / "queue.json", root / ".state" / "logs")

            with patch.object(app, "is_wsl", return_value=True), patch.object(
                app.shutil, "which", return_value="/mnt/c/fake/npm/codex"
            ):
                found = app.find_codex_executable(paths)

            self.assertEqual(found, command)

    def test_windows_cli_commands_use_hidden_powershell_inside_wsl(self) -> None:
        scripts: list[str] = []

        def cache_script(script: str) -> Path:
            scripts.append(script)
            return Path("/mnt/c/Users/test/.claude-vscode-queue/tmp/powershell/proxy.ps1")

        with patch.object(app, "is_wsl", return_value=True), patch.object(
            app.shutil, "which", return_value="/mnt/c/Windows/System32/WindowsPowerShell/v1.0/powershell.exe"
        ), patch.object(app, "cached_powershell_script", side_effect=cache_script):
            command = app.codex_cli_command(
                Path("/mnt/c/Users/test/AppData/Local/npm/codex.cmd"),
                ["--version"],
            )

        self.assertIn("-WindowStyle", command)
        self.assertIn("Hidden", command)
        self.assertIn("-File", command)
        self.assertNotIn("-EncodedCommand", command)
        self.assertLess(len(" ".join(command)), 1024)
        script = scripts[0]
        self.assertIn("C:\\Users\\test\\AppData\\Local\\npm\\codex.cmd", script)
        self.assertIn("--version", script)
        self.assertIn("HiddenProcessProxy", script)
        self.assertIn("Add-Type", script)
        self.assertIn("JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE", app.WINDOWS_HIDDEN_PROXY_CSHARP)
        self.assertIn("destination.Flush()", app.WINDOWS_HIDDEN_PROXY_CSHARP)

    def test_powershell_scripts_are_cached_atomically_without_command_payloads(self) -> None:
        with tempfile.TemporaryDirectory() as tmp, patch.object(
            app,
            "powershell_script_cache_dir",
            return_value=Path(tmp),
        ):
            first = app.cached_powershell_script("Write-Output 'ok'")
            second = app.cached_powershell_script("Write-Output 'ok'\r\n")
            first.write_text("corrupted", encoding="utf-8")
            repaired = app.cached_powershell_script("Write-Output 'ok'")

            self.assertEqual(first, second)
            self.assertEqual(first, repaired)
            self.assertTrue(repaired.read_bytes().startswith(b"\xef\xbb\xbf"))
            self.assertEqual(repaired.read_text(encoding="utf-8-sig"), "Write-Output 'ok'\n")
            self.assertEqual(list(Path(tmp).glob("script-*.ps1")), [repaired])

    def test_public_error_message_never_exposes_process_commands_or_credentials(self) -> None:
        timeout = app.subprocess.TimeoutExpired(
            cmd=["powershell.exe", "-EncodedCommand", "A" * 4000],
            timeout=30,
        )
        process_error = app.subprocess.CalledProcessError(
            1,
            ["powershell.exe", "-File", "C:/private/internal.ps1"],
        )

        timeout_message = app.public_error_message(timeout)
        process_message = app.public_error_message(process_error, "Comando non riuscito.")
        credential_message = app.public_error_message("api_key=synthetic-test-secret")

        self.assertEqual(timeout_message, "Operazione temporaneamente lenta; nuovo tentativo automatico.")
        self.assertEqual(process_message, "Comando non riuscito.")
        self.assertNotIn("EncodedCommand", timeout_message)
        self.assertNotIn("internal.ps1", process_message)
        self.assertNotIn("synthetic-test-secret", credential_message)

    def test_discover_codex_app_sessions_reads_index_and_thread_settings(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            codex_home = root / ".codex"
            sessions = codex_home / "sessions" / "2026" / "01" / "02"
            sessions.mkdir(parents=True)
            session = "aaaaaaaa-1111-4111-8111-aaaaaaaaaaaa"
            rollout = sessions / f"rollout-2026-01-02T10-00-00-{session}.jsonl"
            rollout.write_text(
                "\n".join(
                    json.dumps(row)
                    for row in [
                        {
                            "timestamp": "2026-01-02T10:00:00Z",
                            "type": "session_meta",
                            "payload": {"id": session, "cwd": str(root)},
                        },
                        {
                            "timestamp": "2026-01-02T10:01:00Z",
                            "type": "event_msg",
                            "payload": {"type": "user_message", "message": "first prompt"},
                        },
                        {
                            "timestamp": "2026-01-02T10:02:00Z",
                            "type": "response_item",
                            "payload": {
                                "type": "message",
                                "role": "user",
                                "content": [{"type": "input_text", "text": "latest user request"}],
                            },
                        },
                        {
                            "timestamp": "2026-01-02T10:03:00Z",
                            "type": "response_item",
                            "payload": {"type": "message", "role": "assistant", "content": []},
                        },
                    ]
                )
                + "\n",
                encoding="utf-8",
            )
            (codex_home / "session_index.jsonl").write_text(
                "\n".join(
                    [
                        json.dumps({"id": session, "thread_name": "Old title", "updated_at": "2026-01-02T10:00:00Z"}),
                        json.dumps({"id": session, "thread_name": "Newest Codex task", "updated_at": "2026-01-02T11:00:00Z"}),
                    ]
                ),
                encoding="utf-8",
            )
            connection = sqlite3.connect(codex_home / "state_5.sqlite")
            connection.execute(
                "CREATE TABLE threads (id TEXT, rollout_path TEXT, cwd TEXT, model TEXT, reasoning_effort TEXT, "
                "sandbox_policy TEXT, approval_mode TEXT, archived INTEGER, updated_at_ms INTEGER, "
                "recency_at_ms INTEGER, first_user_message TEXT)"
            )
            connection.execute(
                "INSERT INTO threads VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                (
                    session,
                    str(rollout),
                    str(root),
                    "gpt-test-codex",
                    "ultra",
                    json.dumps({"type": "disabled"}),
                    "never",
                    0,
                    1767351600000,
                    1767351600000,
                    "first prompt",
                ),
            )
            connection.commit()
            connection.close()
            payload = base64.urlsafe_b64encode(json.dumps({"email": "codex@example.com", "sub": "user-1"}).encode()).rstrip(b"=").decode()
            (codex_home / "auth.json").write_text(
                json.dumps({"auth_mode": "chatgpt", "tokens": {"account_id": "acct-1", "id_token": f"x.{payload}.x"}}),
                encoding="utf-8",
            )
            paths = app.resolve_paths(str(root), str(root / ".state"))

            real_connect = sqlite3.connect
            with patch.object(app.sqlite3, "connect", wraps=real_connect) as connect:
                thread_rows = app.codex_thread_rows(codex_home)

            self.assertIn(session, thread_rows)
            state_store_call = next(
                call
                for call in connect.call_args_list
                if "state_5.sqlite" in str(call.args[0])
            )
            self.assertIn("mode=ro", str(state_store_call.args[0]))
            self.assertTrue(state_store_call.kwargs["uri"])

            with patch.object(app, "find_codex_executable", return_value=root / "codex"):
                chats = app.discover_codex_app_sessions(paths)

            self.assertEqual(len(chats), 1)
            chat = chats[0]
            self.assertEqual(chat.provider, app.PROVIDER_CODEX)
            self.assertEqual(chat.title, "Newest Codex task")
            self.assertEqual(chat.model, "gpt-test-codex")
            self.assertEqual(chat.effort_level, "ultra")
            self.assertEqual(chat.sandbox_mode, "danger-full-access")
            self.assertEqual(chat.approval_policy, "never")
            self.assertIsNone(chat.last_user_message)
            self.assertEqual(app.latest_user_message_for_chat(chat), "latest user request")
            rollout.unlink()
            self.assertIsNone(app.latest_user_message_for_chat(chat))
            self.assertTrue(chat.can_queue)

    def test_run_codex_preserves_settings_and_clears_external_api_key(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            fake = root / "codex"
            fake.write_text(
                "#!/usr/bin/env python3\n"
                "import json, os, sys\n"
                "prompt = sys.stdin.read()\n"
                "print(json.dumps({'args': sys.argv[1:], 'prompt': prompt, 'api_key': os.environ.get('OPENAI_API_KEY'), 'codex_home': os.environ.get('CODEX_HOME')}))\n",
                encoding="utf-8",
            )
            fake.chmod(fake.stat().st_mode | 0o111)
            paths = app.Paths(root, root / ".state", root / ".state" / "queue.json", root / ".state" / "logs")
            item = {
                "provider": app.PROVIDER_CODEX,
                "session_id": "bbbbbbbb-2222-4222-8222-bbbbbbbbbbbb",
                "cwd": str(root),
                "prompt": "continua",
                "fingerprint": {
                    "effective": {
                        "model": "gpt-test-codex",
                        "effortLevel": "ultra",
                        "sandboxMode": "workspace-write",
                        "approvalPolicy": "on-request",
                    }
                },
            }

            with patch.dict(app.os.environ, {"OPENAI_API_KEY": "invalid-external-key"}):
                result = app.run_codex(paths, fake, item, timeout=10)

            self.assertEqual(result.returncode, 0)
            output = json.loads(result.stdout)
            self.assertIsNone(output["api_key"])
            self.assertEqual(output["codex_home"], str(paths.codex_home))
            self.assertEqual(output["prompt"], "continua")
            self.assertEqual(output["args"][:4], ["exec", "resume", "--json", "--skip-git-repo-check"])
            self.assertIn("model_reasoning_effort='ultra'", output["args"])
            self.assertIn("sandbox_mode='workspace-write'", output["args"])
            self.assertIn("approval_policy='on-request'", output["args"])
            self.assertNotIn("--dangerously-bypass-approvals-and-sandbox", output["args"])

    def test_codex_subprocess_env_converts_home_for_windows_cli(self) -> None:
        codex_home = Path("/mnt/c/Users/Example/.codex")
        with patch.dict(
            app.os.environ,
            {"CODEX_HOME": "/tmp/wrong-account", "OPENAI_API_KEY": "invalid-external-key"},
        ):
            env = app.codex_subprocess_env(codex_home, windows=True)

        self.assertEqual(env["CODEX_HOME"], r"C:\Users\Example\.codex")
        self.assertNotIn("OPENAI_API_KEY", env)

    def test_codex_transcript_detects_prompt_and_structured_limit(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            transcript = root / "rollout.jsonl"
            reset_epoch = int((dt.datetime.now(app.UTC) + dt.timedelta(hours=1)).timestamp())
            rows = [
                {
                    "timestamp": app.now_utc(),
                    "type": "event_msg",
                    "payload": {"type": "user_message", "message": "continua"},
                },
                {
                    "timestamp": app.now_utc(),
                    "type": "event_msg",
                    "payload": {
                        "type": "token_count",
                        "rate_limits": {
                            "rate_limit_reached_type": "primary",
                            "primary": {"used_percent": 100, "resets_at": reset_epoch},
                        },
                    },
                },
            ]
            transcript.write_text("\n".join(json.dumps(row) for row in rows), encoding="utf-8")
            chat = app.Chat(
                session_id="cccccccc-3333-4333-8333-cccccccccccc",
                title="Codex",
                cwd=str(root),
                permission_mode=None,
                model="gpt-test",
                jsonl_path=transcript,
                last_timestamp=app.now_utc(),
                message_count=-1,
                last_prompt=None,
                provider=app.PROVIDER_CODEX,
            )

            self.assertTrue(app.codex_prompt_recorded_after(transcript, "continua", dt.datetime.now(app.UTC) - dt.timedelta(minutes=1)))
            reset = app.latest_rate_limit_reset_from_chat(chat)
            self.assertIsNotNone(reset)
            self.assertEqual(int(reset.timestamp()), reset_epoch)

    def test_codex_recovery_retries_failed_prompt_without_duplicate(self) -> None:
        turns = [
            {
                "id": "done",
                "status": "completed",
                "items": [
                    {"type": "userMessage", "content": [{"type": "text", "text": "prima"}]},
                    {"type": "agentMessage", "text": "completato"},
                ],
            },
            {
                "id": "failed-1",
                "status": "failed",
                "error": {"message": "usage limit reached"},
                "items": [
                    {"type": "userMessage", "content": [{"type": "text", "text": "messaggio oltre il limite"}]},
                ],
            },
        ]

        plan = app.codex_recovery_plan_from_turns(turns)

        self.assertEqual(plan.kind, "retry_failed_prompt")
        self.assertEqual(plan.prompt, "messaggio oltre il limite")
        self.assertEqual(plan.rollback_turn_ids, ("failed-1",))
        self.assertEqual(plan.followup_prompts, ())

    def test_codex_recovery_continues_interrupted_work_then_queues_failed_messages(self) -> None:
        turns = [
            {
                "id": "interrupted",
                "status": "interrupted",
                "items": [
                    {"type": "userMessage", "content": [{"type": "text", "text": "completa il progetto"}]},
                    {"type": "agentMessage", "text": "Ho modificato i file, ora eseguo i test."},
                    {"type": "commandExecution", "status": "completed"},
                ],
            },
            {
                "id": "failed-1",
                "status": "failed",
                "items": [
                    {"type": "userMessage", "content": [{"type": "text", "text": "primo messaggio in coda"}]},
                ],
            },
            {
                "id": "failed-2",
                "status": "failed",
                "items": [
                    {"type": "userMessage", "content": [{"type": "text", "text": "secondo messaggio in coda"}]},
                ],
            },
        ]

        plan = app.codex_recovery_plan_from_turns(turns)

        self.assertEqual(plan.kind, "continue_interrupted")
        self.assertEqual(plan.prompt, app.RECOVERY_PROMPT)
        self.assertEqual(plan.rollback_turn_ids, ("failed-1", "failed-2"))
        self.assertEqual(
            plan.followup_prompts,
            ("primo messaggio in coda", "secondo messaggio in coda"),
        )

    def test_prepare_codex_recovery_rolls_back_once_and_queues_followups_once(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            paths = app.Paths(root, root / ".state", root / ".state" / "queue.json", root / ".state" / "logs")
            state = {
                "session_id": "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa",
                "title": "Codex recovery",
                "cwd": str(root),
                "provider": app.PROVIDER_CODEX,
                "source": "Codex App",
                "source_key": "codex_app",
                "jsonl_path": str(root / "rollout.jsonl"),
                "fingerprint": {"effective": {"model": "gpt-test"}},
            }
            queue = {"version": 1, "items": [], "recovery": None, "auto_continue": state}
            plan = app.CodexRecoveryPlan(
                prompt="primo",
                kind="retry_failed_prompt",
                rollback_turn_ids=("turn-1", "turn-2", "turn-3"),
                followup_prompts=("secondo", "terzo"),
                source_turn_ids=("turn-1", "turn-2", "turn-3"),
            )

            with patch.object(app, "codex_recovery_plan", return_value=plan), patch.object(
                app, "apply_codex_rollback", return_value=True
            ) as rollback:
                app.prepare_codex_recovery_state(paths, root / "codex", queue, state)
                app.prepare_codex_recovery_state(paths, root / "codex", queue, state)

            rollback.assert_called_once_with(
                root / "codex",
                state["session_id"],
                ("turn-1", "turn-2", "turn-3"),
                codex_home=paths.codex_home,
            )
            self.assertEqual(state["prompt"], "primo")
            self.assertEqual(state["action"], "retry_failed_prompt")
            self.assertTrue(state["rollback_applied"])
            self.assertTrue(state["followups_queued"])
            self.assertEqual([item["prompt"] for item in queue["items"]], ["secondo", "terzo"])
            self.assertTrue(all(item["priority"] == app.CODEX_RECOVERY_PRIORITY for item in queue["items"]))
            self.assertEqual([item["recovery_sequence"] for item in queue["items"]], [1, 2])

    def test_apply_codex_rollback_is_idempotent_after_persisted_rollback(self) -> None:
        with patch.object(
            app,
            "codex_thread_turns",
            return_value=[{"id": "completed", "status": "completed", "items": []}],
        ), patch.object(app, "codex_app_server_request") as request:
            changed = app.apply_codex_rollback(
                Path("codex"),
                "thread-id",
                ("already-removed",),
                codex_home=Path("home"),
            )

        self.assertFalse(changed)
        request.assert_not_called()

    def test_run_codex_uses_structured_transcript_reset_when_output_has_no_time(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            reset_epoch = int((dt.datetime.now(app.UTC) + dt.timedelta(hours=2)).timestamp())
            transcript = root / "rollout.jsonl"
            transcript.write_text(
                json.dumps(
                    {
                        "timestamp": app.now_utc(),
                        "type": "event_msg",
                        "payload": {
                            "type": "token_count",
                            "rate_limits": {
                                "rate_limit_reached_type": "primary",
                                "primary": {"used_percent": 100, "resets_at": reset_epoch},
                            },
                        },
                    }
                ),
                encoding="utf-8",
            )
            fake = root / "codex"
            fake.write_text(
                "#!/usr/bin/env python3\n"
                "import sys\n"
                "sys.stdin.read()\n"
                "print('usage limit reached', file=sys.stderr)\n"
                "raise SystemExit(1)\n",
                encoding="utf-8",
            )
            fake.chmod(fake.stat().st_mode | 0o111)
            paths = app.Paths(root, root / ".state", root / ".state" / "queue.json", root / ".state" / "logs")
            item = {
                "provider": app.PROVIDER_CODEX,
                "session_id": "eeeeeeee-5555-4555-8555-eeeeeeeeeeee",
                "cwd": str(root),
                "prompt": "continua",
                "jsonl_path": str(transcript),
                "fingerprint": {"effective": {}},
            }

            result = app.run_codex(paths, fake, item, timeout=10)

            self.assertTrue(result.rate_limited)
            self.assertIsNotNone(result.reset_at)
            self.assertEqual(int(app.parse_iso(result.reset_at).timestamp()), reset_epoch)

    def test_mask_email_keeps_similar_accounts_distinguishable(self) -> None:
        self.assertEqual(app.mask_email("sample.user@example.com"), "sam***er@example.com")
        self.assertEqual(app.mask_email("sample.store@example.com"), "sam***re@example.com")

    def test_codex_live_limit_status_includes_named_model_windows(self) -> None:
        now = dt.datetime(2026, 7, 18, 4, 0, tzinfo=app.UTC)
        first_reset = int(dt.datetime(2026, 7, 24, 11, 21, 52, tzinfo=app.UTC).timestamp())
        second_reset = int(dt.datetime(2026, 7, 25, 2, 25, 12, tzinfo=app.UTC).timestamp())
        status = app.codex_limit_status(
            {
                "rateLimitsByLimitId": {
                    "codex": {
                        "limitId": "codex",
                        "primary": {
                            "usedPercent": 64,
                            "windowDurationMins": 10080,
                            "resetsAt": first_reset,
                        },
                        "planType": "pro",
                    },
                    "codex_spark": {
                        "limitId": "codex_spark",
                        "limitName": "Codex Spark",
                        "primary": {
                            "usedPercent": 0,
                            "windowDurationMins": 10080,
                            "resetsAt": second_reset,
                        },
                    },
                }
            },
            now=now,
        )

        self.assertFalse(status["limited"])
        self.assertEqual(status["plan"], "pro")
        self.assertEqual(len(status["windows"]), 2)
        self.assertEqual(status["windows"][1]["label"], "Codex Spark: Settimanale")
        self.assertEqual(int(app.parse_iso(status["next_reset_at"]).timestamp()), first_reset)

    def test_refresh_account_limits_keeps_codex_passive_by_default(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            paths = app.Paths(root, root / ".state", root / ".state" / "queue.json", root / ".state" / "logs")
            codex_exe = root / "codex.exe"
            codex_exe.touch()
            codex = app.AccountInfo(
                "codex:account",
                "ch***@example.com",
                "codex-id",
                None,
                app.short_hash("chatgpt@example.com"),
                app.now_utc(),
            )

            with (
                patch.object(app, "active_codex_account", return_value=codex),
                patch.object(app, "active_limit_account_keys", return_value={codex.key}),
                patch.object(app, "codex_transcript_limit_updates", return_value={}),
                patch.object(app, "indexed_codex_transcript_limit_updates", return_value={}),
                patch.object(app, "codex_app_server_request") as app_server,
            ):
                result = app.refresh_account_limits(paths, codex_exe, force=True)

            self.assertEqual(result["codex_access"], "passive")
            app_server.assert_not_called()

    @unittest.skipUnless(shutil.which("node"), "Node.js is required for JavaScript localization checks")
    def test_dashboard_localization_is_complete_and_uses_browser_locale(self) -> None:
        core = web.HTML.split("// I18N_CORE_START", 1)[1].split("// I18N_CORE_END", 1)[0]
        script = core + r"""
const result = {
  enKeys: Object.keys(I18N.en).sort(),
  itKeys: Object.keys(I18N.it).sort(),
  locales: ["it-IT", "it-CH", "en-US", "fr-FR"].map(languageForLocale),
  pageLanguages: [
    languageForPage("it-IT", ""),
    languageForPage("it-IT", "?lang=en"),
    languageForPage("en-US", "?lang=it"),
    languageForPage("en-US", "?lang=unsupported"),
  ],
  enQueued: translate("en", "queuedMessages", { count: 3 }),
  itQueued: translate("it", "queuedMessages", { count: 3 }),
  enWaiting: translate("en", "autoWaitingRetry", {
    id: "12345678",
    title: " · Recovery",
    runner: "runner active",
  }),
  itWaiting: translate("it", "autoWaitingRetry", {
    id: "12345678",
    title: " · Recovery",
    runner: "runner attivo",
  }),
  enRuntimeError: translateRuntimeMessage("en", "Impostazioni cambiate: account diverso"),
  itRuntimeError: translateRuntimeMessage("it", "Impostazioni cambiate: account diverso"),
};
process.stdout.write(JSON.stringify(result));
"""
        completed = subprocess.run(
            [shutil.which("node") or "node", "-e", script],
            check=True,
            capture_output=True,
            text=True,
        )
        result = json.loads(completed.stdout)

        self.assertEqual(result["enKeys"], result["itKeys"])
        self.assertEqual(result["locales"], ["it", "it", "en", "en"])
        self.assertEqual(result["pageLanguages"], ["it", "en", "it", "en"])
        self.assertEqual(result["enQueued"], "Queued 3 messages.")
        self.assertEqual(result["itQueued"], "Accodati 3 messaggi.")
        self.assertIn("no message was sent", result["enWaiting"])
        self.assertIn("nessun messaggio inviato", result["itWaiting"])
        self.assertEqual(result["enRuntimeError"], "Settings changed: different account")
        self.assertEqual(result["itRuntimeError"], "Impostazioni cambiate: account diverso")
        self.assertIn('languageForPage(USER_LOCALE, window.location.search)', web.HTML)
        self.assertIn('document.documentElement.lang = CURRENT_LANG', web.HTML)
        self.assertNotIn('CURRENT_LANG === "it"', web.HTML)

    def test_rate_limit_detection_and_relative_reset(self) -> None:
        text = "Claude AI usage limit reached. Try again in 1 hour 15 minutes."
        self.assertTrue(app.is_rate_limit_text(text))
        reset = app.parse_reset_time(text)
        self.assertIsNotNone(reset)

    def test_weekly_limit_detection_and_reset_clock(self) -> None:
        text = "You've hit your weekly limit · resets 9am (Europe/Rome)"
        self.assertTrue(app.is_rate_limit_text(text))
        reset = app.parse_reset_time(text)
        self.assertIsNotNone(reset)
        self.assertEqual(reset.hour, 9)
        self.assertEqual(reset.minute, 0)

    def test_retry_time_after_limit_adds_reset_delay(self) -> None:
        result = app.RunResult(
            returncode=1,
            stdout="",
            stderr="You've hit your weekly limit · resets 9am (Europe/Rome)",
            rate_limited=True,
            reset_at="2026-01-01T09:00:00+01:00",
        )

        retry_at = app.parse_iso(app.retry_time_after_limit(result, poll_seconds=300))

        self.assertIsNotNone(retry_at)
        expected = app.parse_iso(result.reset_at) + dt.timedelta(seconds=app.RATE_LIMIT_RESET_DELAY_SECONDS)
        self.assertEqual(retry_at, expected)

    def test_permission_wait_detection(self) -> None:
        text = "Le scritture e ora anche i comandi Bash richiedono approvazione."
        self.assertTrue(app.is_permission_wait_text(text))

    def test_queue_roundtrip(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            queue = Path(tmp) / "queue.json"
            data = {"version": 1, "items": [{"id": "a", "status": "pending", "provider": "codex"}]}
            app.save_queue(queue, data)
            loaded = app.load_queue(queue)
            self.assertEqual(loaded["items"][0]["id"], "a")

    def test_pending_items_sort_by_priority_then_order(self) -> None:
        queue = {
            "items": [
                {"id": "normal-1", "status": "pending", "provider": "codex", "priority": 100, "order": 0},
                {"id": "urgent", "status": "pending", "provider": "codex", "priority": 0, "order": 5},
                {"id": "normal-2", "status": "pending", "provider": "codex", "priority": 100, "order": 1},
                {"id": "done", "status": "done", "priority": 0, "order": 0},
            ]
        }

        self.assertEqual(
            [item["id"] for item in app.pending_items(queue)],
            ["urgent", "normal-1", "normal-2"],
        )
