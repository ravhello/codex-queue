from __future__ import annotations
import argparse
import copy
import json
import os
import signal
import subprocess
import sys
import threading
import time
import uuid
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any
from urllib.parse import parse_qs, urlparse
from . import __version__, app
PROJECT_ROOT = Path(__file__).resolve().parents[1]
ASSET_DIR = Path(__file__).resolve().parent / "assets"
FAVICON_PATH = ASSET_DIR / "codex-queue.ico"
FAVICON_PNG_PATH = ASSET_DIR / "codex-queue-32.png"
RUNNER_MODULES = ("codex_queue",)
def split_messages(raw: str) -> list[str]:
    messages: list[str] = []
    buffer: list[str] = []
    for line in raw.splitlines():
        if line.strip() == "---":
            text = "\n".join(buffer).strip()
            if text:
                messages.append(text)
            buffer = []
        else:
            buffer.append(line)
    text = "\n".join(buffer).strip()
    if text:
        messages.append(text)
    return messages


def chat_to_dict(chat: app.Chat) -> dict[str, Any]:
    last_user_message = chat.last_user_message
    logical_session_id = chat.logical_session_id or chat.session_id
    return {
        "provider": chat.provider,
        "session_id": chat.session_id,
        "logical_session_id": logical_session_id,
        "session_aliases": list(chat.session_aliases),
        "short_id": logical_session_id[:8],
        "title": chat.title,
        "cwd": chat.cwd,
        "model": chat.model,
        "effort_level": chat.effort_level,
        "sandbox_mode": chat.sandbox_mode,
        "approval_policy": chat.approval_policy,
        "personality": chat.personality,
        "archived": chat.archived,
        "last_timestamp": chat.last_timestamp,
        "message_count": chat.message_count,
        "last_prompt": chat.last_prompt,
        "last_user_message": last_user_message,
        "last_user_message_loaded": last_user_message is not None,
        "jsonl_path": str(chat.jsonl_path),
        "source": chat.source,
        "source_key": chat.source_key,
        "can_queue": chat.can_queue,
        "account_key": chat.account_key,
        "account_short_key": chat.account_key.removeprefix("codex:")[:8] if chat.account_key else None,
        "account_label": chat.account_label,
        "account_status": chat.account_status,
        "account_copies": list(chat.account_copies),
    }


def queue_summary(queue: dict[str, Any]) -> dict[str, int]:
    counts = {
        status: 0
        for status in [app.STATUS_PENDING, app.STATUS_DONE, app.STATUS_FAILED, app.STATUS_BLOCKED, app.STATUS_RECOVERY]
    }
    for item in queue.get("items", []):
        status = item.get("status")
        if status in counts:
            counts[status] += 1
    if app.active_recovery(queue):
        counts[app.STATUS_RECOVERY] += 1
    return counts


def auto_continue_payload(
    queue: dict[str, Any],
    selected: dict[str, Any] | None = None,
) -> dict[str, Any]:
    states = app.auto_continue_states(queue)
    return {
        "auto_continue": selected if isinstance(selected, dict) else app.sync_auto_continue_legacy(queue),
        "auto_continues": states,
    }


class WebState:
    def __init__(self, paths: app.Paths, codex_exe: Path | None):
        self.paths = paths
        self.codex_exe = codex_exe
        self.runner: subprocess.Popen[str] | None = None
        self.runner_log = paths.state_dir / "visual-runner.log"
        self.runner_pid_file = paths.state_dir / "visual-runner.pid"
        self.lock = threading.RLock()
        self._chats_cache: list[app.Chat] = []
        self._chats_cache_at = 0.0
        self._chats_refreshing = False
        self._chats_refresh_started_at = 0.0
        self._chats_generation = 0
        self._codex_version_cache: str | None = None
        self._codex_version_cache_at = 0.0
        self._account_sync_stop = threading.Event()
        self._account_sync_thread: threading.Thread | None = None
        self._account_sync_poll_seconds = 10.0
        self._account_sync_last_check_at: str | None = None
        self._account_sync_cycle_started_at: str | None = None
        self._account_sync_last_duration_seconds: float | None = None
        self._account_sync_last_error: str | None = None
        self._account_sync_last_result: dict[str, Any] = {}
        self._runner_paused = False
        self._runner_monitor_stop = threading.Event()
        self._runner_monitor_thread: threading.Thread | None = None
        self._runner_monitor_poll_seconds = 5.0
        self._runner_monitor_last_check_at: str | None = None
        self._runner_monitor_last_error: str | None = None
        self._account_dashboard_cache: dict[str, Any] = {}
        self._account_dashboard_cache_error: str | None = None
        self.refresh_account_dashboard_cache()

    def refresh_account_dashboard_cache(self) -> dict[str, Any]:
        try:
            snapshot = {
                "active_codex_account": app.account_public_dict(app.active_codex_account(self.paths)),
                "account_index": app.account_index_public(self.paths),
                "account_limits": app.account_limit_overview(self.paths),
            }
        except Exception as exc:
            with self.lock:
                self._account_dashboard_cache_error = app.public_error_message(
                    exc,
                    "Stato account non disponibile.",
                )
                return copy.deepcopy(self._account_dashboard_cache)
        with self.lock:
            self._account_dashboard_cache = snapshot
            self._account_dashboard_cache_error = None
            return copy.deepcopy(snapshot)

    def account_dashboard_snapshot(self) -> dict[str, Any]:
        with self.lock:
            return copy.deepcopy(self._account_dashboard_cache)

    def base_command(self) -> list[str]:
        command = [
            sys.executable,
            "-u",
            "-m",
            "codex_queue",
            "--state-dir",
            str(self.paths.state_dir),
        ]
        if self.codex_exe is not None:
            command.extend(["--codex", str(self.codex_exe)])
        return command

    def process_command(self, pid: int) -> str | None:
        if pid <= 0 or os.name == "nt":
            # Windows runners are managed through their owned Popen handle.
            return None
        try:
            return Path(f"/proc/{pid}/cmdline").read_bytes().replace(b"\0", b" ").decode(errors="replace").strip()
        except OSError:
            return None

    def process_running(self, pid: int) -> bool:
        return bool(self.process_command(pid))

    def command_is_runner_for_state(self, command: str | None) -> bool:
        if not command:
            return False
        padded = f" {command} "
        state_dir = str(self.paths.state_dir)
        state_matches = (
            f" --state-dir {state_dir} " in padded
            or f" --state-dir={state_dir} " in padded
        )
        return bool(
            state_matches
            and any(f" -m {module} " in padded for module in RUNNER_MODULES)
            and " run " in padded
        )

    def runner_process_from_pid_file(self) -> tuple[int | None, str | None]:
        try:
            pid = int(self.runner_pid_file.read_text(encoding="utf-8").strip())
        except (OSError, ValueError):
            return None, None
        command = self.process_command(pid)
        if not self.command_is_runner_for_state(command):
            return None, None
        return (pid, command) if self.process_running(pid) else (None, None)

    def discover_external_runner(self) -> tuple[int | None, str | None]:
        proc_root = Path("/proc")
        if not proc_root.exists():
            return None, None
        for entry in proc_root.iterdir():
            if not entry.name.isdigit():
                continue
            pid = int(entry.name)
            command = self.process_command(pid)
            if self.command_is_runner_for_state(command) and ".web" not in command:
                return pid, command
        return None, None

    def runner_status(self) -> dict[str, Any]:
        with self.lock:
            running = self.runner is not None and self.runner.poll() is None
            exit_code = None if self.runner is None or running else self.runner.returncode
            pid = self.runner.pid if self.runner is not None and running else None
            command = " ".join(self.runner.args) if self.runner is not None and running and isinstance(self.runner.args, list) else None
            monitor = self._runner_monitor_thread
            automatic = bool(monitor and monitor.is_alive())
            automatic_poll_seconds = self._runner_monitor_poll_seconds
            automatic_last_check_at = self._runner_monitor_last_check_at
            automatic_last_error = self._runner_monitor_last_error
        source = "managed" if running else None
        if not running:
            pid, command = self.runner_process_from_pid_file()
            if pid is not None:
                running = True
                exit_code = None
                source = "pid-file"
        if not running:
            pid, command = self.discover_external_runner()
            if pid is not None:
                running = True
                exit_code = None
                source = "external"
        tail = ""
        try:
            lines = self.runner_log.read_text(encoding="utf-8", errors="replace").splitlines()
            tail = "\n".join(lines[-80:])
        except OSError:
            pass
        return {
            "app_version": __version__,
            "running": running,
            "exit_code": exit_code,
            "pid": pid,
            "source": source,
            "command": command,
            "log_path": str(self.runner_log),
            "log_tail": tail,
            "automatic": automatic and not self._runner_paused,
            "automatic_poll_seconds": automatic_poll_seconds,
            "automatic_last_check_at": automatic_last_check_at,
            "automatic_last_error": automatic_last_error,
        }

    def refresh_chats_background(self) -> None:
        with self.lock:
            if self._chats_refreshing:
                return
            self._chats_refreshing = True
            generation = self._chats_generation

        def worker() -> None:
            tasks = None
            try:
                tasks = app.discover_agent_chats(self.paths, self.codex_exe)
            except (OSError, ValueError):
                pass
            finally:
                with self.lock:
                    self._chats_refreshing = False
                    retry = generation != self._chats_generation
                    if tasks is not None and not retry:
                        self._chats_cache = tasks
                        self._chats_cache_at = time.monotonic()
                if retry:
                    self.refresh_chats_background()

        threading.Thread(target=worker, name="codex-queue-discovery", daemon=True).start()

    def chats(self, max_age_seconds: int = 15) -> list[app.Chat]:
        if max_age_seconds == 0:
            return app.discover_agent_chats(self.paths, self.codex_exe)
        with self.lock:
            fresh = time.monotonic() - self._chats_cache_at < max_age_seconds
        if not fresh:
            self.refresh_chats_background()
        return self.cached_chats()

    def cached_chats(self) -> list[app.Chat]:
        with self.lock:
            return list(self._chats_cache)

    def invalidate_chats(self) -> None:
        with self.lock:
            self._chats_cache_at = 0.0
            self._chats_generation += 1
        self.refresh_chats_background()

    def codex_version(self, max_age_seconds: int = 300) -> str | None:
        if self.codex_exe is None:
            return None
        now = time.monotonic()
        with self.lock:
            if self._codex_version_cache is not None and now - self._codex_version_cache_at < max_age_seconds:
                return self._codex_version_cache
        try:
            result = app.run_codex_cli_command(self.codex_exe, ["--version"], timeout=30)
            version = (result.stdout or result.stderr).strip()
        except subprocess.TimeoutExpired:
            version = "verifica versione non disponibile"
        except (OSError, subprocess.SubprocessError):
            version = "verifica versione non riuscita"
        with self.lock:
            self._codex_version_cache = version
            self._codex_version_cache_at = now
        return version

    def sync_linked_accounts_once(self) -> dict[str, Any]:
        started = time.monotonic()
        with self.lock:
            self._account_sync_cycle_started_at = app.now_utc()
        results: dict[str, Any] = {}
        errors: list[str] = []
        try:
            results["codex"] = app.sync_codex_linked_threads(self.paths)
            errors.extend(app.public_error_message(err) for err in results["codex"].get("errors", []))
            if results["codex"].get("updated") or results["codex"].get("deleted"):
                self.invalidate_chats()
        except Exception as exc:
            errors.append(app.public_error_message(exc))
        try:
            results["limits"] = app.refresh_account_limits(
                self.paths, self.codex_exe, chats=self.cached_chats(), allow_codex_live=False,
            )
            errors.extend(results["limits"].get("errors", []))
            self.refresh_account_dashboard_cache()
        except Exception as exc:
            errors.append(app.public_error_message(exc))
        with self.lock:
            self._account_sync_last_check_at = app.now_utc()
            self._account_sync_cycle_started_at = None
            self._account_sync_last_duration_seconds = time.monotonic() - started
            self._account_sync_last_error = " | ".join(errors) or None
            self._account_sync_last_result = results
        return results

    def account_sync_status(self) -> dict[str, Any]:
        with self.lock:
            thread = self._account_sync_thread
            return {
                "running": bool(thread and thread.is_alive()),
                "poll_seconds": self._account_sync_poll_seconds,
                "last_check_at": self._account_sync_last_check_at,
                "cycle_started_at": self._account_sync_cycle_started_at,
                "in_progress": self._account_sync_cycle_started_at is not None,
                "last_duration_seconds": self._account_sync_last_duration_seconds,
                "last_error": self._account_sync_last_error,
                "last_result": self._account_sync_last_result,
            }

    def start_account_sync_monitor(self, poll_seconds: float = 10.0) -> dict[str, Any]:
        with self.lock:
            if self._account_sync_thread and self._account_sync_thread.is_alive():
                return self.account_sync_status()
            self._account_sync_poll_seconds = max(1.0, poll_seconds)
            self._account_sync_stop.clear()

            def worker() -> None:
                while not self._account_sync_stop.is_set():
                    self.sync_linked_accounts_once()
                    self.chats()
                    self._account_sync_stop.wait(self._account_sync_poll_seconds)

            self._account_sync_thread = threading.Thread(target=worker, name="codex-queue-accounts", daemon=True)
            self._account_sync_thread.start()
        return self.account_sync_status()

    def stop_account_sync_monitor(self) -> dict[str, Any]:
        self._account_sync_stop.set()
        with self.lock:
            thread = self._account_sync_thread
        if thread is not None and thread.is_alive():
            thread.join(timeout=5)
        return self.account_sync_status()

    def start_runner(self, poll_seconds: int = 60, *, manual: bool = True) -> dict[str, Any]:
        existing = self.runner_status()
        if existing["running"]:
            return existing
        with self.lock:
            if manual:
                self._runner_paused = False
            elif self._runner_paused:
                return self.runner_status()
            if self.runner is not None and self.runner.poll() is None:
                return self.runner_status()
            self.runner_log.parent.mkdir(parents=True, exist_ok=True)
            log_handle = self.runner_log.open("a", encoding="utf-8")
            try:
                log_handle.write(f"\n--- runner start {app.now_utc()} ---\n")
                log_handle.flush()
                command = self.base_command() + ["run", "--poll-seconds", str(poll_seconds)]
                self.runner = subprocess.Popen(
                    command,
                    cwd=PROJECT_ROOT,
                    env={
                        **os.environ,
                        "PYTHONIOENCODING": "utf-8",
                        "CODEX_HOME": str(self.paths.codex_home),
                        "CODEX_QUEUE_WINDOWS_HOME": str(self.paths.windows_home),
                    },
                    stdout=log_handle,
                    stderr=subprocess.STDOUT,
                    text=True,
                    **app.background_process_kwargs(),
                )
            finally:
                log_handle.close()
            self.runner_pid_file.write_text(str(self.runner.pid), encoding="utf-8")
        time.sleep(0.2)
        return self.runner_status()

    def queue_requires_runner(self) -> bool:
        queue = app.load_queue(self.paths.queue_file)
        recovery = app.active_recovery(queue)
        return not recovery.get("blocked") if recovery else bool(
            app.pending_items(queue)
            or any(item.get("status") == "running" for item in queue["items"])
            or app.active_auto_continue(queue)
        )

    def ensure_runner_for_pending_work(self) -> dict[str, Any]:
        requires_runner = False
        error: str | None = None
        try:
            requires_runner = self.queue_requires_runner()
            status = self.runner_status()
            if requires_runner and not status["running"]:
                status = self.start_runner(manual=False)
                if not status["running"] and status.get("exit_code") not in {None, 0}:
                    error = f"Runner terminato con codice {status['exit_code']}"
        except Exception as exc:
            status = self.runner_status()
            error = app.public_error_message(exc, "Controllo runner non riuscito.")
        with self.lock:
            self._runner_monitor_last_check_at = app.now_utc()
            self._runner_monitor_last_error = error
        return {"required": requires_runner, "runner": status, "error": error}

    def start_runner_monitor(self, poll_seconds: float = 5.0) -> dict[str, Any]:
        with self.lock:
            if self._runner_monitor_thread is not None and self._runner_monitor_thread.is_alive():
                return self.runner_status()
            self._runner_monitor_poll_seconds = max(1.0, float(poll_seconds))
            self._runner_monitor_stop.clear()

            def worker() -> None:
                while not self._runner_monitor_stop.is_set():
                    self.ensure_runner_for_pending_work()
                    if self._runner_monitor_stop.wait(self._runner_monitor_poll_seconds):
                        break

            self._runner_monitor_thread = threading.Thread(
                target=worker,
                name="codex-queue-runner-monitor",
                daemon=True,
            )
            self._runner_monitor_thread.start()
        return self.runner_status()

    def stop_runner_monitor(self) -> dict[str, Any]:
        self._runner_monitor_stop.set()
        with self.lock:
            thread = self._runner_monitor_thread
        if thread is not None and thread.is_alive():
            thread.join(timeout=5)
        return self.runner_status()

    def stop_runner(self) -> dict[str, Any]:
        with self.lock:
            self._runner_paused = True
            proc = self.runner
            if proc is not None and proc.poll() is None:
                proc.terminate()
            elif proc is None:
                pid, _ = self.runner_process_from_pid_file()
                if pid is None:
                    pid, _ = self.discover_external_runner()
                if pid is not None:
                    try:
                        os.kill(pid, signal.SIGTERM)
                    except OSError:
                        pass
        if proc is not None:
            try:
                proc.wait(timeout=5)
            except subprocess.TimeoutExpired:
                proc.kill()
                proc.wait(timeout=5)
        return self.runner_status()


class QueueRequestHandler(BaseHTTPRequestHandler):
    state: WebState

    def log_message(self, format: str, *args: Any) -> None:
        return

    def do_GET(self) -> None:
        if not self.valid_host():
            self.send_error(HTTPStatus.FORBIDDEN)
            return
        parsed = urlparse(self.path)
        try:
            if parsed.path == "/":
                self.send_html(HTML)
            elif parsed.path == "/favicon.ico":
                self.send_file(FAVICON_PATH, "image/x-icon")
            elif parsed.path == "/favicon-32.png":
                self.send_file(FAVICON_PNG_PATH, "image/png")
            elif parsed.path == "/api/doctor":
                self.send_json(self.api_doctor())
            elif parsed.path == "/api/chats":
                chats = self.state.chats()
                self.send_json({"chats": [chat_to_dict(chat) for chat in chats]})
            elif parsed.path == "/api/chat-preview":
                session_id = (parse_qs(parsed.query).get("session_id") or [""])[0]
                chat = app.find_chat_by_session(self.state.cached_chats(), session_id)
                if chat is None:
                    self.state.refresh_chats_background()
                    self.send_json(
                        {"error": "Elenco chat ancora in aggiornamento."},
                        HTTPStatus.SERVICE_UNAVAILABLE,
                    )
                else:
                    self.send_json(
                        {
                            "session_id": chat.session_id,
                            "last_user_message": app.latest_user_message_for_chat(chat),
                        }
                    )
            elif parsed.path == "/api/queue":
                queue = app.load_queue(self.state.paths.queue_file)
                self.send_json(
                    {
                        "items": queue.get("items", []),
                        "recovery": app.active_recovery(queue),
                        **auto_continue_payload(queue),
                        "summary": queue_summary(queue),
                        "queue_file": str(self.state.paths.queue_file),
                        "runner": self.state.runner_status(),
                    }
                )
            else:
                self.send_error(HTTPStatus.NOT_FOUND)
        except Exception as exc:
            self.send_json(
                {"error": app.public_error_message(exc, "Richiesta non riuscita.")},
                HTTPStatus.INTERNAL_SERVER_ERROR,
            )

    def do_POST(self) -> None:
        if not self.valid_host():
            self.send_error(HTTPStatus.FORBIDDEN)
            return
        parsed = urlparse(self.path)
        try:
            if self.headers.get("Content-Type", "").split(";", 1)[0].strip() != "application/json":
                self.send_json({"error": "Expected application/json."}, HTTPStatus.UNSUPPORTED_MEDIA_TYPE)
                return
            origin = self.headers.get("Origin")
            if origin is not None and origin != f"http://{self.headers.get('Host')}":
                self.send_json({"error": "Invalid origin."}, HTTPStatus.FORBIDDEN)
                return
            payload = self.read_json()
            if parsed.path == "/api/add":
                self.send_json(self.api_add(payload))
            elif parsed.path == "/api/remove":
                self.send_json(self.api_remove(payload))
            elif parsed.path == "/api/reset":
                self.send_json(self.api_reset(payload))
            elif parsed.path == "/api/check-settings":
                self.send_json(self.api_check_settings(payload))
            elif parsed.path == "/api/auto-continue":
                self.send_json(self.api_auto_continue(payload))
            elif parsed.path == "/api/transfer-chat":
                self.send_json(self.api_transfer_chat(payload))
            elif parsed.path == "/api/runner/start":
                self.send_json(self.state.start_runner(int(payload.get("poll_seconds") or 60)))
            elif parsed.path == "/api/runner/stop":
                self.send_json(self.state.stop_runner())
            else:
                self.send_error(HTTPStatus.NOT_FOUND)
        except Exception as exc:
            self.send_json(
                {"error": app.public_error_message(exc, "Richiesta non riuscita.")},
                HTTPStatus.INTERNAL_SERVER_ERROR,
            )

    def valid_host(self) -> bool:
        return self.headers.get("Host", "").split(":")[0].lower() in {"localhost", "127.0.0.1"}

    def read_json(self) -> dict[str, Any]:
        length = int(self.headers.get("content-length") or 0)
        if not 0 <= length <= 2 * 1024 * 1024:
            raise ValueError("Request body exceeds the allowed size.")
        if not length:
            return {}
        data = self.rfile.read(length)
        value = json.loads(data.decode("utf-8"))
        return value if isinstance(value, dict) else {}

    def send_html(self, html: str) -> None:
        body = html.encode("utf-8")
        try:
            self.send_response(HTTPStatus.OK)
            self.send_header("content-type", "text/html; charset=utf-8")
            self.send_header("cache-control", "no-store")
            self.send_header("content-length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)
        except (BrokenPipeError, ConnectionResetError):
            return

    def send_file(self, path: Path, content_type: str) -> None:
        if not path.exists():
            self.send_error(HTTPStatus.NOT_FOUND)
            return
        body = path.read_bytes()
        try:
            self.send_response(HTTPStatus.OK)
            self.send_header("content-type", content_type)
            self.send_header("cache-control", "no-store")
            self.send_header("content-length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)
        except (BrokenPipeError, ConnectionResetError):
            return

    def send_json(self, payload: dict[str, Any], status: HTTPStatus = HTTPStatus.OK) -> None:
        body = json.dumps(payload, ensure_ascii=False).encode("utf-8")
        try:
            self.send_response(status)
            self.send_header("content-type", "application/json; charset=utf-8")
            self.send_header("cache-control", "no-store")
            self.send_header("content-length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)
        except (BrokenPipeError, ConnectionResetError):
            return

    def api_doctor(self) -> dict[str, Any]:
        tasks = self.state.chats()
        snapshot = self.state.account_dashboard_snapshot()
        return {
            "app_version": __version__,
            "codex_exe": str(self.state.codex_exe) if self.state.codex_exe else None,
            "codex_version": self.state.codex_version(),
            "codex_chat_count": len(tasks),
            "queueable_chat_count": sum(task.can_queue for task in tasks),
            "local_time": app.now_utc(),
            "active_codex_account": snapshot.get("active_codex_account"),
            "account_index": snapshot.get("account_index") or {"accounts": []},
            "account_limits": snapshot.get("account_limits") or {"accounts": []},
            "account_sync": self.state.account_sync_status(),
            "runner": self.state.runner_status(),
        }

    def api_add(self, payload: dict[str, Any]) -> dict[str, Any]:
        session_id = str(payload.get("session_id") or "")
        raw_messages = str(payload.get("messages") or "")
        messages = split_messages(raw_messages)
        if not session_id:
            raise ValueError("Seleziona una chat.")
        if not messages:
            raise ValueError("Inserisci almeno un messaggio.")
        chats = self.state.chats(max_age_seconds=0)
        chat = app.find_chat_by_session(chats, session_id)
        if chat is None:
            raise ValueError("Chat non trovata.")
        account_error = app.account_mismatch_for_chat(self.state.paths, chat)
        if account_error:
            raise ValueError(account_error)
        if not chat.can_queue:
            raise ValueError(
                "Questa chat/task e' solo visibile: il suo contesto non e' disponibile per l'invio."
            )
        chat = app.remember_chat_account(self.state.paths, chat)
        fingerprint = app.settings_fingerprint(self.state.paths, chat)
        overrides = app.selected_setting_overrides(payload)
        priority = int(payload.get("priority") if isinstance(payload.get("priority"), int) else 100)
        available_at = app.known_limit_available_at(self.state.paths, chat)
        queue = app.load_queue(self.state.paths.queue_file)
        created = app.now_utc()
        start_order = len(queue.get("items", []))
        for offset, message in enumerate(messages):
            queue["items"].append(
                {
                    "id": str(app.uuid.uuid4())[:8],
                    "status": app.STATUS_PENDING,
                    "created_at": created,
                    "order": start_order + offset,
                    "priority": priority,
                    "session_id": chat.session_id,
                    "title": chat.title,
                    "cwd": chat.cwd,
                    "prompt": message,
                    "attempts": 0,
                    "not_before": None,
                    "limit_wait_until": available_at.isoformat() if available_at else None,
                    "last_error": None,
                    "last_log": None,
                    "fingerprint": fingerprint,
                    **overrides,
                    **app.chat_execution_fields(chat),
                }
            )
        app.save_queue(self.state.paths.queue_file, queue)
        return {
            "added": len(messages),
            "items": queue.get("items", []),
            "recovery": app.active_recovery(queue),
            **auto_continue_payload(queue),
            "summary": queue_summary(queue),
        }

    def api_remove(self, payload: dict[str, Any]) -> dict[str, Any]:
        item_id = str(payload.get("id") or "")
        if not item_id:
            raise ValueError("ID mancante.")
        queue = app.load_queue(self.state.paths.queue_file)
        if any(item.get("id") == item_id and item.get("status") == "running" for item in queue["items"]):
            raise ValueError("Il messaggio e' in esecuzione.")
        before = len(queue.get("items", []))
        queue["items"] = [item for item in queue.get("items", []) if item.get("id") != item_id]
        app.save_queue(self.state.paths.queue_file, queue)
        return {
            "removed": before - len(queue["items"]),
            "items": queue["items"],
            "recovery": app.active_recovery(queue),
            **auto_continue_payload(queue),
            "summary": queue_summary(queue),
        }

    def api_reset(self, payload: dict[str, Any]) -> dict[str, Any]:
        item_id = str(payload.get("id") or "")
        queue = app.load_queue(self.state.paths.queue_file)
        changed = 0
        for item in queue.get("items", []):
            if item_id and item.get("id") != item_id:
                continue
            if item.get("status") in {app.STATUS_FAILED, app.STATUS_BLOCKED}:
                item["status"] = app.STATUS_PENDING
                item["last_error"] = None
                item["not_before"] = None
                changed += 1
        recovery = app.active_recovery(queue)
        if recovery and recovery.get("blocked") and item_id == recovery.get("source_item_id"):
            recovery["blocked"] = False
            recovery["last_error"] = None
        app.save_queue(self.state.paths.queue_file, queue)
        return {
            "reset": changed,
            "items": queue.get("items", []),
            "recovery": app.active_recovery(queue),
            **auto_continue_payload(queue),
            "summary": queue_summary(queue),
        }

    def api_check_settings(self, payload: dict[str, Any]) -> dict[str, Any]:
        item_id = str(payload.get("id") or "")
        queue = app.load_queue(self.state.paths.queue_file)
        chats = self.state.chats(max_age_seconds=0)
        results = []
        for item in queue.get("items", []):
            if item_id and item.get("id") != item_id:
                continue
            chat = app.find_chat_for_item(chats, item)
            if chat is None:
                diffs = ["chat non trovata"]
            else:
                diffs = app.compare_fingerprints(item["fingerprint"], app.settings_fingerprint(self.state.paths, chat))
            results.append({"id": item.get("id"), "ok": not diffs, "diffs": diffs})
        return {"results": results}

    def api_auto_continue(self, payload: dict[str, Any]) -> dict[str, Any]:
        enabled = bool(payload.get("enabled"))
        session_id = str(payload.get("session_id") or "")
        queue = app.load_queue(self.state.paths.queue_file)
        if not enabled:
            states = app.auto_continue_states(queue)
            targets = (
                [state for state in states if state.get("session_id") == session_id]
                if session_id
                else app.active_auto_continues(queue)
            )
            idle_monitor = any(
                state.get("status") in {
                    "armed",
                    "monitoring",
                    "waiting_limit",
                    "waiting_retry",
                }
                for state in targets
            )
            for auto_continue in targets:
                app.mark_auto_continue_cancelled(self.state.paths.queue_file, auto_continue)
                app.update_auto_continue_state(
                    auto_continue,
                    "disabled",
                    enabled=False,
                    disabled_at=app.now_utc(),
                    sending_started_at=None,
                    next_check_in_seconds=None,
                )
            app.sync_auto_continue_legacy(queue)
            app.save_queue(self.state.paths.queue_file, queue)
            runner = self.state.runner_status()
            if (
                idle_monitor
                and not app.active_auto_continues(queue)
                and not app.pending_items(queue)
                and not app.active_recovery(queue)
            ):
                runner = self.state.stop_runner()
            selected = targets[0] if len(targets) == 1 else None
            return {
                "items": queue.get("items", []),
                "recovery": app.active_recovery(queue),
                **auto_continue_payload(queue, selected),
                "summary": queue_summary(queue),
                "runner": runner,
            }

        if not session_id:
            raise ValueError("Seleziona una chat.")
        chats = self.state.chats(max_age_seconds=0)
        chat = app.find_chat_by_session(chats, session_id)
        if chat is None:
            raise ValueError("Chat non trovata.")
        account_error = app.account_mismatch_for_chat(self.state.paths, chat)
        if account_error:
            raise ValueError(account_error)
        if not chat.can_queue:
            raise ValueError(
                "Questa chat/task e' solo visibile: il suo contesto non e' disponibile per auto-continua."
            )
        chat = app.remember_chat_account(self.state.paths, chat)
        overrides = app.selected_setting_overrides(payload)
        execution_fields = app.chat_execution_fields(chat)
        reset_at = app.latest_rate_limit_reset_from_chat(chat)
        not_before = None
        status = "armed"
        last_error = None
        if reset_at is not None:
            ready_at = reset_at + app.dt.timedelta(seconds=app.RATE_LIMIT_RESET_DELAY_SECONDS)
            not_before = ready_at.astimezone().replace(microsecond=0).isoformat()
            status = "waiting_limit"
            last_error = "Usage limit attivo: attendo reset + 1 minuto prima di riprovare."

        existing = app.find_auto_continue_state(queue, chat.session_id)
        if existing is not None:
            app.mark_auto_continue_cancelled(self.state.paths.queue_file, existing)
        created_at = app.now_utc()
        auto_continue = {
            "activation_id": str(uuid.uuid4()),
            "enabled": True,
            "status": status,
            "created_at": created_at,
            "updated_at": created_at,
            "session_id": chat.session_id,
            "title": chat.title,
            "cwd": chat.cwd,
            "source": chat.source,
            "provider": chat.provider,
            "jsonl_path": str(chat.jsonl_path),
            "prompt": app.RECOVERY_PROMPT,
            "action": "codex_inspect",
            "recovery_followup_count": 0,
            "monitor_limit": True,
            "attempts": 0,
            "actions_completed": 0,
            "not_before": not_before,
            "last_error": last_error,
            "last_log": None,
            "last_observation": None,
            "fingerprint": app.settings_fingerprint(self.state.paths, chat),
            "allow_cwd_fallback": False,
            "cwd_fallback": None,
            "last_check_at": created_at,
            **overrides,
            **execution_fields,
        }
        app.set_auto_continue_state(queue, auto_continue)
        app.save_queue(self.state.paths.queue_file, queue)
        runner = self.state.start_runner(60, manual=False)
        return {
            "items": queue.get("items", []),
            "recovery": app.active_recovery(queue),
            **auto_continue_payload(queue, auto_continue),
            "summary": queue_summary(queue),
            "runner": runner,
        }

    def api_transfer_chat(self, payload: dict[str, Any]) -> dict[str, Any]:
        session_id = str(payload.get("session_id") or "")
        if not session_id:
            raise ValueError("Seleziona una chat.")
        chats = self.state.chats(max_age_seconds=0)
        chat = app.find_chat_by_session(chats, session_id)
        if chat is None:
            raise ValueError("Chat non trovata.")
        result = app.transfer_codex_chat_to_active_account(self.state.paths, chat)
        self.state.invalidate_chats()
        chats = self.state.chats(max_age_seconds=0)
        return {
            "transfer": result,
            "chats": [chat_to_dict(item) for item in chats],
        }


HTML = r"""<!doctype html>
<html lang="en">
<head>
  <meta charset="utf-8">
  <meta name="viewport" content="width=device-width, initial-scale=1">
  <link rel="icon" href="/favicon.ico?v=4" sizes="any">
  <link rel="shortcut icon" href="/favicon.ico?v=4">
  <link rel="icon" type="image/png" sizes="32x32" href="/favicon-32.png?v=4">
  <title>Codex Queue</title>
  <style>
    :root {
      color-scheme: light;
      --bg: #f1f5f4;
      --panel: #ffffff;
      --ink: #182b26;
      --muted: #50635c;
      --line: #ccd9d4;
      --accent: #00684f;
      --accent-2: #874b13;
      --blue: #344c70;
      --danger: #b42318;
      --ok: #15803d;
      --warn: #b7791f;
      --shadow: 0 1px 2px rgba(16, 24, 40, .08);
    }
    * { box-sizing: border-box; }
    body {
      margin: 0;
      font: 14px/1.45 system-ui, -apple-system, Segoe UI, sans-serif;
      background: var(--bg);
      color: var(--ink);
    }
    header {
      height: 56px;
      display: flex;
      align-items: center;
      justify-content: space-between;
      gap: 16px;
      padding: 0 20px;
      border-bottom: 1px solid var(--line);
      background: #182b26;
      color: #fff;
      position: sticky;
      top: 0;
      z-index: 3;
    }
    h1 { font-size: 18px; margin: 0; font-weight: 680; letter-spacing: 0; }
    .brand { display: flex; align-items: center; gap: 10px; white-space: nowrap; }
    header .status { color: #d3e6dc; }
    header .dot.on { background: #73dfa5; }
    button:focus-visible, input:focus-visible, select:focus-visible, textarea:focus-visible {
      outline: 2px solid #22876f;
      outline-offset: 2px;
    }
    h2 { font-size: 16px; margin: 0 0 10px; font-weight: 680; letter-spacing: 0; }
    main {
      display: grid;
      grid-template-columns: minmax(280px, 360px) minmax(420px, 1fr);
      gap: 20px;
      padding: 20px;
      max-width: 1420px;
      margin: 0 auto;
    }
    section {
      min-width: 0;
      border-top: 1px solid var(--line);
      padding: 14px;
    }
    .stack { display: grid; align-content: start; min-width: 0; gap: 12px; }
    .task-pane { background: var(--panel); border-left: 1px solid var(--line); }
    .row { display: flex; gap: 8px; align-items: center; flex-wrap: wrap; }
    .grow { flex: 1; min-width: 160px; }
    .settings-grid {
      display: grid;
      grid-template-columns: minmax(0, 1fr) minmax(0, .85fr) minmax(0, 1.32fr) minmax(0, 1.14fr) minmax(0, .74fr);
      gap: 8px;
      margin-top: 10px;
    }
    .chat-filters { margin-bottom: 8px; }
    .queue-table { overflow-x: auto; }
    .queue-table table { min-width: 550px; }
    .hidden { display: none !important; }
    .field-label {
      display: grid;
      gap: 4px;
      color: var(--muted);
      font-size: 12px;
      font-weight: 650;
    }
    .status {
      display: inline-flex;
      align-items: center;
      gap: 7px;
      color: var(--muted);
      white-space: nowrap;
      font-size: 13px;
    }
    .dot {
      width: 9px;
      height: 9px;
      border-radius: 50%;
      background: var(--warn);
      display: inline-block;
    }
    .dot.on { background: var(--ok); }
    .dot.off { background: var(--muted); }
    button, select, textarea, input {
      font: inherit;
      border: 1px solid var(--line);
      border-radius: 6px;
      background: #fff;
      color: var(--ink);
    }
    button {
      min-height: 34px;
      padding: 0 11px;
      cursor: pointer;
      font-weight: 560;
    }
    button.primary { background: var(--accent); color: #fff; border-color: var(--accent); }
    button.blue { background: var(--blue); color: #fff; border-color: var(--blue); }
    button.danger { background: #fff5f3; color: var(--danger); border-color: #f1bbb5; }
    button:disabled { opacity: .55; cursor: not-allowed; }
    select, input { min-height: 36px; padding: 0 10px; width: 100%; }
    input[type="checkbox"] { width: auto; min-height: 0; padding: 0; }
    .inline-check {
      display: inline-flex;
      align-items: center;
      gap: 6px;
      color: var(--muted);
      font-size: 12px;
      white-space: nowrap;
    }
    textarea {
      width: 100%;
      min-height: 132px;
      resize: vertical;
      padding: 10px;
      font-family: ui-monospace, SFMono-Regular, Consolas, monospace;
      font-size: 13px;
      line-height: 1.5;
    }
    .meta {
      color: var(--muted);
      font-size: 12px;
      word-break: break-word;
    }
    .limit-summary {
      display: grid;
      gap: 7px;
      margin-bottom: 12px;
    }
    .limit-fact { display: grid; gap: 2px; padding: 9px 10px; background: #eaf3ef; border-radius: 6px; }
    .limit-fact.wait { background: #fff3df; color: #79470e; }
    .limit-fact b { font-size: 14px; color: var(--ink); }
    .limit-fact small { font-size: 11px; }
    .prompt-target { display: block; min-height: 21px; margin: -4px 0 8px; }
    .limit-list { display: grid; }
    .limit-account {
      border-top: 1px solid var(--line);
      padding: 10px 0;
      min-width: 0;
    }
    .limit-account:first-child { border-top: 0; padding-top: 2px; }
    .limit-account-head {
      display: flex;
      align-items: center;
      justify-content: space-between;
      gap: 8px;
      margin-bottom: 6px;
    }
    .limit-account-name { min-width: 0; overflow-wrap: anywhere; }
    .limit-state {
      border: 1px solid var(--line);
      border-radius: 999px;
      flex: 0 0 auto;
      font-size: 11px;
      padding: 1px 6px;
    }
    .limit-state.available { color: var(--ok); border-color: #bbf7d0; background: #f0fdf4; }
    .limit-state.limited { color: var(--danger); border-color: #fecaca; background: #fff1f2; }
    .limit-state.known { color: var(--blue); border-color: #bfdbfe; background: #eff6ff; }
    .limit-state.stale, .limit-state.unknown { color: var(--muted); background: #f8fafc; }
    .limit-window {
      display: grid;
      grid-template-columns: minmax(90px, 1fr) 96px minmax(120px, 1.35fr);
      gap: 7px;
      align-items: center;
      color: var(--muted);
      font-size: 11px;
      margin-top: 4px;
    }
    .limit-window-label { color: var(--ink); overflow-wrap: anywhere; }
    progress {
      appearance: none;
      width: 58px;
      height: 7px;
      border: 0;
      border-radius: 4px;
      overflow: hidden;
      background: #e5e7eb;
    }
    progress::-webkit-progress-bar { background: #e5e7eb; }
    progress::-webkit-progress-value { background: var(--accent); }
    progress::-moz-progress-bar { background: var(--accent); }
    .chat-list {
      display: grid;
      gap: 7px;
      max-height: 275px;
      overflow: auto;
      padding-right: 3px;
    }
    .chat {
      width: 100%;
      text-align: left;
      padding: 9px 10px;
      height: auto;
      background: #fff;
    }
    .chat.active { border-color: var(--accent); outline: 2px solid rgba(15, 118, 110, .15); }
    .chat.view-only { opacity: .84; }
    .chat-title { font-weight: 650; display: block; overflow-wrap: anywhere; }
    .chat-last-message {
      color: var(--ink);
      display: -webkit-box;
      font-size: 12px;
      line-height: 1.4;
      margin-top: 5px;
      overflow: hidden;
      overflow-wrap: anywhere;
      -webkit-box-orient: vertical;
      -webkit-line-clamp: 2;
    }
    .chat-last-message b { color: var(--muted); font-weight: 650; }
    .chat-last-message.unavailable { color: var(--muted); }
    .chat-sub { color: var(--muted); display: block; font-size: 12px; overflow-wrap: anywhere; margin-top: 3px; }
    .badge {
      display: inline-flex;
      border: 1px solid var(--line);
      border-radius: 999px;
      padding: 1px 6px;
      margin-right: 5px;
      color: var(--muted);
      font-size: 11px;
      background: #f8fafc;
    }
    table { width: 100%; border-collapse: collapse; table-layout: fixed; }
    th, td { border-bottom: 1px solid var(--line); padding: 9px 7px; text-align: left; vertical-align: top; }
    th { color: var(--muted); font-size: 12px; font-weight: 650; }
    td { overflow-wrap: anywhere; }
    .status-pill {
      display: inline-flex;
      min-width: 66px;
      justify-content: center;
      border-radius: 999px;
      padding: 2px 7px;
      font-size: 12px;
      border: 1px solid var(--line);
      background: #f8fafc;
    }
    .pending { color: var(--blue); border-color: #bfdbfe; background: #eff6ff; }
    .waiting-reset { color: #79470e; border-color: #ebcb93; background: #fff3df; }
    .queue-deadline { display: block; margin-top: 3px; font-size: 11px; color: var(--muted); }
    .done { color: var(--ok); border-color: #bbf7d0; background: #f0fdf4; }
    .failed, .blocked { color: var(--danger); border-color: #fecaca; background: #fff1f2; }
    .recovery { color: var(--accent-2); border-color: #fed7aa; background: #fff7ed; }
    .recovery-box {
      border: 1px solid #fed7aa;
      background: #fff7ed;
      color: var(--accent-2);
      border-radius: 8px;
      padding: 10px;
      margin-bottom: 10px;
      font-size: 13px;
    }
    .auto-box {
      border: 1px solid #bfdbfe;
      background: #eff6ff;
      color: var(--blue);
      border-radius: 8px;
      padding: 10px;
      margin-bottom: 10px;
      font-size: 13px;
    }
    .auto-feedback {
      flex-basis: 100%;
      min-height: 18px;
      color: var(--blue);
    }
    .auto-feedback.ok { color: var(--ok); }
    .auto-feedback.error { color: var(--danger); }
    .auto-feedback.warn { color: var(--warn); }
    pre {
      margin: 0;
      white-space: pre-wrap;
      background: #191b1f;
      color: #f4f4f5;
      border-radius: 8px;
      padding: 10px;
      min-height: 140px;
      max-height: 300px;
      overflow: auto;
      font-size: 12px;
    }
    .empty { color: var(--muted); padding: 18px 0; text-align: center; }
    @media (max-width: 1100px) {
      .settings-grid { grid-template-columns: repeat(2, minmax(0, 1fr)); }
    }
    @media (max-width: 900px) {
      main { grid-template-columns: minmax(0, 1fr); padding: 12px; }
      header { height: auto; padding: 12px 14px; flex-wrap: wrap; }
      .task-pane { border-left: 0; }
    }
    @media (max-width: 480px) {
      .limit-window { grid-template-columns: minmax(0, 1fr) 96px; }
      .limit-window-reset { grid-column: 1 / -1; }
    }
  </style>
</head>
<body>
  <header>
    <div class="brand"><img src="/favicon-32.png" alt="" width="32" height="32"><h1>Codex Queue</h1></div>
    <div class="row">
      <span class="status"><span id="runner-dot" class="dot off"></span><span id="runner-text" data-i18n="runnerStopped">Runner stopped</span></span>
      <button id="refresh-btn" data-i18n="refresh">Refresh</button>
      <button id="start-btn" class="primary" data-i18n="startRunner">Start runner</button>
      <button id="stop-btn" class="danger" data-i18n="stopRunner">Stop</button>
    </div>
  </header>
  <main>
    <div class="stack task-pane">
      <section>
        <h2 data-i18n="chats">Tasks</h2>
        <div class="chat-filters">
          <input id="chat-filter" data-i18n-placeholder="filterPlaceholder" placeholder="Filter tasks" type="search">
        </div>
        <div id="chat-list" class="chat-list"></div>
      </section>
      <section>
        <h2 data-i18n="accountLimits">Account limits</h2>
        <div id="limit-summary" class="limit-summary meta" data-i18n="detecting">Detecting...</div>
        <div id="limit-list" class="limit-list"></div>
      </section>
      <section>
        <h2 data-i18n="environment">Environment</h2>
        <div id="doctor" class="meta" data-i18n="loading">Loading...</div>
      </section>
    </div>
    <div class="stack">
      <section>
        <h2 data-i18n="messages">Messages</h2>
        <span id="selected-chat" class="meta prompt-target" data-i18n="noChatSelected">No task selected</span>
        <textarea id="messages" spellcheck="false" data-i18n-placeholder="messagesPlaceholder" placeholder="One message or multiple messages separated by a line with only ---"></textarea>
        <div class="settings-grid">
          <label class="field-label"><span data-i18n="model">Model</span><input id="model-select" autocomplete="off" spellcheck="false"></label>
          <label class="field-label"><span data-i18n="effort">Effort</span><select id="effort-select"></select></label>
          <label id="permission-field" class="field-label"><span data-i18n="sandbox">Sandbox</span><select id="permission-select"></select></label>
          <label id="approval-field" class="field-label"><span data-i18n="approvals">Approvals</span><select id="approval-select"></select></label>
          <label class="field-label"><span data-i18n="priority">Priority</span>
            <select id="priority-select">
              <option value="100" data-i18n="priorityNormal">Normal</option>
              <option value="0" data-i18n="priorityUrgent">Urgent</option>
              <option value="50" data-i18n="priorityHigh">High</option>
              <option value="200" data-i18n="priorityLow">Low</option>
            </select>
          </label>
        </div>
        <div class="row" style="margin-top:10px">
          <button id="add-btn" class="primary" data-i18n="addToQueue">Add to queue</button>
          <button id="check-btn" data-i18n="checkSettings">Check settings</button>
          <button id="auto-btn" class="blue" data-i18n="enableAutoContinue">Auto-continue</button>
          <button id="transfer-btn" data-i18n="copyToActiveChatGpt">Copy to active account</button>
          <span id="auto-feedback" class="meta auto-feedback" aria-live="polite"></span>
        </div>
      </section>
      <section>
        <h2 data-i18n="queue">Queue</h2>
        <div id="queue"></div>
      </section>
      <section>
        <h2 data-i18n="logs">Logs</h2>
        <pre id="log"></pre>
      </section>
    </div>
  </main>
  <script>
    // I18N_CORE_START
    const I18N = {
      en: {
        runnerStopped: "Runner stopped",
        runnerActive: "Runner active",
        runnerWaiting: "Automatic waiting",
        runnerAutomaticPrefix: "Automatic · ",
        refresh: "Refresh",
        startRunner: "Start runner",
        stopRunner: "Stop",
        environment: "Environment",
        accountLimits: "Account limits",
        chats: "Tasks",
        messages: "Messages",
        queue: "Queue",
        logs: "Logs",
        filterPlaceholder: "Filter tasks",
        all: "All",
        messagesPlaceholder: "One message or multiple messages separated by a line with only ---",
        model: "Model",
        effort: "Effort",
        sandbox: "Sandbox",
        approvals: "Approvals",
        priority: "Priority",
        priorityNormal: "Normal",
        priorityUrgent: "Urgent",
        priorityHigh: "High",
        priorityLow: "Low",
        addToQueue: "Add to queue",
        checkSettings: "Check settings",
        enableAutoContinue: "Enable auto-continue",
        disableAutoContinue: "Disable auto-continue",
        enablingAutoContinue: "Enabling...",
        disablingAutoContinue: "Disabling...",
        importToActiveAccount: "Import into active account",
        importInProgress: "Importing...",
        copyToActiveChatGpt: "Copy to active ChatGPT account",
        noChatSelected: "No task selected",
        status: "Status",
        id: "ID",
        item: "Item",
        actions: "Actions",
        remove: "Remove",
        reset: "Reset",
        queueEmpty: "Queue empty",
        noChats: "No chats found",
        loading: "Loading...",
        detecting: "Detecting...",
        pcTime: "PC time",
        appVersion: "App version",
        connectedProfiles: "{count} connected",
        distinctAccounts: "{count} distinct accounts",
        ready: "ready",
        incomplete: "incomplete",
        autoLaunchActive: "auto-launch active",
        codexAccount: "Codex account",
        codexBackgroundAccess: "Codex background access",
        readOnly: "read-only",
        active: "active",
        stopped: "stopped",
        registeredAccounts: "Registered accounts",
        accountSync: "Account sync",
        fullScan: "Full scan",
        codexTasks: "Codex tasks",
        queueable: "Queueable",
        codexCli: "Codex CLI",
        notFound: "not found",
        notDetected: "not detected",
        replicaWaiting: "waiting for first check",
        replicaConsistent: "{accounts} accounts · {chats} chats per account · identical count and content",
        replicaFailed: "verification failed · counts: {counts}",
        countsUnavailable: "unavailable",
        waitingAuthentication: "waiting for authentication: {count}",
        synchronized: "synchronized",
        noneDetected: "none detected",
        syncError: "active, error: {error}",
        syncChecking: "active · check in progress",
        firstAccountUnlock: "First account to unlock",
        currentlyLimitedAccounts: "Currently limited accounts",
        firstQuotaReset: "First quota reset",
        limit: "Limit",
        noFutureReset: "No future resets detected in available data.",
        nextWindow: "next window: {time}",
        detectedOffset: "detected offset: {minutes} min",
        dataUpdated: "Data updated: {time}",
        readingAccounts: "Reading accounts...",
        waitingUsage: "Waiting for initial usage data.",
        checkInProgress: "check in progress",
        noRegisteredAccounts: "No registered accounts",
        available: "Available",
        limited: "Limited",
        lastKnownData: "Last known data",
        needsUpdate: "Needs update",
        unknown: "Not detected",
        notAvailable: "n/a",
        resetPassed: "Reset passed",
        resetNotSpecified: "Reset not specified",
        quotaUnreadable: "Quota is currently unreadable. It will be acquired automatically on the next account access.",
        activeNow: "active now",
        configuredNow: "configured now",
        storedAccount: "stored account",
        plan: "plan",
        readAt: "read {time}",
        neverRead: "never read",
        usable: "Usable",
        marginIncluded: "margin included",
        sessionWindow: "Session",
        weeklyWindow: "Weekly",
        syncedAccounts: "synced across {count} accounts: {accounts}",
        providerActive: "{provider} active: {account}",
        otherAccount: "other account: {account}",
        accountLabel: "account: {account}",
        unlinkedAccount: "unlinked account",
        chatSetting: "Task",
        lastMessage: "Last message:",
        unavailable: "unavailable",
        loadingLower: "loading...",
        usableLower: "usable",
        viewOnly: "view-only",
        autoContinueActive: "auto-continue active",
        untitled: "Untitled",
        retryWithoutDuplicate: "retry without duplicate: {prompt}",
        lastMessageLower: "last message",
        inspectCodexTurn: "automatic Codex turn analysis",
        continueAction: "continue",
        continueInterrupted: "continue to finish the interrupted turn",
        runnerActiveLower: "runner active",
        runnerStoppedLower: "runner stopped",
        nextCheckSuffix: ", new check in {duration}",
        checkSuffix: ", check in {duration}",
        untilSuffix: " until {time}",
        autoMonitoring: "Auto-continue active on {id}{title}: native monitoring{action}{wait}, {runner}.",
        autoWaitingLimit: "Auto-continue active on {id}{title}: waiting for reset plus safety margin{until}; then {action}{wait}, {runner}.",
        autoWaitingRetry: "Auto-continue active on {id}{title}: no message was sent; waiting to retry, {runner}.",
        autoSending: "Auto-continue active on {id}{title}: {action} in progress, {runner}.",
        autoEnabled: "Auto-continue active on {id}{title}, {runner}.",
        autoFailed: "Auto-continue {status} on {id}{title}: {error}.",
        autoDone: "Auto-continue completed on {id}{title}.",
        autoDisabled: "Auto-continue disabled on {id}{title}.",
        autoOff: "Auto-continue {status} on {id}{title}.",
        autoActiveCount: "Auto-continue active on {count} chats.",
        errorLower: "error",
        off: "off",
        stateArmed: "armed",
        stateMonitoring: "monitoring",
        stateWaitingLimit: "waiting for limit reset",
        stateWaitingRetry: "waiting to retry",
        stateSending: "sending",
        stateFailed: "failed",
        stateBlocked: "blocked",
        stateBlockedPermission: "permission blocked",
        stateDone: "done",
        stateDisabled: "disabled",
        automaticAnalysis: "automatic analysis",
        recoveryTitle: "Recovery",
        onChat: "on chat",
        recoveredFollowups: "{count} more failed messages are queued in the same order.",
        notBefore: "Not before {time}",
        action: "Action",
        recoveredMessages: "Recovered messages queued",
        runner: "Runner",
        source: "Source",
        checks: "Checks",
        lastAction: "Last action",
        sendingStarted: "Sending started",
        nextAttempt: "Next attempt",
        nextCheck: "Next check",
        inDuration: "in {duration}",
        lastCheck: "Last check",
        updated: "Updated",
        autoContinue: "Auto-continue",
        attemptsAbbrev: "att.",
        queueStatePending: "pending",
        queueWaitingReset: "Waiting for reset",
        queueWaitingUntil: "Ready after {time}",
        resumesAt: "Queue resumes",
        targetTask: "To: {title}",
        queueStateRunning: "running",
        queueStateDone: "done",
        queueStateFailed: "failed",
        queueStateRateLimited: "rate limited",
        queueStateBlocked: "blocked",
        environmentError: "Environment error: {error}",
        queueError: "Queue error: {error}",
        chatError: "Chat error: {error}",
        refreshError: "Refresh error: {error}",
        otherAccountCannotSend: "This chat/task belongs to another account: switch or link the account before sending.",
        viewOnlyCannotQueue: "This chat/task is view-only and cannot be queued.",
        queuedMessages: "Queued {count} messages.",
        addError: "Queue error: {error}",
        noQueueItems: "No items in the queue.",
        settingsError: "Settings error: {error}",
        autoDisableProgress: "Disabling auto-continue...",
        autoEnablePrepareProgress: "Enabling auto-continue: preparing context and checking remote settings...",
        autoEnableProgress: "Enabling auto-continue...",
        autoDisabledSuccess: "Auto-continue disabled.",
        autoEnabledSuccess: "Auto-continue enabled.",
        autoContinueError: "Auto-continue error: {error}",
        confirmCopyCodex: "Create a new task in the active ChatGPT/Codex account? The full context will be copied to a new ID; archive, restore and deletion will remain synchronized between the two local copies.",
        importCompleted: "Copy completed: {status} · {title}",
        importError: "Account import error: {error}",
        runtimeChatNotFound: "Chat not found",
        runtimeChatNotFoundAuto: "Chat not found for auto-continue",
        runtimeChatNotFoundRecovery: "Chat not found during recovery",
        runtimeSettingsChanged: "Settings changed: {details}",
        runtimeDifferentAccount: "different account",
        runtimeUsageLimitWait: "Usage limit active: waiting for reset plus one minute before retrying."
      },
      it: {
        runnerStopped: "Runner fermo",
        runnerActive: "Runner attivo",
        runnerWaiting: "Automatico in attesa",
        runnerAutomaticPrefix: "Automatico · ",
        refresh: "Aggiorna",
        startRunner: "Avvia runner",
        stopRunner: "Ferma",
        environment: "Ambiente",
        accountLimits: "Limiti account",
        chats: "Task",
        messages: "Messaggi",
        queue: "Coda",
        logs: "Log",
        filterPlaceholder: "Filtra task",
        all: "Tutte",
        messagesPlaceholder: "Un messaggio oppure piu' messaggi separati da una riga con solo ---",
        model: "Modello",
        effort: "Effort",
        sandbox: "Sandbox",
        approvals: "Approvazioni",
        priority: "Priorita'",
        priorityNormal: "Normale",
        priorityUrgent: "Urgente",
        priorityHigh: "Alta",
        priorityLow: "Bassa",
        addToQueue: "Aggiungi alla coda",
        checkSettings: "Controlla impostazioni",
        enableAutoContinue: "Attiva auto-continua",
        disableAutoContinue: "Disattiva auto-continua",
        enablingAutoContinue: "Attivo...",
        disablingAutoContinue: "Disattivo...",
        importToActiveAccount: "Importa nell'account attivo",
        importInProgress: "Importo...",
        copyToActiveChatGpt: "Copia nell'account ChatGPT attivo",
        noChatSelected: "Nessuna task selezionata",
        status: "Stato",
        id: "ID",
        item: "Elemento",
        actions: "Azioni",
        remove: "Rimuovi",
        reset: "Reset",
        queueEmpty: "Coda vuota",
        noChats: "Nessuna chat",
        loading: "Caricamento...",
        detecting: "Rilevamento in corso...",
        pcTime: "Ora PC",
        appVersion: "Versione app",
        connectedProfiles: "{count} collegati",
        distinctAccounts: "{count} account distinti",
        ready: "pronti",
        incomplete: "da completare",
        autoLaunchActive: "avvio automatico attivo",
        codexAccount: "Account Codex",
        codexBackgroundAccess: "Accesso Codex in background",
        readOnly: "sola lettura",
        active: "attivo",
        stopped: "fermo",
        registeredAccounts: "Account registrati",
        accountSync: "Sync account",
        fullScan: "Scansione completa",
        codexTasks: "Task Codex",
        queueable: "Accodabili",
        codexCli: "CLI Codex",
        notFound: "non trovato",
        notDetected: "non rilevato",
        replicaWaiting: "in attesa del primo controllo",
        replicaConsistent: "{accounts} account · {chats} chat per account · numero e contenuto identici",
        replicaFailed: "verifica non superata · conteggi: {counts}",
        countsUnavailable: "non disponibili",
        waitingAuthentication: "in attesa di autenticazione: {count}",
        synchronized: "sincronizzati",
        noneDetected: "nessuno rilevato",
        syncError: "attiva, errore: {error}",
        syncChecking: "attiva · controllo in corso",
        firstAccountUnlock: "Primo account che si sblocca",
        currentlyLimitedAccounts: "Account attualmente limitati",
        firstQuotaReset: "Primo reset di quota",
        limit: "Limite",
        noFutureReset: "Nessun reset futuro rilevato nei dati disponibili.",
        nextWindow: "prossima finestra: {time}",
        detectedOffset: "sfasamento rilevato: {minutes} min",
        dataUpdated: "Dati aggiornati: {time}",
        readingAccounts: "Lettura account in corso...",
        waitingUsage: "In attesa del primo dato di utilizzo.",
        checkInProgress: "controllo in corso",
        noRegisteredAccounts: "Nessun account registrato",
        available: "Disponibile",
        limited: "Limitato",
        lastKnownData: "Ultimo dato noto",
        needsUpdate: "Da aggiornare",
        unknown: "Non rilevato",
        notAvailable: "n/d",
        resetPassed: "Reset trascorso",
        resetNotSpecified: "Reset non comunicato",
        quotaUnreadable: "Quota non leggibile ora. Verra acquisita automaticamente al prossimo accesso dell'account.",
        activeNow: "attivo ora",
        configuredNow: "configurato ora",
        storedAccount: "account memorizzato",
        plan: "piano",
        readAt: "letto {time}",
        neverRead: "mai letto",
        usable: "Utilizzabile",
        marginIncluded: "margine incluso",
        sessionWindow: "Sessione",
        weeklyWindow: "Settimanale",
        syncedAccounts: "sincronizzata su {count} account: {accounts}",
        providerActive: "{provider} attivo: {account}",
        otherAccount: "altro account: {account}",
        accountLabel: "account: {account}",
        unlinkedAccount: "account non associato",
        chatSetting: "Task",
        lastMessage: "Ultimo messaggio:",
        unavailable: "non disponibile",
        loadingLower: "caricamento...",
        usableLower: "utilizzabile",
        viewOnly: "solo visibile",
        autoContinueActive: "auto-continua attivo",
        untitled: "Senza titolo",
        retryWithoutDuplicate: "reinvio senza duplicato: {prompt}",
        lastMessageLower: "ultimo messaggio",
        inspectCodexTurn: "analisi automatica del turno Codex",
        continueAction: "continua",
        continueInterrupted: "continua per completare il turno interrotto",
        runnerActiveLower: "runner attivo",
        runnerStoppedLower: "runner fermo",
        nextCheckSuffix: ", nuovo controllo tra {duration}",
        checkSuffix: ", controllo tra {duration}",
        untilSuffix: " fino a {time}",
        autoMonitoring: "Auto-continua attivo su {id}{title}: monitoraggio nativo{action}{wait}, {runner}.",
        autoWaitingLimit: "Auto-continua attivo su {id}{title}: attendo reset + margine{until}; poi {action}{wait}, {runner}.",
        autoWaitingRetry: "Auto-continua attivo su {id}{title}: nessun messaggio inviato; in attesa di riprovare, {runner}.",
        autoSending: "Auto-continua attivo su {id}{title}: {action} in corso, {runner}.",
        autoEnabled: "Auto-continua attivo su {id}{title}, {runner}.",
        autoFailed: "Auto-continua {status} su {id}{title}: {error}.",
        autoDone: "Auto-continua completato su {id}{title}.",
        autoDisabled: "Auto-continua disattivato su {id}{title}.",
        autoOff: "Auto-continua {status} su {id}{title}.",
        autoActiveCount: "{count} chat con auto-continua attivo.",
        errorLower: "errore",
        off: "spento",
        stateArmed: "armato",
        stateMonitoring: "monitoraggio",
        stateWaitingLimit: "in attesa del reset",
        stateWaitingRetry: "in attesa di riprovare",
        stateSending: "invio in corso",
        stateFailed: "fallito",
        stateBlocked: "bloccato",
        stateBlockedPermission: "permesso bloccato",
        stateDone: "completato",
        stateDisabled: "disattivato",
        automaticAnalysis: "analisi automatica",
        recoveryTitle: "Recovery attiva: la prossima azione sara'",
        onChat: "sulla chat",
        recoveredFollowups: "Altri {count} messaggi falliti sono in coda nello stesso ordine.",
        notBefore: "Non prima di {time}",
        action: "Azione",
        recoveredMessages: "Messaggi recuperati in coda",
        runner: "Runner",
        source: "Origine",
        checks: "Controlli",
        lastAction: "Ultima azione",
        sendingStarted: "Invio iniziato",
        nextAttempt: "Prossimo tentativo",
        nextCheck: "Prossimo controllo",
        inDuration: "tra {duration}",
        lastCheck: "Ultimo check",
        updated: "Aggiornato",
        autoContinue: "Auto-continua",
        attemptsAbbrev: "tent.",
        queueStatePending: "in attesa",
        queueWaitingReset: "Attesa reset",
        queueWaitingUntil: "Invio dopo {time}",
        resumesAt: "Ripresa della coda",
        targetTask: "A: {title}",
        queueStateRunning: "in esecuzione",
        queueStateDone: "completato",
        queueStateFailed: "fallito",
        queueStateRateLimited: "limite raggiunto",
        queueStateBlocked: "bloccato",
        environmentError: "Errore ambiente: {error}",
        queueError: "Errore coda: {error}",
        chatError: "Errore chat: {error}",
        refreshError: "Errore refresh: {error}",
        otherAccountCannotSend: "Questa chat/task appartiene a un altro account: cambia account o associala prima di inviare.",
        viewOnlyCannotQueue: "Questa chat/task e' solo visibile e non e' accodabile.",
        queuedMessages: "Accodati {count} messaggi.",
        addError: "Errore add: {error}",
        noQueueItems: "Nessun elemento in coda.",
        settingsError: "Errore impostazioni: {error}",
        autoDisableProgress: "Disattivazione auto-continua...",
        autoEnablePrepareProgress: "Attivazione auto-continua: preparo il contesto e controllo le impostazioni remote...",
        autoEnableProgress: "Attivazione auto-continua in corso...",
        autoDisabledSuccess: "Auto-continua disattivato.",
        autoEnabledSuccess: "Auto-continua attivato.",
        autoContinueError: "Errore auto-continua: {error}",
        confirmCopyCodex: "Creare una nuova task nell'account ChatGPT/Codex attivo? Verra copiato l'intero contesto in un nuovo ID; archiviazione, ripristino ed eliminazione resteranno sincronizzati tra le due copie locali.",
        importCompleted: "Copia completata: {status} · {title}",
        importError: "Errore import account: {error}",
        runtimeChatNotFound: "Chat non trovata",
        runtimeChatNotFoundAuto: "Chat non trovata per auto-continua",
        runtimeChatNotFoundRecovery: "Chat non trovata durante recovery",
        runtimeSettingsChanged: "Impostazioni cambiate: {details}",
        runtimeDifferentAccount: "account diverso",
        runtimeUsageLimitWait: "Usage limit attivo: attendo reset + 1 minuto prima di riprovare."
      }
    };

    function languageForLocale(locale) {
      return String(locale || "").toLowerCase().startsWith("it") ? "it" : "en";
    }

    function languageForPage(locale, search) {
      const requested = new URLSearchParams(String(search || "")).get("lang");
      return requested === "it" || requested === "en" ? requested : languageForLocale(locale);
    }

    function translate(language, key, values = {}) {
      const template = I18N[language]?.[key] ?? I18N.en?.[key] ?? key;
      return Object.entries(values).reduce(
        (text, [name, value]) => text.split(`{${name}}`).join(String(value ?? "")),
        template,
      );
    }

    function translateRuntimeMessage(language, message) {
      const text = String(message || "");
      const exact = {
        "Chat non trovata": "runtimeChatNotFound",
        "Chat non trovata.": "runtimeChatNotFound",
        "Chat non trovata per auto-continua": "runtimeChatNotFoundAuto",
        "Chat non trovata durante recovery": "runtimeChatNotFoundRecovery",
        "Usage limit attivo: attendo reset + 1 minuto prima di riprovare.": "runtimeUsageLimitWait",
      };
      if (exact[text]) return translate(language, exact[text]);
      const settingsPrefix = "Impostazioni cambiate: ";
      if (text.startsWith(settingsPrefix)) {
        const details = text.slice(settingsPrefix.length).split("; ").map((detail) => (
          detail === "account diverso" ? translate(language, "runtimeDifferentAccount") : detail
        )).join("; ");
        return translate(language, "runtimeSettingsChanged", { details });
      }
      return text;
    }
    // I18N_CORE_END

    const USER_LOCALE = navigator.language || "en-US";
    const CURRENT_LANG = languageForPage(USER_LOCALE, window.location.search);
    const t = (key, values = {}) => translate(CURRENT_LANG, key, values);
    const localizeRuntimeMessage = (message) => translateRuntimeMessage(CURRENT_LANG, message);
    document.documentElement.lang = CURRENT_LANG;

    function applyStaticI18n() {
      document.querySelectorAll("[data-i18n]").forEach((el) => {
        const key = el.getAttribute("data-i18n");
        if (key && I18N[CURRENT_LANG]?.[key]) {
          el.textContent = t(key);
        }
      });
      document.querySelectorAll("[data-i18n-placeholder]").forEach((el) => {
        const key = el.getAttribute("data-i18n-placeholder");
        if (key && I18N[CURRENT_LANG]?.[key]) {
          el.placeholder = t(key);
        }
      });
    }

    applyStaticI18n();

    const state = { chats: [], selected: null, queue: [], autoContinues: [], runner: {}, autoBusy: false, autoBusyAction: null, settingsSession: null, transferBusy: false, refreshBusy: false, doctorBusy: false, messagePreviews: {}, previewRequests: {} };
    let chatPreviewObserver = null;
    const $ = (id) => document.getElementById(id);
    const EFFORT_OPTIONS = ["low", "medium", "high", "xhigh", "ultra", "max"];
    const SANDBOX_OPTIONS = ["read-only", "workspace-write", "danger-full-access"];
    const APPROVAL_OPTIONS = ["untrusted", "on-request", "on-failure", "never"];
    const USER_TIME_ZONE = Intl.DateTimeFormat().resolvedOptions().timeZone;
    const DATE_TIME_OPTIONS = {
      year: "numeric",
      month: "2-digit",
      day: "2-digit",
      hour: "2-digit",
      minute: "2-digit",
      second: "2-digit",
    };
    if (USER_TIME_ZONE) DATE_TIME_OPTIONS.timeZone = USER_TIME_ZONE;
    const DATE_TIME_FORMAT = new Intl.DateTimeFormat(USER_LOCALE, DATE_TIME_OPTIONS);

    async function api(path, options = {}) {
      const res = await fetch(path, {
        ...options,
        headers: { "content-type": "application/json", ...(options.headers || {}) },
      });
      const data = await res.json();
      if (!res.ok || data.error) throw new Error(data.error || res.statusText);
      return data;
    }

    function log(text) {
      $("log").textContent = text || "";
    }

    function appendLog(text) {
      $("log").textContent = [text, $("log").textContent].filter(Boolean).join("\n\n");
    }

    function renderDoctor(data) {
      const account = data.active_codex_account;
      const sync = data.account_sync || {};
      $("doctor").innerHTML = [
        [t("codexAccount"), account?.label || t("notDetected")],
        ["Codex CLI", data.codex_version || t("notFound")],
        [t("codexTasks"), data.codex_chat_count ?? 0],
        [t("queueable"), data.queueable_chat_count ?? 0],
        [t("pcTime"), formatDateTime(data.local_time)],
        [t("appVersion"), data.app_version],
        [t("accountSync"), sync.last_error ? t("syncError", { error: sync.last_error }) : (sync.running ? t("active") : t("stopped"))],
      ].map(([label, value]) => `<div><b>${label}:</b> ${escapeHtml(value)}</div>`).join("");
      renderAccountLimits(data.account_limits || {}, sync);
    }

    function localizeLimitWindowLabel(value) {
      const label = String(value || "");
      if (!label) return t("limit");
      if (label === "Sessione") return t("sessionWindow");
      if (label === "Settimanale") return t("weeklyWindow");
      if (label.endsWith(": Settimanale")) {
        return `${label.slice(0, -"Settimanale".length)}${t("weeklyWindow")}`;
      }
      return label;
    }

    function renderAccountLimits(overview, accountSync) {
      const accounts = Array.isArray(overview.accounts) ? overview.accounts : [];
      const firstReset = overview.first_reset || null;
      const firstAvailable = overview.first_available || null;
      const summary = [];

      if (firstAvailable) {
        summary.push(
          `<div class="limit-fact wait"><span>${t("resumesAt")}</span>`
          + `<b>${escapeHtml(formatDateTime(firstAvailable.available_at))}</b>`
          + `<small>${escapeHtml(firstAvailable.account_label)} · ${t("marginIncluded")}</small></div>`
        );
      }
      if (firstReset) {
        summary.push(
          `<div class="limit-fact"><span>${t("firstQuotaReset")} · ${escapeHtml(localizeLimitWindowLabel(firstReset.window_label))}</span>`
          + `<b>${escapeHtml(formatDateTime(firstReset.reset_at))}</b><small>${escapeHtml(firstReset.account_label)}</small></div>`
        );
      } else {
        summary.push(t("noFutureReset"));
      }
      const checking = !!(accountSync && accountSync.in_progress);
      const refreshed = overview.refreshed_at
        ? t("dataUpdated", { time: formatDateTime(overview.refreshed_at) })
        : (checking ? t("readingAccounts") : t("waitingUsage"));
      summary.push(`<span class="meta">${escapeHtml(refreshed)}${checking ? ` · ${t("checkInProgress")}` : ""}</span>`);
      $("limit-summary").innerHTML = summary.join("");

      if (!accounts.length) {
        $("limit-list").innerHTML = `<div class="empty">${t("noRegisteredAccounts")}</div>`;
        return;
      }
      const stateKeys = {
        available: "available",
        limited: "limited",
        known: "lastKnownData",
        stale: "needsUpdate",
        unknown: "unknown",
      };
      const sourceLabels = {
        codex_app_server_live: "ChatGPT live",
        codex_transcript: "transcript ChatGPT",
      };
      $("limit-list").innerHTML = accounts.map((account) => {
        const windows = Array.isArray(account.windows) ? account.windows : [];
        const windowRows = windows.length
          ? windows.map((window) => {
              const numeric = Number(window.used_percent);
              const hasPercent = window.used_percent != null && Number.isFinite(numeric);
              const percent = hasPercent ? Math.max(0, Math.min(100, numeric)) : 0;
              const percentLabel = hasPercent ? `${Math.round(numeric)}%` : t("notAvailable");
              const resetLabel = window.reset_at
                ? `${window.future ? t("reset") : t("resetPassed")}: ${formatDateTime(window.reset_at)}`
                : t("resetNotSpecified");
              return `
                <div class="limit-window">
                  <span class="limit-window-label">${escapeHtml(localizeLimitWindowLabel(window.label))}</span>
                  <span title="${escapeAttr(percentLabel)}"><progress max="100" value="${escapeAttr(percent)}"></progress> ${escapeHtml(percentLabel)}</span>
                  <span class="limit-window-reset">${escapeHtml(resetLabel)}</span>
                </div>
              `;
            }).join("")
          : `<div class="meta">${t("quotaUnreadable")}</div>`;
        const activityLabel = account.active
          ? (account.state === "available" || account.state === "limited" ? t("activeNow") : t("configuredNow"))
          : t("storedAccount");
        const details = [
          activityLabel,
          account.plan ? `${t("plan")} ${account.plan}` : "",
          account.observed_at ? t("readAt", { time: formatDateTime(account.observed_at) }) : t("neverRead"),
          sourceLabels[account.source] || "",
        ].filter(Boolean).join(" · ");
        const availability = account.available_at
          ? `<div class="meta"><b>${t("usable")}</b>: ${escapeHtml(formatDateTime(account.available_at))} (${t("marginIncluded")})</div>`
          : "";
        return `
          <div class="limit-account">
            <div class="limit-account-head">
              <div class="limit-account-name"><b>${escapeHtml(account.provider_label)}</b> · ${escapeHtml(account.label)} · ${escapeHtml(account.short_key || "")}</div>
              <span class="limit-state ${escapeAttr(account.state || "unknown")}">${escapeHtml(t(stateKeys[account.state] || "unknown"))}</span>
            </div>
            ${windowRows}
            ${availability}
            <div class="meta" style="margin-top:5px">${escapeHtml(details)}</div>
          </div>
        `;
      }).join("");
    }

    function renderRunner(runner) {
      state.runner = runner || {};
      const running = !!runner.running;
      const automatic = !!runner.automatic;
      $("runner-dot").className = "dot " + (running || automatic ? "on" : "off");
      const autoPrefix = automatic ? t("runnerAutomaticPrefix") : "";
      $("runner-text").textContent = running
        ? `${autoPrefix}${t("runnerActive")}${runner.pid ? ` #${runner.pid}` : ""}`
        : (automatic ? t("runnerWaiting") : t("runnerStopped"));

      $("start-btn").disabled = running || automatic;
      $("stop-btn").disabled = !running && !automatic;
      if (runner.log_tail) log(runner.log_tail);
    }

    function chatMatchesSession(chat, sessionId) {
      if (!chat || !sessionId) return false;
      return chat.session_id === sessionId
        || chat.logical_session_id === sessionId
        || (Array.isArray(chat.session_aliases) && chat.session_aliases.includes(sessionId));
    }

    function selectedChat() {
      return state.chats.find((chat) => chatMatchesSession(chat, state.selected)) || null;
    }

    function autoContinueForSession(sessionId) {
      const chat = state.chats.find((candidate) => chatMatchesSession(candidate, sessionId));
      const linkedIds = chat
        ? [chat.session_id, chat.logical_session_id, ...(chat.session_aliases || [])].filter(Boolean)
        : [sessionId];
      return state.autoContinues.find((auto) => linkedIds.includes(auto.session_id)) || null;
    }

    function selectedAutoContinue() {
      return autoContinueForSession(state.selected);
    }

    function activeAutoContinues() {
      return state.autoContinues.filter((auto) => auto.enabled);
    }

    function chatPreviewKey(chat) {
      return `${chat.jsonl_path || ""}|${chat.last_timestamp || ""}`;
    }

    function hydrateChatPreviews(chats) {
      for (const chat of chats) {
        const cached = state.messagePreviews[chat.session_id];
        if (cached && cached.text && cached.key === chatPreviewKey(chat)) {
          chat.last_user_message = cached.text;
          chat.last_user_message_loaded = true;
        }
      }
      return chats;
    }

    async function loadChatPreview(sessionId) {
      if (!sessionId || state.previewRequests[sessionId]) return;
      const chat = state.chats.find((item) => item.session_id === sessionId);
      if (!chat || chat.last_user_message_loaded) return;
      const key = chatPreviewKey(chat);
      state.previewRequests[sessionId] = true;
      try {
        const result = await api(`/api/chat-preview?session_id=${encodeURIComponent(sessionId)}`);
        const current = state.chats.find((item) => item.session_id === sessionId);
        if (!current || chatPreviewKey(current) !== key) return;
        const text = result.last_user_message || current.last_prompt || "";
        current.last_user_message = text;
        current.last_user_message_loaded = true;
        if (text) state.messagePreviews[sessionId] = { key, text };
        renderChats();
      } catch (err) {
        const current = state.chats.find((item) => item.session_id === sessionId);
        if (current && chatPreviewKey(current) === key) {
          current.last_user_message_loaded = false;
        }
      } finally {
        delete state.previewRequests[sessionId];
      }
    }

    function accountText(chat) {
      if (!chat) return "";
      const provider = "Codex";
      const copies = Array.isArray(chat.account_copies) ? chat.account_copies.filter(Boolean) : [];
      if (copies.length > 1) {
        return t("syncedAccounts", { count: copies.length, accounts: copies.join(", ") });
      }
      if (chat.account_status === "active") {
        return t("providerActive", { provider, account: chat.account_label || chat.account_short_key || "" });
      }
      if (chat.account_status === "other") {
        return t("otherAccount", { account: chat.account_label || chat.account_short_key || "" });
      }
      if (chat.account_status === "known") {
        return t("accountLabel", { account: chat.account_label || chat.account_short_key || "" });
      }
      return t("unlinkedAccount");
    }

    function renderSelect(select, currentValue, options, previousValue) {
      const normalizedCurrent = currentValue || "";
      const values = [...options];
      if (normalizedCurrent && !values.includes(normalizedCurrent)) values.unshift(normalizedCurrent);
      select.innerHTML = "";
      const base = document.createElement("option");
      base.value = "";
      base.textContent = normalizedCurrent ? `${t("chatSetting")} (${normalizedCurrent})` : t("chatSetting");
      select.appendChild(base);
      for (const value of values) {
        const option = document.createElement("option");
        option.value = value;
        option.textContent = value;
        select.appendChild(option);
      }
      select.value = previousValue && values.includes(previousValue) ? previousValue : "";
    }

    function renderSettingsControls() {
      const chat = selectedChat();
      $("selected-chat").textContent = chat
        ? `${t("targetTask", { title: chat.title || chat.short_id })} · ${chat.can_queue ? accountText(chat) : t("viewOnly")}`
        : t("noChatSelected");
      const reset = state.settingsSession !== state.selected;
      const previousModel = reset ? "" : $("model-select").value;
      const previousEffort = reset ? "" : $("effort-select").value;
      const previousPermission = reset ? "" : $("permission-select").value;
      const previousApproval = reset ? "" : $("approval-select").value;
      $("model-select").value = previousModel;
      $("model-select").placeholder = chat?.model || t("chatSetting");
      renderSelect($("effort-select"), chat && chat.effort_level, EFFORT_OPTIONS, previousEffort);
      renderSelect(
        $("permission-select"),
        chat?.sandbox_mode,
        SANDBOX_OPTIONS,
        previousPermission,
      );
      renderSelect($("approval-select"), chat && chat.approval_policy, APPROVAL_OPTIONS, previousApproval);


      const disabled = !(chat && chat.can_queue);
      $("model-select").disabled = disabled;
      $("effort-select").disabled = disabled;
      $("permission-select").disabled = disabled;
      $("approval-select").disabled = disabled;
      $("priority-select").disabled = disabled;
      $("add-btn").disabled = disabled;
      state.settingsSession = state.selected;
      renderTransferButton();
    }

    function selectedSettingPayload() {
      const chat = selectedChat();
      return {
        model_override: $("model-select").value,
        effort_level_override: $("effort-select").value,
        sandbox_mode_override: $("permission-select").value,
        approval_policy_override: $("approval-select").value,
        priority: Number($("priority-select").value || 100),
      };
    }

    function renderAutoButton() {
      const auto = selectedAutoContinue();
      const selected = selectedChat();
      const selectedAvailable = !!(selected && selected.can_queue);
      const activeForSelected = !!(auto && auto.enabled);
      $("auto-btn").disabled = (!selectedAvailable && !activeForSelected) || state.autoBusy;
      $("auto-btn").className = activeForSelected ? "danger" : "blue";
      $("auto-btn").textContent = state.autoBusy
        ? (state.autoBusyAction === "disable" ? t("disablingAutoContinue") : t("enablingAutoContinue"))
        : activeForSelected
        ? t("disableAutoContinue")
        : t("enableAutoContinue");
    }

    function transferAvailable(chat) {
      return !!(chat && chat.account_status === "other");
    }

    function renderTransferButton() {
      $("transfer-btn").disabled = !transferAvailable(selectedChat()) || state.transferBusy;
      $("transfer-btn").textContent = t(state.transferBusy ? "importInProgress" : "copyToActiveChatGpt");
    }

    function formatDateTime(value) {
      if (!value) return "";
      const date = new Date(value);
      if (Number.isNaN(date.getTime())) return String(value);
      return DATE_TIME_FORMAT.format(date);
    }

    function formatDuration(seconds) {
      const total = Math.max(0, Math.round(Number(seconds) || 0));
      const hours = Math.floor(total / 3600);
      const minutes = Math.floor((total % 3600) / 60);
      const secs = total % 60;
      if (hours) return `${hours}h ${minutes}m`;
      if (minutes) return `${minutes}m ${secs}s`;
      return `${secs}s`;
    }

    function autoActionLabel(auto) {
      if (!auto) return t("continueAction");
      if (auto.action === "retry_failed_prompt") {
        return t("retryWithoutDuplicate", { prompt: auto.recovery_prompt_preview || t("lastMessageLower") });
      }
      if (auto.action === "codex_inspect") return t("inspectCodexTurn");
      return auto.action === "continue_interrupted" ? t("continueInterrupted") : t("continueAction");
    }

    function autoStatusLabel(status) {
      const keys = {
        armed: "stateArmed",
        monitoring: "stateMonitoring",
        waiting_limit: "stateWaitingLimit",
        waiting_retry: "stateWaitingRetry",
        sending: "stateSending",
        failed: "stateFailed",
        blocked: "stateBlocked",
        blocked_permission: "stateBlockedPermission",
        done: "stateDone",
        disabled: "stateDisabled",
      };
      return t(keys[status] || "off");
    }

    function autoStatusText(auto) {
      if (!auto) return "";
      const shortId = (auto.session_id || "").slice(0, 8);
      const title = auto.title ? ` · ${auto.title}` : "";
      const runnerText = state.runner && state.runner.running ? t("runnerActiveLower") : t("runnerStoppedLower");
      if (auto.enabled) {
        if (auto.status === "armed" || auto.status === "monitoring") {
          const wait = auto.next_check_in_seconds
            ? t("nextCheckSuffix", { duration: formatDuration(auto.next_check_in_seconds) })
            : "";
          return t("autoMonitoring", { id: shortId, title, action: "", wait, runner: runnerText });
        }
        if (auto.status === "waiting_limit") {
          const wait = auto.next_check_in_seconds
            ? t("checkSuffix", { duration: formatDuration(auto.next_check_in_seconds) })
            : "";
          const until = auto.not_before ? t("untilSuffix", { time: formatDateTime(auto.not_before) }) : "";
          return t("autoWaitingLimit", {
            id: shortId,
            title,
            until,
            action: autoActionLabel(auto),
            wait,
            runner: runnerText,
          });
        }
        if (auto.status === "waiting_retry") return t("autoWaitingRetry", { id: shortId, title, runner: runnerText });
        if (auto.status === "sending") return t("autoSending", { id: shortId, title, action: autoActionLabel(auto), runner: runnerText });
        return t("autoEnabled", { id: shortId, title, runner: runnerText });
      }
      if (auto.status === "failed" || auto.status === "blocked" || auto.status === "blocked_permission") {
        return t("autoFailed", {
          status: autoStatusLabel(auto.status),
          id: shortId,
          title,
          error: localizeRuntimeMessage(auto.last_error) || t("errorLower"),
        });
      }
      if (auto.status === "done") return t("autoDone", { id: shortId, title });
      if (auto.status === "disabled") return t("autoDisabled", { id: shortId, title });
      return t("autoOff", { status: autoStatusLabel(auto.status), id: shortId, title });
    }

    function renderAutoFeedback(message = null, level = null) {
      const el = $("auto-feedback");
      const auto = selectedAutoContinue();
      const activeCount = activeAutoContinues().length;
      const text = message ?? (autoStatusText(auto) || (activeCount ? t("autoActiveCount", { count: activeCount }) : ""));
      el.textContent = text || "";
      const resolvedLevel = level || (
        auto && (auto.status === "failed" || auto.status === "blocked" || auto.status === "blocked_permission")
          ? "error"
          : auto && auto.enabled && !(state.runner && state.runner.running)
          ? "warn"
          : auto && auto.enabled
          ? "ok"
          : ""
      );
      el.className = `meta auto-feedback ${resolvedLevel}`.trim();
    }

    function renderChats() {
      const filter = $("chat-filter").value.trim().toLowerCase();
      const list = $("chat-list");
      if (chatPreviewObserver) chatPreviewObserver.disconnect();
      chatPreviewObserver = typeof IntersectionObserver === "undefined"
        ? null
        : new IntersectionObserver((entries, observer) => {
            for (const entry of entries) {
              if (!entry.isIntersecting) continue;
              observer.unobserve(entry.target);
              loadChatPreview(entry.target.dataset.sessionId);
            }
          }, { root: list, rootMargin: "160px 0px" });
      let previewFallbackCount = 0;
      const chats = state.chats.filter((chat) => {
        const hay = [chat.title, chat.cwd, chat.session_id, chat.logical_session_id, ...(chat.session_aliases || []), chat.last_prompt, chat.last_user_message, chat.source, chat.provider, ...(chat.account_copies || [])].join(" ").toLowerCase();
        return hay.includes(filter);
      }).sort((a, b) => Date.parse(b.last_timestamp || 0) - Date.parse(a.last_timestamp || 0));
      list.innerHTML = "";
      if (!chats.length) {
        list.innerHTML = `<div class="empty">${t("noChats")}</div>`;
        renderSettingsControls();
        renderAutoButton();
        renderTransferButton();
        renderAutoFeedback();
        return;
      }
      for (const chat of chats) {
        const btn = document.createElement("button");
        btn.className = "chat" + (chatMatchesSession(chat, state.selected) ? " active" : "") + (!chat.can_queue ? " view-only" : "");
        const location = chat.cwd || "";
        const accountBadge = accountText(chat);
        const lastMessage = chat.last_user_message || "";
        const lastMessageLoaded = !!(chat.last_user_message_loaded || lastMessage);
        const lastMessageLabel = t("lastMessage");
        const lastMessageText = lastMessage || (lastMessageLoaded ? t("unavailable") : t("loadingLower"));
        const usableBadge = chat.can_queue ? t("usableLower") : t("viewOnly");
        const autoBadge = autoContinueForSession(chat.session_id)?.enabled
          ? `<span class="badge">${t("autoContinueActive")}</span>`
          : "";

        btn.innerHTML = `
          <span class="chat-title">${escapeHtml(chat.short_id)} · ${escapeHtml(chat.title || t("untitled"))}</span>
          <span class="chat-last-message${lastMessage ? "" : " unavailable"}" title="${escapeAttr(`${lastMessageLabel} ${lastMessageText}`)}"><b>${lastMessageLabel}</b> ${escapeHtml(lastMessageText)}</span>
          <span class="chat-sub">
            <span class="badge">${escapeHtml(chat.source || "")}</span>
            <span class="badge">${usableBadge}</span>
            ${autoBadge}
            <span class="badge">${escapeHtml(accountBadge)}</span>
            ${chat.model ? `<span class="badge">${escapeHtml(chat.model)}</span>` : ""}
            ${chat.message_count >= 0 ? `${escapeHtml(String(chat.message_count || 0))} msg` : ""}
          </span>
          <span class="chat-sub">${escapeHtml(location)}</span>
          <span class="chat-sub">${escapeHtml(formatDateTime(chat.last_timestamp))}</span>
        `;
        btn.onclick = () => {
          state.selected = chat.session_id;
          state.settingsSession = null;
          renderSettingsControls();
          renderAutoButton();
          renderAutoFeedback();
          renderChats();
        };
        list.appendChild(btn);
        if (!lastMessageLoaded) {
          btn.dataset.sessionId = chat.session_id;
          if (chatPreviewObserver) {
            chatPreviewObserver.observe(btn);
          } else if (previewFallbackCount < 6) {
            previewFallbackCount += 1;
            loadChatPreview(chat.session_id);
          }
        }
      }
      renderSettingsControls();
      renderAutoButton();
      renderTransferButton();
      renderAutoFeedback();
    }

    function renderQueue(data) {
      const previousStatus = new Map(state.queue.map((item) => [item.id, item.status]));
      state.queue = [...(data.items || [])].sort((a, b) =>
        (a.priority ?? 100) - (b.priority ?? 100) || (a.order ?? 0) - (b.order ?? 0)
      );
      for (const item of state.queue) {
        if (item.status !== "done" || !previousStatus.has(item.id) || previousStatus.get(item.id) === "done") continue;
        delete state.messagePreviews[item.session_id];
        const chat = state.chats.find((candidate) => candidate.session_id === item.session_id);
        if (chat) {
          chat.last_user_message_loaded = false;
          void loadChatPreview(item.session_id);
        }
      }
      state.autoContinues = Array.isArray(data.auto_continues)
        ? data.auto_continues
        : (data.auto_continue ? [data.auto_continue] : []);
      renderRunner(data.runner || {});
      renderAutoButton();
      renderAutoFeedback();
      const recovery = data.recovery || null;
      const recoveryBox = recovery ? `
        <div class="recovery-box">
          ${t("recoveryTitle")}: <b>${escapeHtml(recovery.recovery_prompt_preview || recovery.prompt || t("automaticAnalysis"))}</b> ${t("onChat")} ${escapeHtml((recovery.session_id || "").slice(0, 8))}.
          ${recovery.recovery_followup_count ? `<br><span class="meta">${escapeHtml(t("recoveredFollowups", { count: recovery.recovery_followup_count }))}</span>` : ""}
          ${recovery.not_before ? `<br><span class="meta">${escapeHtml(t("notBefore", { time: formatDateTime(recovery.not_before) }))}</span>` : ""}
        </div>
      ` : "";
      const runner = state.runner || {};
      const runnerLabel = runner.running
        ? `${t("runnerActive")}${runner.pid ? ` #${escapeHtml(runner.pid)}` : ""}`
        : (runner.automatic ? t("runnerWaiting") : t("runnerStopped"));
      const autos = [...state.autoContinues].sort((a, b) => Number(!!b.enabled) - Number(!!a.enabled));
      const autoBoxes = autos.map((auto) => {
        const effective = auto.fingerprint && auto.fingerprint.effective ? auto.fingerprint.effective : {};
        const autoDetails = [
          `${t("status")}: ${escapeHtml(autoStatusLabel(auto.status))}`,
          `${t("action")}: ${escapeHtml(autoActionLabel(auto))}`,
          auto.recovery_followup_count ? `${t("recoveredMessages")}: ${escapeHtml(String(auto.recovery_followup_count))}` : "",
          `${t("runner")}: ${runnerLabel}`,
          `${t("source")}: ${escapeHtml(auto.source || "Codex")}`,
          `${t("model")}: ${escapeHtml(auto.model_override || effective.model || "chat")}`,
          `${t("effort")}: ${escapeHtml(auto.effort_level_override || effective.effortLevel || "chat")}`,
          `${t("sandbox")}: ${escapeHtml(auto.sandbox_mode_override || effective.sandboxMode || "—")}`,
          `${t("approvals")}: ${escapeHtml(auto.approval_policy_override || effective.approvalPolicy || "—")}`,
          `${t("checks")}: ${escapeHtml(String(auto.attempts || 0))}`,
          auto.last_action_at ? `${t("lastAction")}: ${escapeHtml(formatDateTime(auto.last_action_at))}` : "",
          auto.sending_started_at ? `${t("sendingStarted")}: ${escapeHtml(formatDateTime(auto.sending_started_at))}` : "",
          auto.not_before && auto.status !== "sending" ? `${t("nextAttempt")}: ${escapeHtml(formatDateTime(auto.not_before))}` : "",
          auto.next_check_in_seconds ? `${t("nextCheck")}: ${escapeHtml(t("inDuration", { duration: formatDuration(auto.next_check_in_seconds) }))}` : "",
          auto.last_check_at ? `${t("lastCheck")}: ${escapeHtml(formatDateTime(auto.last_check_at))}` : "",
          auto.updated_at ? `${t("updated")}: ${escapeHtml(formatDateTime(auto.updated_at))}` : "",
        ].filter(Boolean).join("<br>");
        return `
          <div class="auto-box">
            ${t("autoContinue")}: <b>${auto.enabled ? t("active") : escapeHtml(autoStatusLabel(auto.status))}</b>
            ${t("onChat")} ${escapeHtml((auto.session_id || "").slice(0, 8))}
            ${auto.title ? ` · ${escapeHtml(auto.title)}` : ""}.
            <br><span class="meta">${autoDetails}</span>
            ${auto.last_error && auto.status !== "sending" ? `<br><span class="meta">${escapeHtml(localizeRuntimeMessage(auto.last_error))}</span>` : ""}
          </div>
        `;
      }).join("");

      if (!state.queue.length) {
        $("queue").innerHTML = autoBoxes + recoveryBox + `<div class="empty">${t("queueEmpty")}</div>`;
        return;
      }

      const rows = state.queue.map((item) => {
        const limitWait = item.status === "pending" && Date.parse(item.limit_wait_until) > Date.now();
        const waitingStatus = limitWait ? "waiting-reset" : item.status;
        const deadline = Math.max(Date.parse(item.limit_wait_until) || 0, Date.parse(item.not_before) || 0);
        const readyAfter = limitWait
          ? `<span class="queue-deadline">${escapeHtml(t("queueWaitingUntil", { time: formatDateTime(deadline) }))}</span>`
          : "";
        return `
        <tr>
          <td style="width:160px"><span class="status-pill ${escapeHtml(waitingStatus || "")}">${escapeHtml(limitWait ? t("queueWaitingReset") : queueStatusLabel(item.status))}</span>${readyAfter}</td>
          <td><b>${escapeHtml(item.title || item.session_id || "")}</b><br><span class="meta">${escapeHtml((item.prompt || "").slice(0, 180))}</span></td>
          <td style="width:178px">
            <button data-remove="${escapeAttr(item.id || "")}" ${item.status === "running" ? "disabled" : ""}>${t("remove")}</button>
            <button data-reset="${escapeAttr(item.id || "")}" ${["failed", "blocked"].includes(item.status) ? "" : "disabled"}>${t("reset")}</button>
          </td>
        </tr>
      `; }).join("");

      $("queue").innerHTML = autoBoxes + recoveryBox + `<div class="queue-table"><table><thead><tr><th>${t("status")}</th><th>${t("messages")}</th><th>${t("actions")}</th></tr></thead><tbody>${rows}</tbody></table></div>`;
    }

    function queueStatusLabel(status) {
      const key = {
        pending: "queueStatePending",
        running: "queueStateRunning",
        done: "queueStateDone",
        failed: "queueStateFailed",
        rate_limited: "queueStateRateLimited",
        blocked: "queueStateBlocked",
      }[status];
      return key ? t(key) : (status || t("off"));
    }

    async function refreshDoctor() {
      if (state.doctorBusy) return;
      state.doctorBusy = true;
      try {
        renderDoctor(await api("/api/doctor"));
      } catch (err) {
        appendLog(t("environmentError", { error: localizeRuntimeMessage(err.message) }));
      } finally {
        state.doctorBusy = false;
      }
    }

    async function refreshAll() {
      if (state.refreshBusy) return;
      state.refreshBusy = true;
      void refreshDoctor();
      try {
        const queueTask = api("/api/queue").then((queue) => renderQueue(queue));
        const chatsTask = api("/api/chats").then((chats) => {
          state.chats = hydrateChatPreviews(chats.chats || []);
          const selected = state.chats.find((chat) => chatMatchesSession(chat, state.selected));
          if (selected) state.selected = selected.session_id;
          renderChats();
        });
        const [queueResult, chatsResult] = await Promise.allSettled([queueTask, chatsTask]);
        if (queueResult.status === "rejected") appendLog(t("queueError", { error: localizeRuntimeMessage(queueResult.reason.message) }));
        if (chatsResult.status === "rejected") {
          appendLog(t("chatError", { error: localizeRuntimeMessage(chatsResult.reason.message) }));
        }
      } catch (err) {
        appendLog(t("refreshError", { error: localizeRuntimeMessage(err.message) }));
      } finally {
        state.refreshBusy = false;
      }
    }

    async function addMessages() {
      try {
        const selected = selectedChat();
        if (selected && selected.account_status === "other") throw new Error(t("otherAccountCannotSend"));
        if (selected && !selected.can_queue) throw new Error(t("viewOnlyCannotQueue"));
        const result = await api("/api/add", {
          method: "POST",
          body: JSON.stringify({ session_id: state.selected, messages: $("messages").value, ...selectedSettingPayload() }),
        });
        $("messages").value = "";
        appendLog(t("queuedMessages", { count: result.added }));
        await refreshAll();
      } catch (err) {
        appendLog(t("addError", { error: localizeRuntimeMessage(err.message) }));
      }
    }

    async function checkSettings() {
      try {
        const result = await api("/api/check-settings", { method: "POST", body: "{}" });
        const lines = result.results.map((r) => `${r.id}: ${r.ok ? "ok" : r.diffs.join("; ")}`);
        appendLog(lines.length ? lines.join("\n") : t("noQueueItems"));
      } catch (err) {
        appendLog(t("settingsError", { error: localizeRuntimeMessage(err.message) }));
      }
    }

    async function toggleAutoContinue() {
      const auto = selectedAutoContinue();
      const activeForSelected = !!(auto && auto.enabled);
      state.autoBusy = true;
      state.autoBusyAction = activeForSelected ? "disable" : "enable";
      renderAutoButton();
      renderAutoFeedback(activeForSelected ? t("autoDisableProgress") : t("autoEnablePrepareProgress"), "warn");
      appendLog(activeForSelected ? t("autoDisableProgress") : t("autoEnableProgress"));
      try {
        const result = await api("/api/auto-continue", {
          method: "POST",
          body: JSON.stringify({ enabled: !activeForSelected, session_id: state.selected, ...selectedSettingPayload() }),
        });
        state.autoContinues = Array.isArray(result.auto_continues)
          ? result.auto_continues
          : (result.auto_continue ? [result.auto_continue] : []);
        const changed = result.auto_continue || selectedAutoContinue();
        const message = autoStatusText(changed) || (activeForSelected ? t("autoDisabledSuccess") : t("autoEnabledSuccess"));
        appendLog(message);
        renderAutoFeedback(message, changed && (changed.status === "failed" || changed.status === "blocked") ? "error" : "ok");
        await refreshAll();
      } catch (err) {
        const message = t("autoContinueError", { error: localizeRuntimeMessage(err.message) });
        renderAutoFeedback(message, "error");
        appendLog(message);
      } finally {
        state.autoBusy = false;
        state.autoBusyAction = null;
        renderAutoButton();
      }
    }

    async function transferChat() {
      const selected = selectedChat();
      if (!transferAvailable(selected)) return;
      if (!window.confirm(t("confirmCopyCodex"))) return;
      state.transferBusy = true;
      renderTransferButton();
      try {
        const result = await api("/api/transfer-chat", {
          method: "POST",
          body: JSON.stringify({ session_id: selected.session_id }),
        });
        state.chats = hydrateChatPreviews(result.chats || state.chats);
        const transfer = result.transfer || {};
        appendLog(t("importCompleted", {
          status: transfer.status || "ok",
          title: transfer.title || selected.title || state.selected,
        }));
        renderChats();
        await refreshAll();
      } catch (err) {
        appendLog(t("importError", { error: localizeRuntimeMessage(err.message) }));
      } finally {
        state.transferBusy = false;
        renderTransferButton();
      }
    }

    async function removeItem(id) {
      await api("/api/remove", { method: "POST", body: JSON.stringify({ id }) });
      await refreshAll();
    }

    async function resetItem(id) {
      await api("/api/reset", { method: "POST", body: JSON.stringify({ id }) });
      await refreshAll();
    }

    async function startRunner() {
      const data = await api("/api/runner/start", { method: "POST", body: JSON.stringify({ poll_seconds: 60 }) });
      renderRunner(data);
      await refreshAll();
    }

    async function stopRunner() {
      const data = await api("/api/runner/stop", { method: "POST", body: "{}" });
      renderRunner(data);
      await refreshAll();
    }

    function escapeHtml(value) {
      return String(value ?? "").replace(/[&<>"']/g, (ch) => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[ch]));
    }
    function escapeAttr(value) {
      return escapeHtml(value).replace(/`/g, "&#96;");
    }

    $("refresh-btn").onclick = refreshAll;
    $("add-btn").onclick = addMessages;
    $("check-btn").onclick = checkSettings;
    $("auto-btn").onclick = toggleAutoContinue;
    $("transfer-btn").onclick = transferChat;
    $("start-btn").onclick = startRunner;
    $("stop-btn").onclick = stopRunner;
    $("chat-filter").oninput = renderChats;
    $("queue").onclick = async (event) => {
      const { remove, reset } = event.target.closest("button")?.dataset || {};
      try {
        if (remove) await removeItem(remove);
        if (reset) await resetItem(reset);
      } catch (error) {
        appendLog(error.message);
      }
    };

    refreshAll();
    setInterval(refreshAll, 5000);
    window.addEventListener("focus", refreshAll);
    document.addEventListener("visibilitychange", () => {
      if (!document.hidden) refreshAll();
    });
  </script>
</body>
</html>
"""


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Local dashboard for Codex Queue.")
    parser.add_argument("--host", choices=["127.0.0.1", "localhost"], default="127.0.0.1")
    parser.add_argument("--port", type=int, default=8765)
    parser.add_argument("--windows-home")
    parser.add_argument("--state-dir")
    parser.add_argument("--codex")
    return parser


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    paths = app.resolve_paths(args.windows_home, args.state_dir)
    codex_exe = app.find_codex_executable(paths, args.codex)
    state = WebState(paths, codex_exe)

    class Handler(QueueRequestHandler):
        pass

    Handler.state = state
    server = ThreadingHTTPServer((args.host, args.port), Handler)
    state.start_account_sync_monitor()
    state.start_runner_monitor()
    print(f"http://{args.host}:{server.server_port}/", flush=True)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        return 0
    finally:
        state.stop_runner_monitor()
        state.stop_runner()
        state.stop_account_sync_monitor()
        server.server_close()



if __name__ == "__main__":
    raise SystemExit(main())
