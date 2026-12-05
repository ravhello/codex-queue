from __future__ import annotations
import argparse
import base64
import copy
import contextlib
import dataclasses
import datetime as dt
import functools
import hashlib
import json
import mmap
import os
import queue as queue_module
import re
import shutil
import sqlite3
import subprocess
import sys
import tempfile
import threading
import time
import uuid
from pathlib import Path
from typing import Any


APP_DIR_NAME = ".codex-queue"
QUEUE_FILE_NAME = "queue.json"
ACCOUNT_INDEX_FILE_NAME = "accounts.json"
LOG_DIR_NAME = "logs"
AUTO_CONTINUE_CANCEL_DIR_NAME = "auto-continue-cancellations"
QUEUE_VERSION = 2
STATUS_PENDING = "pending"
STATUS_DONE = "done"
STATUS_FAILED = "failed"
STATUS_BLOCKED = "blocked"
STATUS_RECOVERY = "recovery"
RECOVERY_PROMPT = "continua"
CODEX_RECOVERY_PRIORITY = -1000
RATE_LIMIT_EXIT = 75
CONFIG_CHANGED_EXIT = 78
RATE_LIMIT_RESET_DELAY_SECONDS = 60
ACCOUNT_LIMIT_REFRESH_SECONDS = 5 * 60
ACCOUNT_LIMIT_LIVE_MAX_AGE_SECONDS = 5 * 60
ACCOUNT_LIMIT_TRANSCRIPT_SCAN_PER_ACCOUNT = 8
SYNTHETIC_MODELS = {"<synthetic>"}
CODEX_EXTERNAL_AUTH_ENV_VARS = {
    "CODEX_API_KEY",
    "OPENAI_API_KEY",
    "OPENAI_BASE_URL",
    "OPENAI_ORG_ID",
    "OPENAI_PROJECT_ID",
}
UTC = dt.timezone.utc
PROVIDER_CODEX = "codex"
VALID_CODEX_SANDBOX_MODES = {
    "danger-full-access",
    "read-only",
    "workspace-write",
}
VALID_CODEX_APPROVAL_POLICIES = {
    "never",
    "on-failure",
    "on-request",
    "untrusted",
}
DESKTOP_STATE_ACTIVE = "active"
DESKTOP_STATE_ARCHIVED = "archived"
DESKTOP_STATE_DELETED = "deleted"
_ACCOUNT_INDEX_LOCK = threading.RLock()
_CODEX_APP_SERVER_LOCK = threading.RLock()
_POWERSHELL_SCRIPT_CACHE_LOCK = threading.RLock()
_STATE_FILE_LOCKS = threading.local()
ATOMIC_REPLACE_RETRY_DELAYS = (0.02, 0.05, 0.1, 0.2, 0.4, 0.8, 1.0, 1.0)
class StateFileError(ValueError):
    """A durable state file exists but cannot be trusted."""


def _acquire_os_file_lock(handle: Any) -> None:
    if os.name == "nt":
        import msvcrt

        handle.seek(0, os.SEEK_END)
        if handle.tell() == 0:
            handle.write(b"\0")
            handle.flush()
        handle.seek(0)
        msvcrt.locking(handle.fileno(), msvcrt.LK_LOCK, 1)
        return

    import fcntl

    fcntl.flock(handle.fileno(), fcntl.LOCK_EX)


def _release_os_file_lock(handle: Any) -> None:
    if os.name == "nt":
        import msvcrt

        handle.seek(0)
        msvcrt.locking(handle.fileno(), msvcrt.LK_UNLCK, 1)
        return

    import fcntl

    fcntl.flock(handle.fileno(), fcntl.LOCK_UN)


@contextlib.contextmanager
def _state_file_lock(thread_lock: threading.RLock, state_path: Path) -> Any:
    """Serialize a state transaction across threads and local processes."""

    lock_path = state_path.with_name(f"{state_path.name}.lock")
    try:
        key = str(lock_path.resolve())
    except OSError:
        key = str(lock_path.absolute())

    with thread_lock:
        active = getattr(_STATE_FILE_LOCKS, "active", None)
        if active is None:
            active = {}
            _STATE_FILE_LOCKS.active = active
        entry = active.get(key)
        if entry is not None:
            entry["depth"] += 1
            try:
                yield
            finally:
                entry["depth"] -= 1
            return

        lock_path.parent.mkdir(parents=True, exist_ok=True)
        handle = lock_path.open("a+b")
        try:
            _acquire_os_file_lock(handle)
            active[key] = {"depth": 1, "handle": handle}
            try:
                yield
            finally:
                del active[key]
                _release_os_file_lock(handle)
        finally:
            handle.close()


def account_index_lock(paths: Paths) -> Any:
    return _state_file_lock(_ACCOUNT_INDEX_LOCK, account_index_path(paths))


def atomic_replace_with_retry(source: Path, destination: Path) -> None:
    """Replace a state file atomically, tolerating brief Windows sharing races."""

    for delay in (*ATOMIC_REPLACE_RETRY_DELAYS, None):
        try:
            os.replace(source, destination)
            return
        except PermissionError:
            if delay is None:
                raise
            time.sleep(delay)


def atomic_write_utf8(path: Path, value: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.NamedTemporaryFile("w", encoding="utf-8", dir=path.parent, delete=False) as handle:
        handle.write(value)
        temp_path = Path(handle.name)
    atomic_replace_with_retry(temp_path, path)


RATE_LIMIT_PATTERNS = [
    r"\brate[- ]?limit(?:ed)?\b",
    r"\busage limit\b",
    r"\bweekly limit\b",
    r"\bdaily limit\b",
    r"\byou(?:'ve| have)? hit (?:your|the).{0,40}\blimit\b",
    r"\blimit reached\b",
    r"\bquota\b",
    r"\btoo many requests\b",
    r"\b429\b",
    r"\btry again later\b",
    r"\bcapacity\b",
]
PERMISSION_WAIT_PATTERNS = [
    r"\brichied(?:e|ono)\s+approvazione\b",
    r"\bin attesa di approvazione\b",
    r"\bpermessi? di scrittura\b",
    r"\bapproval required\b",
    r"\brequires approval\b",
    r"\bpermission approval\b",
    r"\bcannot proceed without approval\b",
]
@dataclasses.dataclass(frozen=True)
class Chat:
    session_id: str
    title: str
    cwd: str | None
    permission_mode: str | None
    model: str | None
    jsonl_path: Path
    last_timestamp: str | None
    message_count: int
    last_prompt: str | None
    last_user_message: str | None = None
    effort_level: str | None = None
    source: str = "Codex"
    source_key: str = "codex_app"
    can_queue: bool = True
    account_key: str | None = None
    account_label: str | None = None
    account_status: str = "unknown"
    account_copies: tuple[str, ...] = ()
    logical_session_id: str | None = None
    session_aliases: tuple[str, ...] = ()
    provider: str = PROVIDER_CODEX
    sandbox_mode: str | None = None
    approval_policy: str | None = None
    personality: str | None = None
    archived: bool = False


@dataclasses.dataclass(frozen=True)
class Paths:
    windows_home: Path
    state_dir: Path
    queue_file: Path
    log_dir: Path

    codex_home_override: Path | None = None

    @property
    def codex_home(self) -> Path:
        return self.codex_home_override or self.windows_home / ".codex"


@dataclasses.dataclass(frozen=True)
class AccountInfo:
    key: str
    label: str
    account_uuid_hash: str | None
    organization_uuid_hash: str | None
    email_hash: str | None
    source_changed_at: str | None


@dataclasses.dataclass(frozen=True)
class RunResult:
    returncode: int
    stdout: str
    stderr: str
    rate_limited: bool
    reset_at: str | None


@dataclasses.dataclass(frozen=True)
class CodexRecoveryPlan:
    prompt: str
    kind: str
    rollback_turn_ids: tuple[str, ...]
    followup_prompts: tuple[str, ...]
    source_turn_ids: tuple[str, ...]


class AutoContinueCancelled(Exception):
    pass


def local_now() -> dt.datetime:
    return dt.datetime.now().astimezone().replace(microsecond=0)


def now_utc() -> str:
    return local_now().isoformat()


def parse_iso(value: str | None) -> dt.datetime | None:
    if not value:
        return None
    try:
        if value.endswith(("Z", "z")):
            value = value[:-1] + "+00:00"
        parsed = dt.datetime.fromisoformat(value)
    except ValueError:
        return None
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=UTC)
    return parsed


def iso_from_epoch_ms(value: Any) -> str | None:
    if not isinstance(value, (int, float)):
        return None
    try:
        return dt.datetime.fromtimestamp(value / 1000, tz=UTC).replace(microsecond=0).isoformat()
    except (OSError, OverflowError, ValueError):
        return None


def unique_paths(paths: list[Path]) -> list[Path]:
    seen: set[str] = set()
    result: list[Path] = []
    for path in paths:
        key = str(path).lower() if os.name == "nt" else str(path)
        if key in seen:
            continue
        seen.add(key)
        result.append(path)
    return result


def path_exists(path: Path) -> bool:
    try:
        return path.exists()
    except OSError:
        return False


def is_wsl() -> bool:
    if os.name == "nt":
        return False
    try:
        return "microsoft" in Path("/proc/version").read_text(errors="ignore").lower()
    except OSError:
        return False


def windows_to_local_path(value: str | Path) -> Path:
    raw = normalize_windows_path(str(value).strip().strip('"'))
    wsl_match = re.match(r"^[\\/]+mnt[\\/]([a-zA-Z])[\\/](.*)$", raw)
    if os.name == "nt" and wsl_match:
        drive = wsl_match.group(1).upper()
        rest = wsl_match.group(2).replace("/", "\\")
        return Path(f"{drive}:\\{rest}")
    match = re.match(r"^([a-zA-Z]):[\\/](.*)$", raw)
    if os.name != "nt" and match:
        drive = match.group(1).lower()
        rest = match.group(2).replace("\\", "/")
        return Path("/mnt") / drive / rest
    return Path(raw)


def normalize_windows_path(value: str) -> str:
    if value.startswith("\\\\?\\UNC\\"):
        return "\\\\" + value[8:]
    if value.startswith("\\\\?\\"):
        return value[4:]
    return value


def cwd_accessible(cwd: str | None) -> bool:
    if not cwd:
        return False
    try:
        return windows_to_local_path(cwd).exists()
    except OSError:
        return False


def is_windows_path(value: str | None) -> bool:
    if not value:
        return False
    normalized = normalize_windows_path(value)
    return bool(re.match(r"^[a-zA-Z]:[\\/]", normalized) or normalized.startswith("\\\\"))


@functools.lru_cache(maxsize=256)
def windows_path_accessible(value: str | None) -> bool:
    if not is_windows_path(value) or shutil.which("powershell.exe") is None:
        return False
    command = f"if (Test-Path -LiteralPath {powershell_single_quote(str(value))}) {{ exit 0 }} else {{ exit 1 }}"
    try:
        result = subprocess.run(
            local_powershell_hidden_command(command),
            capture_output=True,
            timeout=8,
            **background_process_kwargs(),
        )
    except (OSError, subprocess.SubprocessError):
        return False
    return result.returncode == 0


def local_to_windows_path(path: Path) -> str:
    raw = str(path)
    match = re.match(r"^[\\/]+mnt[\\/]([a-zA-Z])[\\/](.*)$", raw)
    if match:
        drive = match.group(1).upper()
        rest = match.group(2).replace("/", "\\")
        return f"{drive}:\\{rest}"
    return raw


def is_python_cli_script(executable: Path) -> bool:
    if executable.suffix.lower() == ".py":
        return True
    if executable.suffix:
        return False
    try:
        with executable.open("rb") as handle:
            first_line = handle.readline(256).lower()
    except OSError:
        return False
    return first_line.startswith(b"#!") and b"python" in first_line


def local_executable_command(executable: Path, arguments: list[str]) -> list[str]:
    if os.name == "nt" and is_python_cli_script(executable):
        return [sys.executable, str(executable), *arguments]
    return [str(executable), *arguments]


def background_process_kwargs() -> dict[str, int]:
    if os.name != "nt":
        return {}
    creation_flags = int(getattr(subprocess, "CREATE_NO_WINDOW", 0))
    return {"creationflags": creation_flags} if creation_flags else {}


def powershell_script_cache_dir() -> Path | None:
    if os.name == "nt":
        base = Path(os.environ.get("LOCALAPPDATA") or Path.home())
        return base / "CodexQueue" / "PowerShell"
    paths = resolve_paths()
    if re.match(r"^/mnt/[a-zA-Z]/", str(paths.windows_home)):
        return paths.windows_home / APP_DIR_NAME / "tmp" / "powershell"
    return None


def cached_powershell_script(script: str) -> Path:
    cache_dir = powershell_script_cache_dir()
    if cache_dir is None:
        raise OSError("Cache Windows PowerShell non disponibile.")
    normalized = script.replace("\r\n", "\n").replace("\r", "\n").rstrip("\n") + "\n"
    payload = b"\xef\xbb\xbf" + normalized.encode("utf-8")
    digest = hashlib.sha256(payload).hexdigest()
    path = cache_dir / f"script-{digest}.ps1"
    with _POWERSHELL_SCRIPT_CACHE_LOCK:
        try:
            if path.read_bytes() == payload:
                return path
        except OSError:
            pass
        cache_dir.mkdir(parents=True, exist_ok=True)
        with tempfile.NamedTemporaryFile("wb", dir=cache_dir, delete=False) as handle:
            handle.write(payload)
            temporary = Path(handle.name)
        try:
            if os.name != "nt":
                temporary.chmod(0o600)
            atomic_replace_with_retry(temporary, path)
        finally:
            try:
                temporary.unlink(missing_ok=True)
            except OSError:
                pass
    return path


def local_powershell_hidden_command(script: str, powershell: str | None = None) -> list[str]:
    executable = powershell or shutil.which("powershell.exe") or "powershell.exe"
    script_path = cached_powershell_script(script)
    return [
        executable,
        "-NoLogo",
        "-NoProfile",
        "-NonInteractive",
        "-WindowStyle",
        "Hidden",
        "-ExecutionPolicy",
        "Bypass",
        "-File",
        local_to_windows_path(script_path),
    ]


WINDOWS_HIDDEN_PROXY_CSHARP = r'''
using System;
using System.Diagnostics;
using System.IO;
using System.Runtime.InteropServices;
using System.Text;
using System.Threading;
using Microsoft.Win32.SafeHandles;

public static class HiddenProcessProxy
{
    private const uint JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE = 0x00002000;

    [StructLayout(LayoutKind.Sequential)]
    private struct JOBOBJECT_BASIC_LIMIT_INFORMATION
    {
        public long PerProcessUserTimeLimit;
        public long PerJobUserTimeLimit;
        public uint LimitFlags;
        public UIntPtr MinimumWorkingSetSize;
        public UIntPtr MaximumWorkingSetSize;
        public uint ActiveProcessLimit;
        public UIntPtr Affinity;
        public uint PriorityClass;
        public uint SchedulingClass;
    }

    [StructLayout(LayoutKind.Sequential)]
    private struct IO_COUNTERS
    {
        public ulong ReadOperationCount;
        public ulong WriteOperationCount;
        public ulong OtherOperationCount;
        public ulong ReadTransferCount;
        public ulong WriteTransferCount;
        public ulong OtherTransferCount;
    }

    [StructLayout(LayoutKind.Sequential)]
    private struct JOBOBJECT_EXTENDED_LIMIT_INFORMATION
    {
        public JOBOBJECT_BASIC_LIMIT_INFORMATION BasicLimitInformation;
        public IO_COUNTERS IoInfo;
        public UIntPtr ProcessMemoryLimit;
        public UIntPtr JobMemoryLimit;
        public UIntPtr PeakProcessMemoryUsed;
        public UIntPtr PeakJobMemoryUsed;
    }

    [DllImport("kernel32.dll", CharSet = CharSet.Unicode)]
    private static extern IntPtr CreateJobObject(IntPtr securityAttributes, string name);

    [DllImport("kernel32.dll", SetLastError = true)]
    private static extern bool SetInformationJobObject(
        IntPtr job,
        int infoClass,
        ref JOBOBJECT_EXTENDED_LIMIT_INFORMATION info,
        uint infoLength);

    [DllImport("kernel32.dll", SetLastError = true)]
    private static extern bool AssignProcessToJobObject(IntPtr job, IntPtr process);

    private static string Quote(string value)
    {
        if (value.Length > 0 && value.IndexOfAny(new[] { ' ', '\t', '\n', '\v', '"' }) < 0)
            return value;
        var result = new StringBuilder("\"");
        var backslashes = 0;
        foreach (var character in value)
        {
            if (character == '\\')
            {
                backslashes++;
                continue;
            }
            if (character == '"')
                result.Append('\\', backslashes * 2 + 1);
            else
                result.Append('\\', backslashes);
            backslashes = 0;
            result.Append(character);
        }
        result.Append('\\', backslashes * 2);
        result.Append('"');
        return result.ToString();
    }

    private static void Copy(Stream source, Stream destination, bool closeDestination)
    {
        try
        {
            var buffer = new byte[8192];
            int count;
            while ((count = source.Read(buffer, 0, buffer.Length)) > 0)
            {
                destination.Write(buffer, 0, count);
                destination.Flush();
            }
        }
        catch (IOException) { }
        catch (ObjectDisposedException) { }
        finally
        {
            if (closeDestination)
            {
                try { destination.Close(); } catch { }
            }
        }
    }

    public static int Run(string fileName, string[] arguments, string workingDirectory)
    {
        var startInfo = new ProcessStartInfo
        {
            FileName = fileName,
            Arguments = String.Join(" ", Array.ConvertAll(arguments, Quote)),
            UseShellExecute = false,
            CreateNoWindow = true,
            WindowStyle = ProcessWindowStyle.Hidden,
            RedirectStandardInput = true,
            RedirectStandardOutput = true,
            RedirectStandardError = true,
            StandardOutputEncoding = new UTF8Encoding(false),
            StandardErrorEncoding = new UTF8Encoding(false)
        };
        if (!String.IsNullOrEmpty(workingDirectory))
            startInfo.WorkingDirectory = workingDirectory;

        using (var process = new Process { StartInfo = startInfo })
        using (var job = new SafeFileHandle(CreateJobObject(IntPtr.Zero, null), true))
        {
            if (job.IsInvalid)
                throw new InvalidOperationException("CreateJobObject failed: " + Marshal.GetLastWin32Error());
            var limits = new JOBOBJECT_EXTENDED_LIMIT_INFORMATION();
            limits.BasicLimitInformation.LimitFlags = JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE;
            if (!SetInformationJobObject(job.DangerousGetHandle(), 9, ref limits, (uint)Marshal.SizeOf(limits)))
                throw new InvalidOperationException("SetInformationJobObject failed: " + Marshal.GetLastWin32Error());
            if (!process.Start())
                throw new InvalidOperationException("Unable to start hidden child process.");
            if (!AssignProcessToJobObject(job.DangerousGetHandle(), process.Handle))
            {
                try { process.Kill(); } catch { }
                throw new InvalidOperationException("AssignProcessToJobObject failed: " + Marshal.GetLastWin32Error());
            }

            var input = new Thread(() => Copy(Console.OpenStandardInput(), process.StandardInput.BaseStream, true));
            var output = new Thread(() => Copy(process.StandardOutput.BaseStream, Console.OpenStandardOutput(), false));
            var error = new Thread(() => Copy(process.StandardError.BaseStream, Console.OpenStandardError(), false));
            input.IsBackground = true;
            output.IsBackground = true;
            error.IsBackground = true;
            input.Start();
            output.Start();
            error.Start();
            process.WaitForExit();
            output.Join(3000);
            error.Join(3000);
            return process.ExitCode;
        }
    }
}
'''
def local_windows_hidden_command(command: list[str], cwd: str | None = None) -> list[str]:
    if not command:
        raise ValueError("Comando Windows vuoto.")
    arguments = ", ".join(powershell_single_quote(value) for value in command[1:])
    source = base64.b64encode(WINDOWS_HIDDEN_PROXY_CSHARP.encode("utf-8")).decode("ascii")
    source_hash = hashlib.sha256(WINDOWS_HIDDEN_PROXY_CSHARP.encode("utf-8")).hexdigest()[:16]
    lines = [
        "$ErrorActionPreference = 'Stop'",
        "$ProgressPreference = 'SilentlyContinue'",
        "$InformationPreference = 'SilentlyContinue'",
        "$utf8 = [System.Text.UTF8Encoding]::new($false)",
        "[Console]::InputEncoding = $utf8",
        "[Console]::OutputEncoding = $utf8",
        "$OutputEncoding = $utf8",
        f"$source = [Text.Encoding]::UTF8.GetString([Convert]::FromBase64String('{source}'))",
        "$cache = Join-Path $env:LOCALAPPDATA 'CodexQueue'",
        f"$assembly = Join-Path $cache 'HiddenProcessProxy-{source_hash}.dll'",
        f"$mutex = [Threading.Mutex]::new($false, 'Local\\CodexQueueHiddenProxy-{source_hash}')",
        "$locked = $mutex.WaitOne(30000)",
        "if (-not $locked) { throw 'Timeout preparando il proxy Windows nascosto.' }",
        "try {",
        "  if (-not (Test-Path -LiteralPath $assembly)) {",
        "    New-Item -ItemType Directory -Path $cache -Force | Out-Null",
        "    $temporary = $assembly + '.' + $PID + '.tmp.dll'",
        "    try {",
        "      Add-Type -TypeDefinition $source -Language CSharp -OutputAssembly $temporary -OutputType Library | Out-Null",
        "      Move-Item -LiteralPath $temporary -Destination $assembly -Force",
        "    } finally {",
        "      Remove-Item -LiteralPath $temporary -Force -ErrorAction SilentlyContinue",
        "    }",
        "  }",
        "} finally {",
        "  $mutex.ReleaseMutex()",
        "  $mutex.Dispose()",
        "}",
        "Add-Type -Path $assembly | Out-Null",
    ]
    lines.extend(
        [
            (
                f"$code = [HiddenProcessProxy]::Run("
                f"{powershell_single_quote(command[0])}, "
                f"[string[]]@({arguments}), "
                f"{powershell_single_quote(cwd or '')})"
            ),
            "exit $code",
        ]
    )
    return local_powershell_hidden_command("\n".join(lines))


def current_windows_user_home_from_cwd() -> Path | None:
    cwd = Path.cwd().resolve()
    parts = cwd.parts
    for index in range(len(parts) - 2):
        if (
            parts[index] == "/"
            and index + 3 < len(parts)
            and parts[index + 1] == "mnt"
            and len(parts[index + 2]) == 1
            and parts[index + 3].lower() == "users"
            and index + 4 < len(parts)
        ):
            return Path("/mnt") / parts[index + 2] / "Users" / parts[index + 4]
    return None


def resolve_paths(windows_home: str | None = None, state_dir: str | None = None) -> Paths:
    profile = windows_home or os.environ.get("CODEX_QUEUE_WINDOWS_HOME") or os.environ.get("USERPROFILE")
    home = windows_to_local_path(profile) if profile else current_windows_user_home_from_cwd() or Path.home()
    configured_home = os.environ.get("CODEX_HOME") if not windows_home else None
    codex_home = windows_to_local_path(configured_home) if configured_home else home / ".codex"
    configured_state = state_dir or os.environ.get("CODEX_QUEUE_STATE")
    state = windows_to_local_path(configured_state) if configured_state else home / APP_DIR_NAME
    return Paths(home, state, state / QUEUE_FILE_NAME, state / LOG_DIR_NAME, codex_home)


def find_codex_executable(paths: Paths, override: str | None = None) -> Path | None:
    env_override = override or os.environ.get("CODEX_EXE")
    if env_override:
        candidate = windows_to_local_path(env_override)
        if candidate.exists():
            return candidate

    which = shutil.which("codex")

    candidates = [
        paths.windows_home / "AppData" / "Local" / "npm" / "codex.cmd",
        paths.windows_home / "AppData" / "Local" / "npm" / "codex.exe",
        paths.windows_home / "AppData" / "Roaming" / "npm" / "codex.cmd",
        paths.windows_home / "AppData" / "Roaming" / "npm" / "codex.exe",
    ]
    if os.name == "nt" or is_wsl():
        package_root = paths.windows_home / "AppData" / "Local" / "npm" / "node_modules" / "@openai"
        for root in (package_root, paths.windows_home / "AppData" / "Roaming" / "npm" / "node_modules" / "@openai"):
            binaries = sorted(root.glob("codex/node_modules/@openai/codex-win32-*/vendor/*/codex/codex.exe"))
            binaries += sorted(root.glob("codex/node_modules/@openai/codex-win32-*/vendor/*/bin/codex.exe"))
            binaries += sorted(root.glob("codex/vendor/*/codex/codex.exe"))
            for binary in binaries:
                if binary.is_file():
                    return binary
    if which and not is_wsl() and Path(which).suffix.lower() not in {".cmd", ".bat"}:
        return Path(which)
    for candidate in candidates:
        if candidate.exists():
            return candidate
    if which:
        return Path(which)
    return None


def codex_executable_is_windows(codex_exe: Path) -> bool:
    if is_python_cli_script(codex_exe):
        return False
    return codex_exe.suffix.lower() in {".cmd", ".bat", ".exe"} or (is_wsl() and is_windows_path(str(codex_exe)))


def codex_cli_command(codex_exe: Path, arguments: list[str]) -> list[str]:
    if codex_executable_is_windows(codex_exe):
        executable = local_to_windows_path(codex_exe)
        if is_wsl():
            return local_windows_hidden_command([executable, *arguments])
        if codex_exe.suffix.lower() in {".cmd", ".bat"}:
            return ["cmd.exe", "/d", "/c", subprocess.list2cmdline([executable, *arguments])]
        return [executable, *arguments]
    return local_executable_command(codex_exe, arguments)


def run_codex_cli_command(
    codex_exe: Path,
    arguments: list[str],
    timeout: int = 15,
    *,
    codex_home: Path | None = None,
) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        codex_cli_command(codex_exe, arguments),
        text=True,
        encoding="utf-8",
        errors="replace",
        capture_output=True,
        timeout=timeout,
        env=codex_subprocess_env(
            codex_home,
            windows=codex_executable_is_windows(codex_exe),
        ),
        **background_process_kwargs(),
    )


def safe_json_loads(line: str) -> dict[str, Any] | None:
    try:
        value = json.loads(line)
    except json.JSONDecodeError:
        return None
    return value if isinstance(value, dict) else None


def truncate(value: str | None, length: int = 90) -> str:
    if not value:
        return ""
    compact = re.sub(r"\s+", " ", value).strip()
    if len(compact) <= length:
        return compact
    return compact[: length - 1] + "..."


def public_error_message(
    error: BaseException | str,
    fallback: str = "Operazione non riuscita.",
    *,
    timeout_message: str = "Operazione temporaneamente lenta; nuovo tentativo automatico.",
) -> str:
    if isinstance(error, subprocess.TimeoutExpired):
        return timeout_message
    text = str(error or "").strip()
    if not text:
        return fallback
    if "#< CLIXML" in text:
        return fallback
    if re.search(r"(?i)Command\s+['\"]?\[", text) or re.search(r"(?i)-EncodedCommand\b", text):
        return fallback
    text = re.sub(
        r"(?i)(?:Bearer\s+|(?:api[-_ ]?key|token)\s*[:=]\s*)[A-Za-z0-9._~+/=-]{12,}",
        "<credenziale rimossa>",
        text,
    )
    text = re.sub(r"\b[A-Za-z0-9+/]{160,}={0,2}\b", "<dettaglio rimosso>", text)
    return truncate(text, 320) or fallback


def message_preview(value: str | None, length: int = 240) -> str | None:
    preview = truncate(value, length)
    return preview or None


def hash_text(value: str | None) -> str | None:
    if not value:
        return None
    return hashlib.sha256(value.encode("utf-8")).hexdigest()


def short_hash(value: str | None, length: int = 12) -> str | None:
    hashed = hash_text(value)
    return hashed[:length] if hashed else None


def mask_email(value: str | None) -> str | None:
    if not value or "@" not in value:
        return None
    local, domain = value.split("@", 1)
    if not local or not domain:
        return None
    if len(local) <= 2:
        masked_local = f"{local[:1]}***"
    elif len(local) <= 5:
        masked_local = f"{local[:2]}***{local[-1:]}"
    else:
        masked_local = f"{local[:3]}***{local[-2:]}"
    return f"{masked_local}@{domain}"


def account_index_path(paths: Paths) -> Path:
    return paths.state_dir / ACCOUNT_INDEX_FILE_NAME


def load_durable_json_object(path: Path, label: str) -> dict[str, Any] | None:
    """Read protected state, distinguishing absence from corruption."""

    try:
        raw = path.read_text(encoding="utf-8-sig")
    except FileNotFoundError:
        return None
    except (OSError, UnicodeError) as exc:
        raise StateFileError(f"{label} non leggibile ({path}): {exc}") from exc
    try:
        data = json.loads(raw)
    except json.JSONDecodeError as exc:
        raise StateFileError(f"{label} corrotto ({path}): {exc}") from exc
    if not isinstance(data, dict):
        raise StateFileError(f"{label} corrotto ({path}): la radice JSON deve essere un oggetto.")
    return data


def file_mtime_iso(path: Path) -> str | None:
    try:
        return dt.datetime.fromtimestamp(path.stat().st_mtime, tz=UTC).astimezone().replace(microsecond=0).isoformat()
    except OSError:
        return None


def jwt_payload(token: str | None) -> dict[str, Any]:
    if not token or token.count(".") < 2:
        return {}
    try:
        encoded = token.split(".", 2)[1]
        encoded += "=" * (-len(encoded) % 4)
        value = json.loads(base64.urlsafe_b64decode(encoded.encode("ascii")).decode("utf-8"))
    except (ValueError, UnicodeDecodeError, json.JSONDecodeError):
        return {}
    return value if isinstance(value, dict) else {}


def active_codex_account(paths: Paths) -> AccountInfo | None:
    auth_path = paths.codex_home / "auth.json"
    auth = load_json_file(auth_path)
    tokens = auth.get("tokens") if isinstance(auth.get("tokens"), dict) else {}
    account_id = tokens.get("account_id") if isinstance(tokens.get("account_id"), str) else None
    claims = jwt_payload(tokens.get("id_token") if isinstance(tokens.get("id_token"), str) else None)
    email = claims.get("email") if isinstance(claims.get("email"), str) else None
    subject = claims.get("sub") if isinstance(claims.get("sub"), str) else None
    if not any([account_id, email, subject]):
        return None

    # account_id is stable across token refreshes; email is display metadata, not identity.
    identity = account_id or subject or (email.lower() if email else "")
    hashed = hash_text(identity) or "unknown"
    key = f"codex:{hashed}"
    label = mask_email(email) or f"Codex {hashed[:8]}"
    return AccountInfo(
        key=key,
        label=label,
        account_uuid_hash=short_hash(account_id),
        organization_uuid_hash=None,
        email_hash=short_hash(email.lower() if email else None),
        source_changed_at=file_mtime_iso(auth_path),
    )


def load_account_index(paths: Paths) -> dict[str, Any]:
    with account_index_lock(paths):
        data = load_durable_json_object(account_index_path(paths), "Indice account")
        if data is None:
            return {"version": 1, "accounts": {}, "sessions": {}}
        for key in ("accounts", "sessions", "codex_links"):
            if key in data and not isinstance(data[key], dict):
                raise StateFileError(
                    f"Indice account corrotto ({account_index_path(paths)}): '{key}' deve essere un oggetto."
                )
        data.setdefault("version", 1)
        data.setdefault("accounts", {})
        data.setdefault("sessions", {})
        return data


def save_account_index(paths: Paths, index: dict[str, Any]) -> None:
    with account_index_lock(paths):
        path = account_index_path(paths)
        path.parent.mkdir(parents=True, exist_ok=True)
        payload = json.dumps(index, indent=2, ensure_ascii=False) + "\n"
        with tempfile.NamedTemporaryFile("w", encoding="utf-8", dir=path.parent, delete=False) as handle:
            handle.write(payload)
            temp_path = Path(handle.name)
        atomic_replace_with_retry(temp_path, path)


def migrate_account_key(index: dict[str, Any], account: AccountInfo, provider: str) -> None:
    if not account.account_uuid_hash:
        return
    accounts = index.setdefault("accounts", {})
    for old_key, old_data in list(accounts.items()):
        if old_key == account.key or not isinstance(old_data, dict):
            continue
        old_provider = old_data.get("provider")
        if old_provider != provider or old_data.get("account_uuid_hash") != account.account_uuid_hash:
            continue
        current = accounts.get(account.key) if isinstance(accounts.get(account.key), dict) else {}
        accounts[account.key] = {**old_data, **current, "key": account.key}
        del accounts[old_key]
        sessions = index.get("sessions") if isinstance(index.get("sessions"), dict) else {}
        for session in sessions.values():
            if isinstance(session, dict) and session.get("account_key") == old_key:
                session["account_key"] = account.key
        links = index.get("codex_links") if isinstance(index.get("codex_links"), dict) else {}
        for group in links.values():
            threads = group.get("threads") if isinstance(group, dict) and isinstance(group.get("threads"), dict) else {}
            for thread in threads.values():
                if isinstance(thread, dict) and thread.get("account_key") == old_key:
                    thread["account_key"] = account.key


def _register_active_codex_account_unlocked(paths: Paths, index: dict[str, Any] | None = None) -> AccountInfo | None:
    account = active_codex_account(paths)
    if account is None:
        return None
    index = index if index is not None else load_account_index(paths)
    accounts = index.setdefault("accounts", {})
    migrate_account_key(index, account, PROVIDER_CODEX)
    now = now_utc()
    existing = accounts.get(account.key) if isinstance(accounts.get(account.key), dict) else {}
    accounts[account.key] = {
        **existing,
        "key": account.key,
        "provider": PROVIDER_CODEX,
        "label": account.label,
        "account_uuid_hash": account.account_uuid_hash,
        "email_hash": account.email_hash,
        "source_changed_at": account.source_changed_at,
        "first_seen_at": existing.get("first_seen_at") or now,
        "last_seen_at": now,
    }
    save_account_index(paths, index)
    return account


def register_active_codex_account(paths: Paths, index: dict[str, Any] | None = None) -> AccountInfo | None:
    with account_index_lock(paths):
        return _register_active_codex_account_unlocked(paths, index)


def chat_account_session_key(chat: Chat) -> str:
    return f"codex:local:{chat.session_id}"


def chat_recent_for_account(chat: Chat, account: AccountInfo) -> bool:
    changed_at = parse_iso(account.source_changed_at)
    chat_time = parse_iso(chat.last_timestamp)
    if changed_at is None or chat_time is None:
        return False
    return chat_time >= changed_at - dt.timedelta(minutes=5)


def account_public_dict(account: AccountInfo | None) -> dict[str, Any] | None:
    if account is None:
        return None
    return {
        "key": account.key,
        "short_key": account.key[:8],
        "label": account.label,
        "account_uuid_hash": account.account_uuid_hash,
        "organization_uuid_hash": account.organization_uuid_hash,
        "email_hash": account.email_hash,
        "source_changed_at": account.source_changed_at,
    }


def account_index_public(paths: Paths) -> dict[str, Any]:
    index = load_account_index(paths)
    accounts = index.get("accounts") if isinstance(index.get("accounts"), dict) else {}
    account_items = [(key, value) for key, value in accounts.items() if isinstance(value, dict) and value.get("provider") == PROVIDER_CODEX]
    return {
        "accounts": [
            {
                "key": key,
                "short_key": key[:8],
                "label": value.get("label") or f"Account {key[:8]}",
                "provider": PROVIDER_CODEX,
                "first_seen_at": value.get("first_seen_at"),
                "last_seen_at": value.get("last_seen_at"),
                "source_changed_at": value.get("source_changed_at"),
            }
            for key, value in sorted(account_items, key=lambda entry: str(entry[1].get("last_seen_at") or ""), reverse=True)
        ],
        "session_count": len(index.get("sessions", {})) if isinstance(index.get("sessions"), dict) else 0,
    }


def real_model_value(value: Any) -> str | None:
    if not isinstance(value, str) or not value.strip():
        return None
    stripped = value.strip()
    return None if stripped in SYNTHETIC_MODELS else stripped


def chat_sort_key(chat: Chat) -> dt.datetime:
    parsed = parse_iso(chat.last_timestamp)
    if parsed:
        return parsed
    try:
        return dt.datetime.fromtimestamp(chat.jsonl_path.stat().st_mtime, tz=UTC)
    except OSError:
        return dt.datetime.min.replace(tzinfo=UTC)


def load_codex_session_index(codex_home: Path) -> dict[str, dict[str, Any]]:
    index_path = codex_home / "session_index.jsonl"
    sessions: dict[str, dict[str, Any]] = {}
    try:
        handle = index_path.open("r", encoding="utf-8", errors="replace")
    except OSError:
        return sessions
    with handle:
        for position, line in enumerate(handle):
            entry = safe_json_loads(line)
            if not entry or not isinstance(entry.get("id"), str):
                continue
            session_id = entry["id"]
            timestamp = parse_iso(entry.get("updated_at") if isinstance(entry.get("updated_at"), str) else None)
            existing = sessions.get(session_id)
            existing_timestamp = (
                parse_iso(existing.get("updated_at"))
                if isinstance(existing, dict) and isinstance(existing.get("updated_at"), str)
                else None
            )
            if existing is None or timestamp is None or existing_timestamp is None or timestamp >= existing_timestamp:
                sessions[session_id] = {**entry, "_position": position}
    return sessions


def codex_thread_rows(codex_home: Path) -> dict[str, dict[str, Any]]:
    database = codex_home / "state_5.sqlite"
    if not database.exists():
        return {}
    columns = [
        "id",
        "rollout_path",
        "cwd",
        "title",
        "first_user_message",
        "source",
        "thread_source",
        "model",
        "reasoning_effort",
        "sandbox_policy",
        "approval_mode",
        "archived",
        "archived_at",
        "created_at",
        "updated_at",
        "recency_at",
        "created_at_ms",
        "updated_at_ms",
        "recency_at_ms",
    ]
    connection: sqlite3.Connection | None = None
    try:
        connection = sqlite3.connect(f"file:{database.as_posix()}?mode=ro", uri=True, timeout=1)
        connection.execute("PRAGMA query_only=ON")
        connection.row_factory = sqlite3.Row
        available = {row[1] for row in connection.execute("PRAGMA table_info(threads)")}
        selected = [column for column in columns if column in available]
        if "id" not in selected:
            return {}
        rows = connection.execute(f"SELECT {', '.join(selected)} FROM threads").fetchall()
        return {str(row["id"]): dict(row) for row in rows if row["id"]}
    except sqlite3.Error:
        pass
    finally:
        if connection is not None:
            connection.close()

    if not is_wsl() or shutil.which("py.exe") is None:
        return {}
    script = r"""
import json
import pathlib
import sqlite3
import sys

columns = json.loads(sys.argv[2])
database_uri = pathlib.Path(sys.argv[1]).resolve().as_uri() + "?mode=ro"
connection = sqlite3.connect(database_uri, uri=True, timeout=1)
connection.execute("PRAGMA query_only=ON")
connection.row_factory = sqlite3.Row
available = {row[1] for row in connection.execute("PRAGMA table_info(threads)")}
selected = [column for column in columns if column in available]
rows = connection.execute("SELECT " + ", ".join(selected) + " FROM threads").fetchall()
print(json.dumps([dict(row) for row in rows], ensure_ascii=True))
"""
    try:
        command = [
            "py.exe",
            "-3",
            "-c",
            script,
            local_to_windows_path(database),
            json.dumps(columns),
        ]
        result = subprocess.run(
            local_windows_hidden_command(command),
            text=True,
            encoding="utf-8",
            errors="replace",
            capture_output=True,
            timeout=15,
            **background_process_kwargs(),
        )
        values = json.loads(result.stdout) if result.returncode == 0 else []
    except (OSError, subprocess.SubprocessError, json.JSONDecodeError):
        return {}
    return {
        str(row["id"]): row
        for row in values
        if isinstance(row, dict) and isinstance(row.get("id"), str)
    }


def codex_rollout_files(codex_home: Path) -> tuple[dict[str, Path], dict[str, Path]]:
    active: dict[str, Path] = {}
    archived: dict[str, Path] = {}
    session_pattern = re.compile(r"([0-9a-f]{8}-[0-9a-f-]{27})\.jsonl$", re.IGNORECASE)
    for root, destination in [
        (codex_home / "sessions", active),
        (codex_home / "archived_sessions", archived),
    ]:
        if not root.exists():
            continue
        for path in root.glob("**/rollout-*.jsonl"):
            match = session_pattern.search(path.name)
            if match:
                destination[match.group(1).lower()] = path
    return active, archived


def codex_sandbox_mode(value: Any) -> str | None:
    policy = value
    if isinstance(value, str):
        try:
            policy = json.loads(value)
        except json.JSONDecodeError:
            policy = {"type": value}
    mode = policy.get("type") if isinstance(policy, dict) else None
    if mode == "disabled":
        return "danger-full-access"
    return mode if mode in VALID_CODEX_SANDBOX_MODES else None


def codex_cwd_runnable(cwd: str | None, codex_exe: Path | None) -> bool:
    if not cwd or codex_exe is None:
        return False
    if codex_exe.suffix.lower() in {".cmd", ".bat"}:
        return False
    normalized = normalize_windows_path(cwd)
    if is_windows_path(normalized):
        return cwd_accessible(normalized) or windows_path_accessible(normalized)
    if codex_exe.suffix.lower() in {".cmd", ".bat", ".exe"}:
        return False
    return cwd_accessible(normalized)


def codex_timestamp(index_entry: dict[str, Any], row: dict[str, Any]) -> str | None:
    values: list[dt.datetime] = []
    indexed = parse_iso(index_entry.get("updated_at") if isinstance(index_entry.get("updated_at"), str) else None)
    if indexed:
        values.append(indexed)
    for key in ["recency_at_ms", "updated_at_ms"]:
        value = row.get(key)
        if isinstance(value, str) and value.isdecimal():
            value = int(value)
        timestamp = parse_iso(iso_from_epoch_ms(value))
        if timestamp:
            values.append(timestamp)
            break
    for key in ["recency_at", "updated_at", "created_at"]:
        value = row.get(key)
        if isinstance(value, str):
            if value.isdecimal():
                value = int(value)
            else:
                timestamp = parse_iso(value)
                if timestamp:
                    values.append(timestamp)
                    break
        if not isinstance(value, (int, float)):
            continue
        try:
            values.append(dt.datetime.fromtimestamp(value, tz=UTC))
        except (OSError, OverflowError, ValueError):
            pass
        break
    if not values:
        return None
    return max(values).astimezone().replace(microsecond=0).isoformat()


def _codex_app_server_request_unlocked(
    codex_exe: Path,
    method: str,
    params: dict[str, Any],
    timeout: int = 45,
    *,
    codex_home: Path | None = None,
) -> dict[str, Any]:
    command = codex_cli_command(codex_exe, ["app-server", "--listen", "stdio://"])
    process_env = codex_subprocess_env(
        codex_home,
        windows=codex_executable_is_windows(codex_exe),
    )
    process_env["RUST_LOG"] = "warn"
    process_env["RUST_LOG_STYLE"] = "never"
    process = subprocess.Popen(
        command,
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
        encoding="utf-8",
        errors="replace",
        bufsize=1,
        env=process_env,
        **background_process_kwargs(),
    )
    responses: queue_module.Queue[dict[str, Any]] = queue_module.Queue()
    stderr_lines: list[str] = []

    def read_stdout() -> None:
        assert process.stdout is not None
        for line in process.stdout:
            value = safe_json_loads(line)
            if value:
                responses.put(value)

    def read_stderr() -> None:
        assert process.stderr is not None
        for line in process.stderr:
            stderr_lines.append(line.rstrip())
            if len(stderr_lines) > 50:
                del stderr_lines[:-50]

    threading.Thread(target=read_stdout, daemon=True).start()
    threading.Thread(target=read_stderr, daemon=True).start()

    def send(message: dict[str, Any]) -> None:
        if process.stdin is None:
            raise ValueError("stdin di Codex app-server non disponibile.")
        process.stdin.write(json.dumps(message, separators=(",", ":")) + "\n")
        process.stdin.flush()

    def wait_for(request_id: int, deadline: float) -> dict[str, Any]:
        while True:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                detail = truncate(" ".join(stderr_lines), 500) or "timeout"
                raise ValueError(f"Codex app-server non ha risposto a {method}: {detail}")
            try:
                value = responses.get(timeout=remaining)
            except queue_module.Empty as exc:
                detail = truncate(" ".join(stderr_lines), 500) or "timeout"
                raise ValueError(f"Codex app-server non ha risposto a {method}: {detail}") from exc
            if value.get("id") == request_id:
                return value

    deadline = time.monotonic() + timeout
    try:
        send({
            "id": 1,
            "method": "initialize",
            "params": {
                "clientInfo": {"name": "codex-queue", "version": "1"},
                "capabilities": {"experimentalApi": True},
            },
        })
        initialize = wait_for(1, deadline)
        if isinstance(initialize.get("error"), dict):
            raise ValueError(f"Inizializzazione Codex app-server fallita: {initialize['error']}")
        send({"method": "initialized"})
        request_id = 2
        if method == "thread/rollback":
            thread_id = params.get("threadId")
            if not isinstance(thread_id, str) or not thread_id:
                raise ValueError("thread/rollback richiede un threadId valido.")
            send(
                {
                    "id": request_id,
                    "method": "thread/resume",
                    "params": {"threadId": thread_id},
                }
            )
            resumed = wait_for(request_id, deadline)
            resume_error = resumed.get("error")
            if isinstance(resume_error, dict):
                message = (
                    resume_error.get("message")
                    if isinstance(resume_error.get("message"), str)
                    else json.dumps(resume_error)
                )
                raise ValueError(f"Codex thread/resume prima del rollback non riuscito: {message}")
            request_id += 1
        send({"id": request_id, "method": method, "params": params})
        response = wait_for(request_id, deadline)
    finally:
        if process.stdin is not None:
            try:
                process.stdin.close()
            except OSError:
                pass
        try:
            process.wait(timeout=3)
        except subprocess.TimeoutExpired:
            process.terminate()
            try:
                process.wait(timeout=3)
            except subprocess.TimeoutExpired:
                process.kill()
                process.wait(timeout=3)

    error = response.get("error")
    if isinstance(error, dict):
        message = error.get("message") if isinstance(error.get("message"), str) else json.dumps(error)
        raise ValueError(f"Codex {method} non riuscito: {message}")
    value = response.get("result")
    if not isinstance(value, dict):
        raise ValueError(f"Risposta Codex {method} non valida.")
    return value


def codex_app_server_request(
    codex_exe: Path,
    method: str,
    params: dict[str, Any],
    timeout: int = 45,
    *,
    codex_home: Path | None = None,
) -> dict[str, Any]:
    lock_root = codex_home or Path(tempfile.gettempdir()) / "codex-queue"
    lock_state = lock_root / ".codex-queue-app-server"
    with _state_file_lock(_CODEX_APP_SERVER_LOCK, lock_state):
        return _codex_app_server_request_unlocked(
            codex_exe,
            method,
            params,
            timeout,
            codex_home=codex_home,
        )


def codex_thread_turns(
    codex_exe: Path,
    session_id: str,
    *,
    codex_home: Path | None = None,
) -> list[dict[str, Any]]:
    result = codex_app_server_request(
        codex_exe,
        "thread/read",
        {"threadId": session_id, "includeTurns": True},
        codex_home=codex_home,
    )
    thread = result.get("thread") if isinstance(result.get("thread"), dict) else {}
    turns = thread.get("turns") if isinstance(thread.get("turns"), list) else []
    return [turn for turn in turns if isinstance(turn, dict)]


def codex_turn_user_prompt(turn: dict[str, Any]) -> str | None:
    items = turn.get("items") if isinstance(turn.get("items"), list) else []
    for item in items:
        if not isinstance(item, dict) or item.get("type") != "userMessage":
            continue
        content = item.get("content")
        if isinstance(content, str):
            return content
        if not isinstance(content, list):
            return None
        parts: list[str] = []
        for entry in content:
            if not isinstance(entry, dict):
                return None
            if entry.get("type") != "text" or not isinstance(entry.get("text"), str):
                return None
            parts.append(entry["text"])
        return "\n".join(parts) if parts else None
    return None


def codex_turn_has_progress(turn: dict[str, Any]) -> bool:
    progress_types = {
        "agentMessage",
        "commandExecution",
        "fileChange",
        "mcpToolCall",
        "dynamicToolCall",
        "collabAgentToolCall",
        "subAgentActivity",
        "webSearch",
        "imageGeneration",
        "enteredReviewMode",
        "exitedReviewMode",
        "contextCompaction",
    }
    items = turn.get("items") if isinstance(turn.get("items"), list) else []
    for item in items:
        if not isinstance(item, dict):
            continue
        item_type = item.get("type")
        if item_type in progress_types:
            return True
        if item_type == "reasoning" and (item.get("content") or item.get("summary")):
            return True
    return False


def codex_recovery_plan_from_turns(turns: list[dict[str, Any]]) -> CodexRecoveryPlan:
    if turns and turns[-1].get("status") in {"inProgress", "in_progress", "running"}:
        raise ValueError("La task Codex e' ancora in esecuzione; il recupero attende che il turno si fermi.")

    recoverable: list[dict[str, Any]] = []
    for turn in reversed(turns):
        if turn.get("status") not in {"failed", "interrupted"}:
            break
        recoverable.append(turn)
    recoverable.reverse()
    if not recoverable:
        return CodexRecoveryPlan(
            prompt=RECOVERY_PROMPT,
            kind="continue_interrupted",
            rollback_turn_ids=(),
            followup_prompts=(),
            source_turn_ids=(),
        )

    progress_indexes = [index for index, turn in enumerate(recoverable) if codex_turn_has_progress(turn)]
    if progress_indexes:
        progress_index = progress_indexes[-1]
        if progress_index != 0:
            raise ValueError(
                "Codex mostra un turno senza risposta prima di un turno gia' avviato: non modifico la cronologia automaticamente."
            )
        rollback_turns = recoverable[progress_index + 1 :]
        prompts: list[str] = []
        for turn in rollback_turns:
            prompt = codex_turn_user_prompt(turn)
            if not prompt:
                raise ValueError(
                    "Un messaggio Codex fallito contiene allegati o input non testuali e non puo' essere reinviato in sicurezza."
                )
            prompts.append(prompt)
        return CodexRecoveryPlan(
            prompt=RECOVERY_PROMPT,
            kind="continue_interrupted",
            rollback_turn_ids=tuple(
                str(turn.get("id")) for turn in rollback_turns if isinstance(turn.get("id"), str)
            ),
            followup_prompts=tuple(prompts),
            source_turn_ids=tuple(
                str(turn.get("id")) for turn in recoverable if isinstance(turn.get("id"), str)
            ),
        )

    prompts = []
    for turn in recoverable:
        prompt = codex_turn_user_prompt(turn)
        if not prompt:
            raise ValueError(
                "Un messaggio Codex fallito contiene allegati o input non testuali e non puo' essere reinviato in sicurezza."
            )
        prompts.append(prompt)
    rollback_ids = tuple(
        str(turn.get("id")) for turn in recoverable if isinstance(turn.get("id"), str)
    )
    if len(rollback_ids) != len(recoverable):
        raise ValueError("Codex non ha restituito tutti gli ID dei turni falliti; cronologia non modificata.")
    return CodexRecoveryPlan(
        prompt=prompts[0],
        kind="retry_failed_prompt",
        rollback_turn_ids=rollback_ids,
        followup_prompts=tuple(prompts[1:]),
        source_turn_ids=rollback_ids,
    )


def codex_recovery_plan(
    codex_exe: Path,
    session_id: str,
    *,
    codex_home: Path | None = None,
) -> CodexRecoveryPlan:
    return codex_recovery_plan_from_turns(
        codex_thread_turns(codex_exe, session_id, codex_home=codex_home)
    )


def apply_codex_rollback(
    codex_exe: Path,
    session_id: str,
    turn_ids: tuple[str, ...] | list[str],
    *,
    codex_home: Path | None = None,
) -> bool:
    expected = tuple(turn_id for turn_id in turn_ids if isinstance(turn_id, str) and turn_id)
    if not expected:
        return False
    turns = codex_thread_turns(codex_exe, session_id, codex_home=codex_home)
    current_ids = tuple(str(turn.get("id")) for turn in turns if isinstance(turn.get("id"), str))
    if not any(turn_id in current_ids for turn_id in expected):
        return False
    if len(current_ids) < len(expected) or current_ids[-len(expected) :] != expected:
        raise ValueError("La cronologia Codex e' cambiata dopo il piano di recupero; rollback annullato.")
    codex_app_server_request(
        codex_exe,
        "thread/rollback",
        {"threadId": session_id, "numTurns": len(expected)},
        codex_home=codex_home,
    )
    return True


def rollback_latest_failed_codex_prompt(
    codex_exe: Path,
    session_id: str,
    prompt: str,
    *,
    codex_home: Path | None = None,
) -> str:
    turns = codex_thread_turns(codex_exe, session_id, codex_home=codex_home)
    if not turns:
        raise ValueError("La task Codex non contiene il tentativo fallito da sostituire.")
    turn = turns[-1]
    recorded = codex_turn_user_prompt(turn)
    if (
        turn.get("status") not in {"failed", "interrupted"}
        or codex_turn_has_progress(turn)
        or normalize_prompt(recorded) != normalize_prompt(prompt)
    ):
        raise ValueError("L'ultimo turno Codex non coincide con il prompt fallito atteso; non eseguo il rollback.")
    turn_id = turn.get("id")
    if not isinstance(turn_id, str) or not turn_id:
        raise ValueError("L'ultimo turno Codex non ha un ID valido.")
    apply_codex_rollback(codex_exe, session_id, (turn_id,), codex_home=codex_home)
    return turn_id


def codex_local_thread_states(paths: Paths) -> dict[str, str]:
    rows = codex_thread_rows(paths.codex_home)
    active_files, archived_files = codex_rollout_files(paths.codex_home)
    states: dict[str, str] = {}
    for session_id in set(rows) | set(active_files) | set(archived_files):
        row = rows.get(session_id, {})
        archived = bool(row.get("archived"))
        if session_id.lower() in archived_files and session_id.lower() not in active_files:
            archived = True
        states[session_id] = DESKTOP_STATE_ARCHIVED if archived else DESKTOP_STATE_ACTIVE
    return states


def run_codex_lifecycle(
    paths: Paths,
    codex_exe: Path,
    action: str,
    session_id: str,
) -> None:
    if action not in {DESKTOP_STATE_ACTIVE, DESKTOP_STATE_ARCHIVED, DESKTOP_STATE_DELETED}:
        raise ValueError(f"Stato Codex non supportato: {action}")
    arguments = {
        DESKTOP_STATE_ACTIVE: ["unarchive", session_id],
        DESKTOP_STATE_ARCHIVED: ["archive", session_id],
        DESKTOP_STATE_DELETED: ["delete", "--force", session_id],
    }[action]
    result = run_codex_cli_command(
        codex_exe,
        arguments,
        timeout=60,
        codex_home=paths.codex_home,
    )
    if result.returncode != 0:
        detail = truncate(result.stderr or result.stdout, 500) or f"exit {result.returncode}"
        raise ValueError(f"Codex {arguments[0]} non riuscito per {session_id[:8]}: {detail}")
    states = codex_local_thread_states(paths)
    observed = states.get(session_id)
    expected = None if action == DESKTOP_STATE_DELETED else action
    if observed != expected:
        raise ValueError(
            f"Codex {arguments[0]} non verificato per {session_id[:8]}: stato osservato {observed or 'assente'}."
        )


def sync_codex_linked_threads(paths: Paths) -> dict[str, Any]:
    result: dict[str, Any] = {"groups": 0, "updated": 0, "deleted": 0, "pending": 0, "errors": []}
    with account_index_lock(paths):
        index = load_account_index(paths)
        links = index.get("codex_links") if isinstance(index.get("codex_links"), dict) else {}
        if not links:
            return result
        states = codex_local_thread_states(paths)
        tracked_live_threads = any(
            isinstance(thread, dict) and thread.get("last_state") != DESKTOP_STATE_DELETED
            for group in links.values()
            if isinstance(group, dict)
            for thread in (
                group["threads"].values()
                if isinstance(group.get("threads"), dict)
                else []
            )
        )
        if tracked_live_threads and not states:
            result["errors"].append("Store Codex temporaneamente vuoto o non leggibile: sincronizzazione sospesa.")
            return result
        codex_exe = find_codex_executable(paths)
        active_account = active_codex_account(paths)
        changed = False

        for group_id, group in links.items():
            if not isinstance(group, dict):
                continue
            threads = group.get("threads") if isinstance(group.get("threads"), dict) else {}
            if not threads:
                continue
            result["groups"] += 1
            events: list[tuple[int, str]] = []
            for session_id, record in threads.items():
                if not isinstance(record, dict):
                    continue
                current = states.get(session_id)
                previous = record.get("last_state")
                if current is not None:
                    if previous in {DESKTOP_STATE_ACTIVE, DESKTOP_STATE_ARCHIVED} and current != previous:
                        priority = 2 if current == DESKTOP_STATE_ARCHIVED else 1
                        events.append((priority, current))
                    if record.get("missing_scans"):
                        record["missing_scans"] = 0
                        changed = True
                    continue
                if previous == DESKTOP_STATE_DELETED:
                    continue
                missing_scans = int(record.get("missing_scans") or 0) + 1
                record["missing_scans"] = missing_scans
                changed = True
                if missing_scans >= 2:
                    events.append((3, DESKTOP_STATE_DELETED))
                else:
                    result["pending"] += 1

            canonical = group.get("state")
            if canonical not in {DESKTOP_STATE_ACTIVE, DESKTOP_STATE_ARCHIVED, DESKTOP_STATE_DELETED}:
                canonical = next((states.get(session_id) for session_id in threads if states.get(session_id)), DESKTOP_STATE_ACTIVE)
            if events:
                canonical = max(events, key=lambda event: event[0])[1]
            if group.get("state") != canonical:
                group["state"] = canonical
                group["state_changed_at"] = now_utc()
                changed = True

            if codex_exe is not None:
                for session_id, thread_record in threads.items():
                    current = states.get(session_id)
                    needs_action = (
                        canonical == DESKTOP_STATE_DELETED and current is not None
                    ) or (
                        canonical in {DESKTOP_STATE_ACTIVE, DESKTOP_STATE_ARCHIVED}
                        and current is not None
                        and current != canonical
                    )
                    if not needs_action:
                        continue
                    linked_account_key = (
                        thread_record.get("account_key")
                        if isinstance(thread_record, dict) and isinstance(thread_record.get("account_key"), str)
                        else None
                    )
                    if linked_account_key and (
                        active_account is None or linked_account_key != active_account.key
                    ):
                        thread_record["pending_state"] = canonical
                        result["pending"] += 1
                        changed = True
                        continue
                    try:
                        run_codex_lifecycle(paths, codex_exe, canonical, session_id)
                        if isinstance(thread_record, dict):
                            thread_record.pop("pending_state", None)
                        if canonical == DESKTOP_STATE_DELETED:
                            result["deleted"] += 1
                            states.pop(session_id, None)
                        else:
                            result["updated"] += 1
                            states[session_id] = canonical
                    except subprocess.TimeoutExpired:
                        if isinstance(thread_record, dict):
                            thread_record["pending_state"] = canonical
                        result["pending"] += 1
                        changed = True
                    except (OSError, subprocess.SubprocessError, ValueError) as exc:
                        result["errors"].append(
                            public_error_message(exc, "Operazione Codex non riuscita; verra' ritentata.")
                        )

            for session_id, record in threads.items():
                if not isinstance(record, dict):
                    continue
                current = states.get(session_id)
                if current is not None:
                    if record.get("last_state") != current:
                        record["last_state"] = current
                        changed = True
                elif canonical == DESKTOP_STATE_DELETED:
                    # Once deletion is canonical, every absent linked copy is deleted.
                    # This includes copies removed by the propagation command itself,
                    # which did not accumulate their own missing-scan counter.
                    if record.get("last_state") != DESKTOP_STATE_DELETED or record.get("missing_scans"):
                        record["last_state"] = DESKTOP_STATE_DELETED
                        record["missing_scans"] = 0
                        changed = True
            group["last_error"] = result["errors"][-1] if result["errors"] else None
            links[group_id] = group

        if changed:
            index["codex_links"] = links
            save_account_index(paths, index)
    return result


CODEX_COMPACT_USER_MESSAGE_MARKERS = (
    b'"type":"event_msg","payload":{"type":"user_message"',
    b'"type":"response_item","payload":{"type":"message","role":"user"',
)
CODEX_SPACED_USER_MESSAGE_MARKERS = (
    b'"type": "event_msg", "payload": {"type": "user_message"',
    b'"type": "response_item", "payload": {"type": "message", "role": "user"',
)
MAX_CODEX_PREVIEW_LINE_BYTES = 4 * 1024 * 1024
def codex_user_message_from_object(obj: dict[str, Any]) -> str | None:
    payload = obj.get("payload") if isinstance(obj.get("payload"), dict) else {}
    if obj.get("type") == "event_msg" and payload.get("type") == "user_message":
        message = payload.get("message") if isinstance(payload.get("message"), str) else None
        preview = message_preview(message)
        if preview:
            return preview
        if payload.get("images") or payload.get("local_images"):
            return "[Immagine allegata]"
        return None

    if obj.get("type") != "response_item" or payload.get("type") != "message" or payload.get("role") != "user":
        return None
    content = payload.get("content") if isinstance(payload.get("content"), list) else []
    parts = [
        str(entry["text"])
        for entry in content
        if isinstance(entry, dict)
        and entry.get("type") in {"input_text", "text"}
        and isinstance(entry.get("text"), str)
    ]
    preview = message_preview("\n".join(parts))
    if preview:
        return preview
    if any(isinstance(entry, dict) and entry.get("type") in {"input_image", "image"} for entry in content):
        return "[Immagine allegata]"
    return None


@functools.lru_cache(maxsize=2048)
def _latest_codex_user_message_cached(path_text: str, size: int, modified_ns: int) -> str | None:
    del size, modified_ns
    path = Path(path_text)
    try:
        with path.open("rb") as handle, mmap.mmap(handle.fileno(), 0, access=mmap.ACCESS_READ) as mapped:
            sample = mapped[: min(len(mapped), 64 * 1024)]
            markers = (
                CODEX_COMPACT_USER_MESSAGE_MARKERS
                if b'"type":"' in sample
                else CODEX_SPACED_USER_MESSAGE_MARKERS
            )
            cursor = len(mapped)
            while cursor > 0:
                marker_position = max(mapped.rfind(marker, 0, cursor) for marker in markers)
                if marker_position < 0:
                    return None
                line_start = mapped.rfind(b"\n", 0, marker_position) + 1
                line_end = mapped.find(b"\n", marker_position)
                if line_end < 0:
                    line_end = len(mapped)
                if line_end - line_start <= MAX_CODEX_PREVIEW_LINE_BYTES:
                    obj = safe_json_loads(mapped[line_start:line_end].decode("utf-8", errors="replace"))
                    if obj:
                        preview = codex_user_message_from_object(obj)
                        if preview:
                            return preview
                cursor = line_start
    except (OSError, ValueError):
        return None
    return None


def latest_codex_user_message(path: Path | None) -> str | None:
    if path is None:
        return None
    try:
        stat = path.stat()
    except OSError:
        return None
    if stat.st_size <= 0:
        return None
    return _latest_codex_user_message_cached(str(path), stat.st_size, stat.st_mtime_ns)


def discover_codex_app_sessions(paths: Paths, codex_exe: Path | None = None) -> list[Chat]:
    index = load_codex_session_index(paths.codex_home)
    rows = codex_thread_rows(paths.codex_home)
    active_files, archived_files = codex_rollout_files(paths.codex_home)
    session_ids = set(index) | set(rows) | set(active_files) | set(archived_files)
    if not session_ids:
        return []
    codex_exe = codex_exe or find_codex_executable(paths)
    authenticated = active_codex_account(paths) is not None
    chats: list[Chat] = []

    for session_id in session_ids:
        index_entry = index.get(session_id, {})
        row = rows.get(session_id, {})
        if not row and session_id.lower() not in active_files and session_id.lower() not in archived_files:
            # session_index.jsonl is append-only: an index-only entry is a deleted local ghost.
            continue
        thread_source = row.get("thread_source")
        raw_source = row.get("source")
        source_text = " ".join(
            value for value in [thread_source, raw_source] if isinstance(value, str)
        ).casefold()
        if session_id not in index and "subagent" in source_text:
            continue
        raw_rollout = row.get("rollout_path") if isinstance(row.get("rollout_path"), str) else None
        rollout = windows_to_local_path(raw_rollout) if raw_rollout else None
        archived = bool(row.get("archived"))
        if rollout is None or not rollout.exists():
            rollout = active_files.get(session_id.lower())
            if rollout is None:
                rollout = archived_files.get(session_id.lower())
                archived = rollout is not None

        raw_cwd = row.get("cwd") if isinstance(row.get("cwd"), str) else None
        cwd = normalize_windows_path(raw_cwd) if raw_cwd else None
        title = index_entry.get("thread_name") if isinstance(index_entry.get("thread_name"), str) else None
        if not title and isinstance(row.get("title"), str):
            title = row["title"]
        first_prompt = row.get("first_user_message") if isinstance(row.get("first_user_message"), str) else None
        display_title = truncate(title, 100) or truncate(first_prompt, 100) or "Codex task"
        sandbox_mode = codex_sandbox_mode(row.get("sandbox_policy"))
        approval = row.get("approval_mode") if isinstance(row.get("approval_mode"), str) else None
        can_queue = bool(
            not archived
            and authenticated
            and rollout is not None
            and rollout.exists()
            and codex_cwd_runnable(cwd, codex_exe)
        )
        chats.append(
            Chat(
                session_id=session_id,
                title=display_title,
                cwd=cwd,
                permission_mode=sandbox_mode,
                model=real_model_value(row.get("model")),
                jsonl_path=rollout or Path(session_id),
                last_timestamp=codex_timestamp(index_entry, row),
                message_count=-1,
                last_prompt=first_prompt,
                last_user_message=None,
                effort_level=row.get("reasoning_effort") if isinstance(row.get("reasoning_effort"), str) else None,
                source="Codex App" if not archived else "Codex App (archiviata)",
                source_key="codex_app" if not archived else "codex_app_archived",
                can_queue=can_queue,
                provider=PROVIDER_CODEX,
                sandbox_mode=sandbox_mode,
                approval_policy=approval if approval in VALID_CODEX_APPROVAL_POLICIES else None,
                archived=archived,
            )
        )
    return sorted(chats, key=chat_sort_key, reverse=True)


def latest_user_message_for_chat(chat: Chat) -> str | None:
    return chat.last_user_message or latest_codex_user_message(chat.jsonl_path)


def transfer_codex_chat_to_active_account(paths: Paths, chat: Chat) -> dict[str, Any]:
    if chat.provider != PROVIDER_CODEX:
        raise ValueError("La task selezionata non appartiene a Codex.")
    active = active_codex_account(paths)
    if active is None:
        raise ValueError("Account ChatGPT/Codex attivo non rilevato.")
    if chat.account_key == active.key:
        return {
            "status": "already_active",
            "session_id": chat.session_id,
            "title": chat.title,
            "active_account": active.label,
            "destination": str(chat.jsonl_path),
        }
    codex_exe = find_codex_executable(paths)
    if codex_exe is None:
        raise ValueError("CLI Codex non trovato: non posso creare una copia supportata della task.")

    with account_index_lock(paths):
        index = load_account_index(paths)
        register_active_codex_account(paths, index)
        links = index.setdefault("codex_links", {})
        group_id = next(
            (
                candidate
                for candidate, group in links.items()
                if isinstance(group, dict)
                and isinstance(group.get("threads"), dict)
                and chat.session_id in group["threads"]
            ),
            None,
        )
        group = links.get(group_id) if group_id and isinstance(links.get(group_id), dict) else None
        if group is not None:
            threads = group.get("threads") if isinstance(group.get("threads"), dict) else {}
            local_states = codex_local_thread_states(paths)
            for linked_id, linked in threads.items():
                if (
                    isinstance(linked, dict)
                    and linked.get("account_key") == active.key
                    and linked_id in local_states
                ):
                    return {
                        "status": "already_copied",
                        "session_id": linked_id,
                        "source_session_id": chat.session_id,
                        "title": chat.title,
                        "active_account": active.label,
                        "destination": str(codex_thread_rows(paths.codex_home).get(linked_id, {}).get("rollout_path") or linked_id),
                    }

        fork = codex_app_server_request(
            codex_exe,
            "thread/fork",
            {"threadId": chat.session_id, "excludeTurns": True},
            codex_home=paths.codex_home,
        )
        thread = fork.get("thread") if isinstance(fork.get("thread"), dict) else {}
        destination_session_id = thread.get("id") if isinstance(thread.get("id"), str) else None
        if not destination_session_id or destination_session_id == chat.session_id:
            raise ValueError("Codex non ha restituito un nuovo ID per la copia della task.")
        states: dict[str, str] = {}
        for _ in range(20):
            states = codex_local_thread_states(paths)
            if destination_session_id in states:
                break
            time.sleep(0.1)
        if destination_session_id not in states:
            raise ValueError("La copia Codex non risulta nello store locale dopo il fork.")

        sessions = index.setdefault("sessions", {})
        now = now_utc()
        source_key = chat_account_session_key(chat)
        source_previous = sessions.get(source_key) if isinstance(sessions.get(source_key), dict) else {}
        sessions[source_key] = {
            **source_previous,
            "account_key": chat.account_key or source_previous.get("account_key"),
            "label": chat.account_label or source_previous.get("label"),
            "provider": PROVIDER_CODEX,
            "session_id": chat.session_id,
            "source": chat.source,
            "title": chat.title,
            "cwd": chat.cwd,
            "first_seen_at": source_previous.get("first_seen_at") or now,
            "last_seen_at": now,
        }
        destination_chat = dataclasses.replace(
            chat,
            session_id=destination_session_id,
            archived=states[destination_session_id] == DESKTOP_STATE_ARCHIVED,
        )
        destination_key = chat_account_session_key(destination_chat)
        sessions[destination_key] = {
            "account_key": active.key,
            "label": active.label,
            "provider": PROVIDER_CODEX,
            "session_id": destination_session_id,
            "source": "Codex App (copia account)",
            "title": chat.title,
            "cwd": chat.cwd,
            "first_seen_at": now,
            "last_seen_at": now,
            "forked_from": chat.session_id,
        }

        if group is None:
            group_id = str(uuid.uuid4())
            group = {
                "provider": PROVIDER_CODEX,
                "source_session_id": chat.session_id,
                "created_at": now,
                "state": states.get(chat.session_id, DESKTOP_STATE_ARCHIVED if chat.archived else DESKTOP_STATE_ACTIVE),
                "threads": {},
            }
        threads = group.setdefault("threads", {})
        threads[chat.session_id] = {
            **(threads.get(chat.session_id) if isinstance(threads.get(chat.session_id), dict) else {}),
            "account_key": chat.account_key or source_previous.get("account_key"),
            "last_state": states.get(chat.session_id, DESKTOP_STATE_ARCHIVED if chat.archived else DESKTOP_STATE_ACTIVE),
            "missing_scans": 0,
        }
        threads[destination_session_id] = {
            "account_key": active.key,
            "last_state": states[destination_session_id],
            "missing_scans": 0,
            "forked_from": chat.session_id,
        }
        group["threads"] = threads
        links[str(group_id)] = group
        index["codex_links"] = links
        save_account_index(paths, index)

        row = codex_thread_rows(paths.codex_home).get(destination_session_id, {})
        return {
            "status": "forked",
            "session_id": destination_session_id,
            "source_session_id": chat.session_id,
            "title": chat.title,
            "active_account": active.label,
            "destination": str(row.get("rollout_path") or destination_session_id),
            "archived": states[destination_session_id] == DESKTOP_STATE_ARCHIVED,
        }


def merged_chat_account_copies(*chats: Chat) -> tuple[str, ...]:
    labels: list[str] = []
    ordered = [chat for chat in chats if chat.account_status == "active"] + list(chats)
    for chat in ordered:
        candidates = ([chat.account_label] if chat.account_label else []) + list(chat.account_copies)
        for label in candidates:
            if label and label not in labels:
                labels.append(label)
    return tuple(labels)


def merge_codex_linked_chats(paths: Paths, chats: list[Chat]) -> list[Chat]:
    index = load_account_index(paths)
    links = index.get("codex_links") if isinstance(index.get("codex_links"), dict) else {}
    if not links:
        return sorted(chats, key=chat_sort_key, reverse=True)

    by_session = {chat.session_id: chat for chat in chats}
    consumed: set[str] = set()
    merged: list[Chat] = []
    for group_id, group in links.items():
        if not isinstance(group, dict):
            continue
        threads = group.get("threads") if isinstance(group.get("threads"), dict) else {}
        linked_ids = tuple(
            session_id
            for session_id in threads
            if isinstance(session_id, str) and session_id
        )
        if group.get("state") == DESKTOP_STATE_DELETED:
            consumed.update(linked_ids)
            continue
        linked_chats = [by_session[session_id] for session_id in linked_ids if session_id in by_session]
        if not linked_chats:
            continue

        active = [chat for chat in linked_chats if chat.account_status == "active"]
        usable = [chat for chat in active if chat.can_queue and not chat.archived]
        preferred = max(usable or active or linked_chats, key=chat_sort_key)
        newest = max(linked_chats, key=chat_sort_key)
        aliases: list[str] = []
        for session_id in linked_ids:
            if session_id != preferred.session_id and session_id not in aliases:
                aliases.append(session_id)
        for linked_chat in linked_chats:
            for alias in linked_chat.session_aliases:
                if alias != preferred.session_id and alias not in aliases:
                    aliases.append(alias)
        logical_session_id = group.get("source_session_id")
        if not isinstance(logical_session_id, str) or not logical_session_id:
            logical_session_id = str(group_id)
        last_message_chat = next(
            (
                candidate
                for candidate in sorted(linked_chats, key=chat_sort_key, reverse=True)
                if candidate.last_user_message or candidate.last_prompt
            ),
            newest,
        )
        merged.append(
            dataclasses.replace(
                preferred,
                title=newest.title or preferred.title,
                last_timestamp=newest.last_timestamp or preferred.last_timestamp,
                message_count=max(chat.message_count for chat in linked_chats),
                last_prompt=last_message_chat.last_prompt,
                last_user_message=last_message_chat.last_user_message,
                account_copies=merged_chat_account_copies(*linked_chats),
                logical_session_id=logical_session_id,
                session_aliases=tuple(aliases),
            )
        )
        consumed.update(linked_ids)

    merged.extend(chat for chat in chats if chat.session_id not in consumed)
    return sorted(merged, key=chat_sort_key, reverse=True)


def _annotate_codex_chats_with_accounts_unlocked(paths: Paths, chats: list[Chat]) -> list[Chat]:
    index = load_account_index(paths)
    active = register_active_codex_account(paths, index)
    sessions = index.setdefault("sessions", {})
    accounts = index.setdefault("accounts", {})
    changed = False
    annotated: list[Chat] = []

    for chat in chats:
        session_key = chat_account_session_key(chat)
        session_record = sessions.get(session_key) if isinstance(sessions.get(session_key), dict) else {}
        account_key = session_record.get("account_key") if isinstance(session_record.get("account_key"), str) else None

        if account_key is None and active is not None and chat_recent_for_account(chat, active):
            account_key = active.key
            session_record = {
                "account_key": active.key,
                "label": active.label,
                "provider": PROVIDER_CODEX,
                "session_id": chat.session_id,
                "source": chat.source,
                "title": chat.title,
                "cwd": chat.cwd,
                "first_seen_at": now_utc(),
                "last_seen_at": now_utc(),
            }
            sessions[session_key] = session_record
            changed = True
        elif account_key is not None:
            session_record["last_seen_at"] = now_utc()
            sessions[session_key] = session_record
            changed = True

        account_label = None
        account_status = "unknown"
        if account_key:
            account_data = accounts.get(account_key) if isinstance(accounts.get(account_key), dict) else {}
            account_label = (
                session_record.get("label")
                if isinstance(session_record.get("label"), str)
                else account_data.get("label") if isinstance(account_data.get("label"), str) else f"Codex {account_key[-8:]}"
            )
            if active is None:
                account_status = "known"
            elif account_key == active.key:
                account_status = "active"
            else:
                account_status = "other"

        annotated.append(
            dataclasses.replace(
                chat,
                can_queue=chat.can_queue and account_status != "other",
                account_key=account_key,
                account_label=account_label,
                account_status=account_status,
            )
        )

    if changed:
        save_account_index(paths, index)
    return annotated


def annotate_codex_chats_with_accounts(paths: Paths, chats: list[Chat]) -> list[Chat]:
    with account_index_lock(paths):
        return _annotate_codex_chats_with_accounts_unlocked(paths, chats)


def discover_agent_chats(paths: Paths, codex_exe: Path | None = None) -> list[Chat]:
    return sorted(
        merge_codex_linked_chats(paths, annotate_codex_chats_with_accounts(
            paths, discover_codex_app_sessions(paths, codex_exe),
        )),
        key=chat_sort_key,
        reverse=True,
    )


def _remember_chat_account_unlocked(paths: Paths, chat: Chat) -> Chat:
    if chat.account_key:
        return chat
    active = active_codex_account(paths)
    if active is None:
        return chat
    index = load_account_index(paths)
    register_active_codex_account(paths, index)
    sessions = index.setdefault("sessions", {})
    sessions[chat_account_session_key(chat)] = {
        "account_key": active.key,
        "label": active.label,
        "provider": chat.provider,
        "session_id": chat.session_id,
        "source": chat.source,
        "title": chat.title,
        "cwd": chat.cwd,
        "first_seen_at": sessions.get(chat_account_session_key(chat), {}).get("first_seen_at", now_utc())
        if isinstance(sessions.get(chat_account_session_key(chat)), dict)
        else now_utc(),
        "last_seen_at": now_utc(),
    }
    save_account_index(paths, index)
    return dataclasses.replace(chat, account_key=active.key, account_label=active.label, account_status="active")


def remember_chat_account(paths: Paths, chat: Chat) -> Chat:
    with account_index_lock(paths):
        return _remember_chat_account_unlocked(paths, chat)


def account_mismatch_message(
    expected_key: str | None,
    expected_label: str | None,
    active: AccountInfo | None,
    provider_label: str = "Codex",
) -> str | None:
    if not expected_key:
        return None
    if active is None:
        return f"Account {provider_label} attivo non rilevato: non invio per non usare una sessione con credenziali sbagliate."
    if expected_key != active.key:
        expected = expected_label or f"Account {expected_key[:8]}"
        return f"Chat associata a {expected}; account attivo: {active.label}. Cambia account {provider_label} o riassocia la chat prima di inviare."
    return None


def account_mismatch_for_chat(paths: Paths, chat: Chat) -> str | None:
    active = active_codex_account(paths)
    if active is None:
        return "Accedi a Codex con un account ChatGPT."
    return account_mismatch_message(chat.account_key, chat.account_label, active)


def account_mismatch_for_item(paths: Paths, item: dict[str, Any]) -> str | None:
    active = active_codex_account(paths)
    if active is None:
        return "Accedi a Codex con un account ChatGPT."
    expected = item.get("account_key")
    if not isinstance(expected, str) or not expected:
        return "Task senza account associato. Aggiungila di nuovo alla coda."
    return account_mismatch_message(expected, item.get("account_label"), active)


def execution_block_reason(paths: Paths, chat: Chat, item: dict[str, Any]) -> str | None:
    return (
        account_mismatch_for_item(paths, item)
        or account_mismatch_for_chat(paths, chat)
        or (None if chat.can_queue else "La task non e' utilizzabile. Verifica archivio e cartella di lavoro.")
    )


def load_json_file(path: Path) -> dict[str, Any]:
    try:
        data = json.loads(path.read_text(encoding="utf-8-sig"))
    except (OSError, json.JSONDecodeError):
        return {}
    return data if isinstance(data, dict) else {}


def parents_for_settings(cwd: str | None) -> list[Path]:
    if not cwd:
        return []
    local = windows_to_local_path(cwd)
    if not local.is_absolute():
        local = Path.cwd() / local
    parents = [local]
    parents.extend(local.parents)
    result: list[Path] = []
    for parent in parents:
        result.append(parent)
        raw = str(parent)
        if os.name != "nt" and re.fullmatch(r"/mnt/[a-zA-Z]", raw):
            break
        if os.name == "nt" and parent.parent == parent:
            break
        if raw in {"/", ""}:
            break
    return result


def candidate_codex_settings_files(paths: Paths, cwd: str | None) -> list[Path]:
    candidates = [paths.codex_home / "config.toml", paths.codex_home / "AGENTS.md"]
    for parent in parents_for_settings(cwd):
        candidates.extend([parent / ".codex" / "config.toml", parent / "AGENTS.md"])
    return unique_paths(candidates)


def sha256_file(path: Path) -> str | None:
    if not path.exists() or not path.is_file():
        return None
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(65536), b""):
            digest.update(chunk)
    return digest.hexdigest()


def compare_fingerprints(saved: dict[str, Any], current: dict[str, Any]) -> list[str]:
    diffs: list[str] = []
    saved_provider = saved.get("provider")
    current_provider = current.get("provider")
    if saved_provider != current_provider:
        diffs.append(f"provider diverso: {saved_provider} -> {current_provider}")
    if saved.get("session_id") != current.get("session_id"):
        diffs.append("session_id diverso")
    if saved.get("cwd") != current.get("cwd"):
        diffs.append(f"cwd diverso: {saved.get('cwd')} -> {current.get('cwd')}")
    saved_account = saved.get("account") if isinstance(saved.get("account"), dict) else {}
    current_account = current.get("account") if isinstance(current.get("account"), dict) else {}
    if saved.get("physical_session_id") != current.get("physical_session_id"):
        diffs.append("Copia della task diversa")
    if saved_account.get("key") and current_account.get("key") and saved_account.get("key") != current_account.get("key"):
        diffs.append("account diverso")
    if saved.get("effective") != current.get("effective"):
        diffs.append("impostazioni effettive diverse")

    saved_files = {entry["path"]: entry for entry in saved.get("files", []) if "path" in entry}
    current_files = {entry["path"]: entry for entry in current.get("files", []) if "path" in entry}
    for path, before in saved_files.items():
        after = current_files.get(path)
        if after is None:
            diffs.append(f"file impostazioni non piu' tracciato: {path}")
            continue
        if before.get("exists") != after.get("exists"):
            diffs.append(f"presenza file cambiata: {path}")
        elif before.get("sha256") != after.get("sha256"):
            diffs.append(f"contenuto file cambiato: {path}")
    for path in sorted(set(current_files) - set(saved_files)):
        entry = current_files[path]
        if entry.get("exists"):
            diffs.append(f"nuovo file impostazioni rilevato: {path}")
    return diffs


def powershell_single_quote(value: str) -> str:
    return "'" + value.replace("'", "''") + "'"


def codex_subprocess_env(
    codex_home: Path | None = None,
    *,
    windows: bool = False,
) -> dict[str, str]:
    env = os.environ.copy()
    for name in CODEX_EXTERNAL_AUTH_ENV_VARS:
        env.pop(name, None)
    if codex_home is not None:
        env["CODEX_HOME"] = local_to_windows_path(codex_home) if windows else str(codex_home)
    return env


def ensure_auto_continue_activation_id(auto_continue: dict[str, Any]) -> str:
    value = auto_continue.get("activation_id")
    if isinstance(value, str) and value:
        return value
    session_id = str(auto_continue.get("session_id") or "")
    created_at = str(auto_continue.get("created_at") or "")
    value = (
        str(uuid.uuid5(uuid.NAMESPACE_URL, f"codex-queue:auto:{session_id}:{created_at}"))
        if session_id or created_at
        else str(uuid.uuid4())
    )
    auto_continue["activation_id"] = value
    return value


def auto_continue_cancel_marker(queue_file: Path, auto_continue: dict[str, Any]) -> Path | None:
    value = ensure_auto_continue_activation_id(auto_continue)
    digest = hashlib.sha256(value.encode("utf-8")).hexdigest()
    return queue_file.parent / AUTO_CONTINUE_CANCEL_DIR_NAME / f"{digest}.cancelled"


def auto_continue_is_cancelled(queue_file: Path, auto_continue: dict[str, Any]) -> bool:
    marker = auto_continue_cancel_marker(queue_file, auto_continue)
    return marker is not None and marker.is_file()


def mark_auto_continue_cancelled(queue_file: Path, auto_continue: dict[str, Any]) -> None:
    ensure_auto_continue_activation_id(auto_continue)
    marker = auto_continue_cancel_marker(queue_file, auto_continue)
    if marker is None:
        return
    marker.parent.mkdir(parents=True, exist_ok=True)
    try:
        with marker.open("x", encoding="utf-8") as handle:
            handle.write(now_utc() + "\n")
    except FileExistsError:
        pass


def auto_continue_revision(auto_continue: dict[str, Any]) -> float:
    for key in ("updated_at", "created_at"):
        value = auto_continue.get(key)
        parsed = parse_iso(value if isinstance(value, str) else None)
        if parsed is not None:
            return parsed.timestamp()
    return 0.0


def compare_auto_continue_states(left: dict[str, Any], right: dict[str, Any]) -> int:
    left_activation = ensure_auto_continue_activation_id(left)
    right_activation = ensure_auto_continue_activation_id(right)
    if left_activation != right_activation:
        left_created = parse_iso(left.get("created_at"))
        right_created = parse_iso(right.get("created_at"))
        if left_created is not None and right_created is not None and left_created != right_created:
            return 1 if left_created > right_created else -1
        if left_created is not None and right_created is None:
            return 1
        if left_created is None and right_created is not None:
            return -1

    left_revision = auto_continue_revision(left)
    right_revision = auto_continue_revision(right)
    if left_revision == right_revision:
        return 0
    return 1 if left_revision > right_revision else -1


def auto_continue_state_key(auto_continue: dict[str, Any]) -> str:
    session_id = str(auto_continue.get("session_id") or "")
    if session_id:
        return f"session:{session_id}"
    return f"activation:{ensure_auto_continue_activation_id(auto_continue)}"


def auto_continue_states(data: dict[str, Any]) -> list[dict[str, Any]]:
    raw_states = data.get("auto_continues")
    candidates = [state for state in raw_states if isinstance(state, dict)] if isinstance(raw_states, list) else []
    legacy = data.get("auto_continue")
    if isinstance(legacy, dict):
        candidates.append(legacy)

    states: list[dict[str, Any]] = []
    positions: dict[str, int] = {}
    for state in candidates:
        ensure_auto_continue_activation_id(state)
        key = auto_continue_state_key(state)
        position = positions.get(key)
        if position is None:
            positions[key] = len(states)
            states.append(state)
            continue
        if compare_auto_continue_states(state, states[position]) > 0:
            states[position] = state

    data["auto_continues"] = states
    sync_auto_continue_legacy(data)
    return states


def auto_continue_schedule_key(auto_continue: dict[str, Any]) -> tuple[int, float, float, str]:
    now = dt.datetime.now(UTC)
    not_before = parse_iso(auto_continue.get("not_before"))
    ready = not_before is None or not_before <= now
    last_check = parse_iso(auto_continue.get("last_check_at"))
    created = parse_iso(auto_continue.get("created_at"))
    return (
        0 if ready else 1,
        (last_check or created).timestamp() if ready and (last_check or created) else (not_before.timestamp() if not_before else 0.0),
        created.timestamp() if created else 0.0,
        str(auto_continue.get("session_id") or ""),
    )


def sync_auto_continue_legacy(data: dict[str, Any]) -> dict[str, Any] | None:
    raw_states = data.get("auto_continues")
    states = [state for state in raw_states if isinstance(state, dict)] if isinstance(raw_states, list) else []
    active = [state for state in states if state.get("enabled")]
    if active:
        primary = min(active, key=auto_continue_schedule_key)
    elif states:
        primary = max(states, key=auto_continue_revision)
    else:
        primary = None
    data["auto_continue"] = primary
    return primary


def find_auto_continue_state(data: dict[str, Any], session_id: str) -> dict[str, Any] | None:
    return next(
        (state for state in auto_continue_states(data) if state.get("session_id") == session_id),
        None,
    )


def set_auto_continue_state(data: dict[str, Any], state: dict[str, Any]) -> None:
    states = auto_continue_states(data)
    key = auto_continue_state_key(state)
    for index, current in enumerate(states):
        if auto_continue_state_key(current) == key:
            states[index] = state
            break
    else:
        states.append(state)
    data["auto_continues"] = states
    sync_auto_continue_legacy(data)


def apply_auto_continue_cancellation(queue_file: Path, data: dict[str, Any]) -> None:
    for auto_continue in auto_continue_states(data):
        if not auto_continue_is_cancelled(queue_file, auto_continue):
            continue
        auto_continue["enabled"] = False
        auto_continue["status"] = "disabled"
        auto_continue.setdefault("disabled_at", now_utc())
        auto_continue["sending_started_at"] = None
        auto_continue["next_check_in_seconds"] = None
    sync_auto_continue_legacy(data)


def merge_auto_continue_collections(data: dict[str, Any], existing: dict[str, Any]) -> None:
    incoming_states = list(auto_continue_states(data))
    merged = list(auto_continue_states(existing))
    positions = {auto_continue_state_key(state): index for index, state in enumerate(merged)}
    for state in incoming_states:
        key = auto_continue_state_key(state)
        position = positions.get(key)
        if position is None:
            positions[key] = len(merged)
            merged.append(state)
            continue
        if compare_auto_continue_states(state, merged[position]) >= 0:
            merged[position] = state
    data["auto_continues"] = merged
    sync_auto_continue_legacy(data)


@contextlib.contextmanager
def queue_write_lock(queue_file: Path, timeout: float = 10.0):
    lock_dir = queue_file.parent / f".{queue_file.name}.lock"
    deadline = time.monotonic() + timeout
    acquired = False
    while not acquired:
        try:
            lock_dir.mkdir()
            acquired = True
        except FileExistsError:
            try:
                stale = time.time() - lock_dir.stat().st_mtime > 120
            except OSError:
                stale = False
            if stale:
                with contextlib.suppress(OSError):
                    lock_dir.rmdir()
                continue
            if time.monotonic() >= deadline:
                raise TimeoutError(f"Timeout acquisendo il lock della coda: {lock_dir}")
            time.sleep(0.02)
    try:
        yield
    finally:
        with contextlib.suppress(OSError):
            lock_dir.rmdir()


class LoadedQueue(dict):
    """Track changes relative to the snapshot read by a caller."""

    original: dict[str, Any]


def load_queue(queue_file: Path) -> LoadedQueue:
    data = LoadedQueue(load_durable_json_object(queue_file, "Coda") or {})
    if not isinstance(data.get("items"), list):
        data["items"] = []
    data["items"] = [
        item for item in data["items"]
        if isinstance(item, dict) and item.get("provider") == PROVIDER_CODEX and isinstance(item.get("id"), str)
    ]
    recovery = data.get("recovery")
    if not isinstance(recovery, dict) or recovery.get("provider") != PROVIDER_CODEX:
        data["recovery"] = None
    data["auto_continues"] = [
        state for state in auto_continue_states(data) if state.get("provider") == PROVIDER_CODEX
    ]
    data["auto_continue"] = None
    data["version"] = QUEUE_VERSION
    auto_continue_states(data)
    apply_auto_continue_cancellation(queue_file, data)
    data.original = copy.deepcopy(dict(data))
    return data


def save_queue(queue_file: Path, data: dict[str, Any], *, merge_auto_continues: bool = True) -> None:
    queue_file.parent.mkdir(parents=True, exist_ok=True)
    with queue_write_lock(queue_file):
        stored = load_queue(queue_file)
        if isinstance(data, LoadedQueue):
            before = {item["id"]: item for item in data.original["items"]}
            after = {item["id"]: item for item in data["items"]}
            merged = {}
            for item in stored["items"]:
                item_id = item["id"]
                if item_id in before and item_id not in after:
                    continue
                updated = after.get(item_id)
                merged[item_id] = updated if updated is not None and before.get(item_id) != updated else item
            last_order = max((item_order(item) for item in merged.values()), default=-1)
            for item_id, item in after.items():
                if item_id not in before and item_id not in merged:
                    last_order = max(item_order(item), last_order + 1)
                    item["order"] = last_order
                    merged[item_id] = item
            data["items"][:] = merged.values()
            if data.get("recovery") == data.original.get("recovery") and data.get("recovery") != stored.get("recovery"):
                data["recovery"] = stored.get("recovery")
        if merge_auto_continues and queue_file.is_file():
            merge_auto_continue_collections(data, stored)
        data["version"] = QUEUE_VERSION
        auto_continue_states(data)
        apply_auto_continue_cancellation(queue_file, data)
        payload = json.dumps(data, ensure_ascii=False, indent=2)
        with tempfile.NamedTemporaryFile("w", encoding="utf-8", dir=queue_file.parent, delete=False) as handle:
            handle.write(payload)
            handle.write("\n")
            temp_path = Path(handle.name)
        try:
            atomic_replace_with_retry(temp_path, queue_file)
        finally:
            with contextlib.suppress(OSError):
                temp_path.unlink()
        if isinstance(data, LoadedQueue):
            data.original = copy.deepcopy(dict(data))


def select_chat(selector: str | None, chats: list[Chat]) -> Chat:
    if not chats:
        raise SystemExit("Nessuna task Codex trovata.")
    if selector is None:
        print_chat_list(chats, limit=30)
        selector = input("Scegli numero, session id, titolo o cwd: ").strip()
    selector = selector.strip()
    if selector.isdigit():
        index = int(selector) - 1
        if 0 <= index < len(chats):
            return chats[index]
    matches = [
        chat
        for chat in chats
        if selector.lower() in chat.session_id.lower()
        or selector.lower() in chat.title.lower()
        or (chat.cwd and selector.lower() in chat.cwd.lower())
    ]
    if len(matches) == 1:
        return matches[0]
    if not matches:
        raise SystemExit(f"Chat non trovata: {selector}")
    print_chat_list(matches, limit=len(matches))
    raise SystemExit("Selector ambiguo: usa un numero o piu' caratteri del session id.")


def print_chat_list(chats: list[Chat], limit: int) -> None:
    for index, chat in enumerate(chats[:limit], start=1):
        timestamp = chat.last_timestamp or "no timestamp"
        account = chat.account_label or chat.account_status
        print(
            f"{index:>2}. {chat.session_id[:8]}  {timestamp[:19]}  "
            f"{truncate(chat.title, 42):<42}  {chat.source:<18}  "
            f"{'queue' if chat.can_queue else 'view-only':<9}  {truncate(account, 24):<24}  {truncate(chat.cwd, 70)}"
        )


def expand_items(items: list[str]) -> list[str]:
    if not items:
        return read_interactive_messages()
    prompts: list[str] = []
    for item in items:
        if item == "-":
            prompts.append(sys.stdin.read())
        elif item.startswith("@"):
            path = Path(item[1:]).expanduser()
            prompts.append(path.read_text(encoding="utf-8"))
        else:
            prompts.append(item)
    return [prompt for prompt in prompts if prompt.strip()]


def read_interactive_messages() -> list[str]:
    if not sys.stdin.isatty():
        text = sys.stdin.read()
        return [text] if text.strip() else []

    print("Incolla i messaggi. Riga con solo --- chiude un messaggio; riga con solo .fine termina.")
    prompts: list[str] = []
    buffer: list[str] = []
    while True:
        try:
            line = input()
        except EOFError:
            break
        marker = line.strip()
        if marker == ".fine":
            break
        if marker == "---":
            text = "\n".join(buffer).strip()
            if text:
                prompts.append(text)
            buffer = []
        else:
            buffer.append(line)
    text = "\n".join(buffer).strip()
    if text:
        prompts.append(text)
    return prompts


def is_rate_limit_text(text: str) -> bool:
    lower = text.lower()
    return any(re.search(pattern, lower) for pattern in RATE_LIMIT_PATTERNS)


def is_permission_wait_text(text: str) -> bool:
    lower = text.lower()
    return any(re.search(pattern, lower) for pattern in PERMISSION_WAIT_PATTERNS)


def parse_reset_time(text: str, now: dt.datetime | None = None) -> dt.datetime | None:
    now = now or dt.datetime.now().astimezone()
    lower = text.lower()

    relative = re.search(
        r"\bin\s+(?:(\d+)\s*(?:h|hr|hrs|hour|hours|ore?))?\s*(?:(\d+)\s*(?:m|min|mins|minute|minutes|minuti?))?",
        lower,
    )
    if relative and (relative.group(1) or relative.group(2)):
        hours = int(relative.group(1) or 0)
        minutes = int(relative.group(2) or 0)
        return now + dt.timedelta(hours=hours, minutes=minutes)

    clock = re.search(
        r"\b(?:at|alle|ore|resets?|reset(?:s)?(?:\s+at)?|retry(?:\s+at)?|try again(?:\s+at)?)\s+"
        r"(\d{1,2})(?::(\d{2}))?\s*(am|pm)?\b",
        lower,
    )
    if clock:
        hour = int(clock.group(1))
        minute = int(clock.group(2) or 0)
        suffix = clock.group(3)
        if suffix == "pm" and hour < 12:
            hour += 12
        if suffix == "am" and hour == 12:
            hour = 0
        candidate = now.replace(hour=hour, minute=minute, second=0, microsecond=0)
        if candidate <= now:
            candidate += dt.timedelta(days=1)
        return candidate

    iso = re.search(r"\b(20\d\d-\d\d-\d\d[t\s]\d\d:\d\d(?::\d\d)?(?:z|[+-]\d\d:\d\d)?)\b", lower)
    if iso:
        return parse_iso(iso.group(1).replace(" ", "T"))
    return None


def toml_string(value: str) -> str:
    if "'" not in value:
        return f"'{value}'"
    return json.dumps(value, ensure_ascii=True)


def build_codex_arguments(item: dict[str, Any]) -> list[str]:
    command = ["exec", "resume", "--json", "--skip-git-repo-check"]
    effective = item.get("fingerprint", {}).get("effective", {})
    if not isinstance(effective, dict):
        effective = {}
    model = item.get("model_override") or effective.get("model")
    effort = item.get("effort_level_override") or effective.get("effortLevel")
    sandbox = item.get("sandbox_mode_override") or effective.get("sandboxMode")
    approval = item.get("approval_policy_override") or effective.get("approvalPolicy")
    if isinstance(model, str) and model.strip():
        command.extend(["--model", model.strip()])
    if isinstance(effort, str) and effort.strip():
        command.extend(["-c", f"model_reasoning_effort={toml_string(effort.strip())}"])
    if isinstance(sandbox, str) and sandbox in VALID_CODEX_SANDBOX_MODES:
        command.extend(["-c", f"sandbox_mode={toml_string(sandbox)}"])
    if isinstance(approval, str) and approval in VALID_CODEX_APPROVAL_POLICIES:
        command.extend(["-c", f"approval_policy={toml_string(approval)}"])
    command.extend([item["session_id"], "-"])
    return command


def selected_setting_overrides(values: dict[str, Any]) -> dict[str, str]:
    overrides: dict[str, str] = {}
    model = values.get("model_override")
    effort = values.get("effort_level_override")
    sandbox = values.get("sandbox_mode_override")
    approval = values.get("approval_policy_override")
    if isinstance(model, str) and model.strip():
        overrides["model_override"] = model.strip()
    if isinstance(effort, str) and effort.strip():
        overrides["effort_level_override"] = effort.strip()
    if isinstance(sandbox, str) and sandbox in VALID_CODEX_SANDBOX_MODES:
        overrides["sandbox_mode_override"] = sandbox
    if isinstance(approval, str) and approval in VALID_CODEX_APPROVAL_POLICIES:
        overrides["approval_policy_override"] = approval
    return overrides


def item_setting_overrides(item: dict[str, Any]) -> dict[str, Any]:
    return {
        "model_override": item.get("model_override"),
        "effort_level_override": item.get("effort_level_override"),
        "sandbox_mode_override": item.get("sandbox_mode_override"),
        "approval_policy_override": item.get("approval_policy_override"),
    }


def item_account_fields(item: dict[str, Any]) -> dict[str, Any]:
    return {
        "account_key": item.get("account_key"),
        "account_label": item.get("account_label"),
    }


def cwd_for_subprocess(cwd: str | None, fallback: str | None = None) -> Path:
    if not cwd:
        if fallback:
            fallback_local = windows_to_local_path(fallback)
            if fallback_local.exists():
                return fallback_local
        raise SystemExit("La chat non ha un cwd salvato; non invio per non cambiare contesto.")
    local = windows_to_local_path(cwd)
    if local.exists():
        return local
    if fallback:
        fallback_local = windows_to_local_path(fallback)
        if fallback_local.exists():
            return fallback_local
    raise SystemExit(f"Cwd della chat non accessibile: {cwd}")


def run_codex(
    paths: Paths,
    codex_exe: Path,
    item: dict[str, Any],
    timeout: int,
) -> RunResult:
    if codex_exe.suffix.lower() in {".cmd", ".bat"}:
        raise SystemExit("Per inviare prompt su Windows indica il binario codex.exe con --codex.")
    prompt = item["prompt"]
    arguments = build_codex_arguments(item)
    cwd = normalize_windows_path(str(item.get("cwd") or ""))
    if not cwd:
        raise SystemExit("La task Codex non ha un cwd salvato; non invio per non cambiare contesto.")

    runs_on_windows = codex_executable_is_windows(codex_exe)
    if runs_on_windows:
        if not is_windows_path(cwd):
            raise SystemExit(f"Il CLI Codex Windows non puo' riprendere una task con cwd non Windows: {cwd}")
        if not is_wsl():
            command = codex_cli_command(codex_exe, arguments)
        else:
            executable = local_to_windows_path(codex_exe)
            command = local_windows_hidden_command([executable, *arguments], cwd=cwd)
        proc = subprocess.run(
            command,
            cwd=cwd if not is_wsl() else None,
            input=prompt,
            text=True,
            encoding="utf-8",
            errors="replace",
            capture_output=True,
            timeout=timeout,
            env=codex_subprocess_env(paths.codex_home, windows=True),
            **background_process_kwargs(),
        )
    else:
        proc = subprocess.run(
            local_executable_command(codex_exe, arguments),
            input=prompt,
            text=True,
            encoding="utf-8",
            errors="replace",
            cwd=cwd_for_subprocess(cwd),
            capture_output=True,
            timeout=timeout,
            env=codex_subprocess_env(paths.codex_home, windows=False),
        )

    combined = f"{proc.stdout}\n{proc.stderr}"
    limited = proc.returncode != 0 and is_rate_limit_text(combined)
    reset = parse_reset_time(combined)
    if limited and reset is None:
        raw_path = item.get("jsonl_path")
        if not isinstance(raw_path, str):
            fingerprint = item.get("fingerprint") if isinstance(item.get("fingerprint"), dict) else {}
            raw_path = fingerprint.get("jsonl_path") if isinstance(fingerprint.get("jsonl_path"), str) else None
        if raw_path:
            reset = codex_rate_limit_reset_from_path(windows_to_local_path(raw_path))
    return RunResult(
        returncode=proc.returncode,
        stdout=proc.stdout,
        stderr=proc.stderr,
        rate_limited=limited,
        reset_at=reset.astimezone().isoformat() if reset else None,
    )


def write_run_log(paths: Paths, item: dict[str, Any], result: RunResult) -> str:
    paths.log_dir.mkdir(parents=True, exist_ok=True)
    log_path = paths.log_dir / f"{dt.datetime.now().strftime('%Y%m%d-%H%M%S')}-{item['id']}.log"
    content = [
        f"item: {item['id']}",
        f"session_id: {item['session_id']}",
        f"returncode: {result.returncode}",
        "",
        "STDOUT",
        result.stdout,
        "",
        "STDERR",
        result.stderr,
    ]
    log_path.write_text("\n".join(content), encoding="utf-8")
    return str(log_path)


def normalize_prompt(value: str | None) -> str:
    return (value or "").replace("\r\n", "\n").replace("\r", "\n").strip()


def codex_tail_objects(path: Path, max_bytes: int = 64 * 1024 * 1024) -> list[dict[str, Any]]:
    try:
        size = path.stat().st_size
        with path.open("rb") as handle:
            start = max(0, size - max_bytes)
            handle.seek(start)
            raw = handle.read()
    except OSError:
        return []
    if start:
        newline = raw.find(b"\n")
        raw = raw[newline + 1 :] if newline >= 0 else b""
    objects: list[dict[str, Any]] = []
    for line in raw.decode("utf-8", errors="replace").splitlines():
        obj = safe_json_loads(line)
        if obj:
            objects.append(obj)
    return objects


def codex_rate_limit_reset_from_path(path: Path, now: dt.datetime | None = None) -> dt.datetime | None:
    now = now or local_now()
    for obj in reversed(codex_tail_objects(path)):
        if obj.get("type") != "event_msg":
            continue
        payload = obj.get("payload") if isinstance(obj.get("payload"), dict) else {}
        if payload.get("type") != "token_count":
            continue
        limits = payload.get("rate_limits") if isinstance(payload.get("rate_limits"), dict) else {}
        reached = limits.get("rate_limit_reached_type")
        windows: list[tuple[str, dict[str, Any]]] = []
        for key in ["primary", "secondary"]:
            value = limits.get(key)
            if isinstance(value, dict):
                windows.append((key, value))
        candidates: list[dt.datetime] = []
        for key, window in windows:
            used = window.get("used_percent")
            is_reached = bool(reached and (str(reached).lower() in {key, "both", "primary_and_secondary"}))
            if reached and not is_reached:
                continue
            if not is_reached and not isinstance(used, (int, float)):
                continue
            if not is_reached and float(used) < 100:
                continue
            reset_epoch = window.get("resets_at")
            if isinstance(reset_epoch, (int, float)):
                try:
                    candidates.append(dt.datetime.fromtimestamp(reset_epoch, tz=UTC).astimezone())
                except (OSError, OverflowError, ValueError):
                    pass
        if candidates:
            reset = max(candidates)
            return reset if reset + dt.timedelta(seconds=RATE_LIMIT_RESET_DELAY_SECONDS) > now else None
        return None
    return None


def latest_rate_limit_reset_from_chat(chat: Chat, now: dt.datetime | None = None) -> dt.datetime | None:
    return codex_rate_limit_reset_from_path(chat.jsonl_path, now)


def known_limit_available_at(
    paths: Paths, chat: Chat, now: dt.datetime | None = None,
) -> dt.datetime | None:
    now = now or local_now()
    # The account snapshot may come from another task in the same account.
    # The selected transcript can have recorded a newer limit before the next scan.
    index = load_account_index(paths)
    record = index["accounts"].get(chat.account_key) if chat.account_key else None
    status = record.get("limit_status") if isinstance(record, dict) else None
    transcript = codex_limit_status_from_path(chat.jsonl_path, now=now)
    available = [
        parse_iso(snapshot.get("available_at")) for snapshot in (status, transcript)
        if isinstance(snapshot, dict) and snapshot.get("limited")
        and isinstance(snapshot.get("available_at"), str)
    ]
    return max((value for value in available if value is not None and value > now), default=None)


def limit_value(data: dict[str, Any], *names: str) -> Any:
    for name in names:
        if name in data:
            return data[name]
    return None


def limit_percent(value: Any) -> float | None:
    if not isinstance(value, (int, float)) or isinstance(value, bool):
        return None
    return max(0.0, min(100.0, float(value)))


def limit_reset_iso(value: Any) -> str | None:
    parsed: dt.datetime | None = None
    if isinstance(value, (int, float)) and not isinstance(value, bool):
        epoch = float(value)
        if epoch > 10_000_000_000:
            epoch /= 1000
        try:
            parsed = dt.datetime.fromtimestamp(epoch, tz=UTC)
        except (OSError, OverflowError, ValueError):
            return None
    elif isinstance(value, str):
        parsed = parse_iso(value)
    if parsed is None:
        return None
    return parsed.astimezone().isoformat()


def next_future_reset(windows: list[dict[str, Any]], now: dt.datetime) -> str | None:
    candidates = [
        parsed
        for window in windows
        for parsed in [parse_iso(window.get("reset_at") if isinstance(window.get("reset_at"), str) else None)]
        if parsed is not None and parsed > now
    ]
    return min(candidates).astimezone().isoformat() if candidates else None


def limit_status_payload(
    provider: str,
    windows: list[dict[str, Any]],
    *,
    observed_at: str | None,
    source: str,
    limited: bool,
    blocking_resets: list[str],
    now: dt.datetime,
    plan: str | None = None,
) -> dict[str, Any]:
    resets = [parse_iso(value) for value in blocking_resets]
    valid_resets = [value for value in resets if value is not None]
    blocking_reset_at = max(valid_resets).astimezone().isoformat() if valid_resets else None
    available_at = (
        (max(valid_resets) + dt.timedelta(seconds=RATE_LIMIT_RESET_DELAY_SECONDS)).astimezone().isoformat()
        if limited and valid_resets
        else None
    )
    return {
        "provider": provider,
        "observed_at": observed_at or now.astimezone().isoformat(),
        "source": source,
        "limited": limited,
        "blocking_reset_at": blocking_reset_at,
        "available_at": available_at,
        "next_reset_at": next_future_reset(windows, now),
        "plan": plan,
        "windows": windows,
    }


def codex_window_label(slot: str, duration_minutes: Any) -> str:
    if isinstance(duration_minutes, (int, float)):
        minutes = int(duration_minutes)
        if minutes == 5 * 60:
            return "5 ore"
        if minutes == 7 * 24 * 60:
            return "Settimanale"
        if minutes and minutes % (24 * 60) == 0:
            return f"{minutes // (24 * 60)} giorni"
        if minutes and minutes % 60 == 0:
            return f"{minutes // 60} ore"
        if minutes:
            return f"{minutes} minuti"
    return "Principale" if slot == "primary" else "Secondaria"


def codex_limit_status(
    payload: dict[str, Any],
    *,
    observed_at: str | None = None,
    now: dt.datetime | None = None,
    source: str = "codex_app_server_live",
) -> dict[str, Any]:
    now = now or local_now()
    by_id = limit_value(payload, "rateLimitsByLimitId", "rate_limits_by_limit_id")
    snapshots: list[tuple[str, dict[str, Any]]] = []
    if isinstance(by_id, dict):
        snapshots.extend((str(key), value) for key, value in by_id.items() if isinstance(value, dict))
    if not snapshots:
        main = limit_value(payload, "rateLimits", "rate_limits")
        if isinstance(main, dict):
            snapshots.append((str(limit_value(main, "limitId", "limit_id") or "codex"), main))
        elif any(key in payload for key in ("primary", "secondary", "rate_limit_reached_type", "rateLimitReachedType")):
            snapshots.append((str(limit_value(payload, "limitId", "limit_id") or "codex"), payload))

    windows: list[dict[str, Any]] = []
    blocking: list[str] = []
    limited = False
    plan: str | None = None
    for limit_id, snapshot in snapshots:
        limit_name = limit_value(snapshot, "limitName", "limit_name")
        display_limit = str(limit_name) if isinstance(limit_name, str) and limit_name else None
        if plan is None:
            raw_plan = limit_value(snapshot, "planType", "plan_type")
            plan = raw_plan if isinstance(raw_plan, str) else None
        reached = limit_value(snapshot, "rateLimitReachedType", "rate_limit_reached_type")
        reached_text = str(reached).lower() if reached is not None else ""
        snapshot_windows: list[dict[str, Any]] = []
        for slot in ("primary", "secondary"):
            entry = snapshot.get(slot) if isinstance(snapshot.get(slot), dict) else None
            if entry is None:
                continue
            percent = limit_percent(limit_value(entry, "usedPercent", "used_percent"))
            reset_at = limit_reset_iso(limit_value(entry, "resetsAt", "resets_at"))
            duration = limit_value(entry, "windowDurationMins", "window_minutes")
            label = codex_window_label(slot, duration)
            if display_limit:
                label = f"{display_limit}: {label}"
            window = {
                "id": f"{limit_id}:{slot}",
                "label": label,
                "used_percent": percent,
                "reset_at": reset_at,
                "active": slot == "primary",
            }
            snapshot_windows.append(window)
            windows.append(window)

        exhausted = [
            window
            for window in snapshot_windows
            if isinstance(window.get("used_percent"), (int, float)) and float(window["used_percent"]) >= 100
        ]
        reached_slots = [
            window
            for window in snapshot_windows
            if window["id"].endswith(f":{reached_text}")
        ]
        snapshot_blocking = [window for window in snapshot_windows if window in reached_slots or window in exhausted]
        if reached and not snapshot_blocking:
            snapshot_blocking = snapshot_windows
        snapshot_limited = bool(reached or exhausted)
        limited = limited or snapshot_limited
        if snapshot_limited:
            blocking.extend(
                window["reset_at"]
                for window in snapshot_blocking
                if isinstance(window.get("reset_at"), str)
            )

    return limit_status_payload(
        PROVIDER_CODEX,
        windows,
        observed_at=observed_at,
        source=source,
        limited=limited,
        blocking_resets=blocking,
        now=now,
        plan=plan,
    )


def codex_limit_status_from_path(
    path: Path,
    *,
    now: dt.datetime | None = None,
    max_bytes: int = 8 * 1024 * 1024,
) -> dict[str, Any] | None:
    now = now or local_now()
    for obj in reversed(codex_tail_objects(path, max_bytes=max_bytes)):
        if obj.get("type") != "event_msg":
            continue
        event = obj.get("payload") if isinstance(obj.get("payload"), dict) else {}
        if event.get("type") != "token_count":
            continue
        limits = event.get("rate_limits") if isinstance(event.get("rate_limits"), dict) else None
        if limits is None:
            continue
        observed_at = obj.get("timestamp") if isinstance(obj.get("timestamp"), str) else None
        return codex_limit_status(
            limits,
            observed_at=observed_at,
            now=now,
            source="codex_transcript",
        )
    return None


def upsert_known_limit_account(
    index: dict[str, Any],
    *,
    key: str,
    provider: str,
    label: str,
    account_uuid_hash: str | None,
    organization_uuid_hash: str | None = None,
    email_hash: str | None = None,
    seen_at: str | None = None,
) -> None:
    accounts = index.setdefault("accounts", {})
    existing = accounts.get(key) if isinstance(accounts.get(key), dict) else {}
    previous_seen = existing.get("last_seen_at") if isinstance(existing.get("last_seen_at"), str) else None
    selected_seen = seen_at or previous_seen
    if seen_at and previous_seen:
        seen_value = parse_iso(seen_at)
        previous_value = parse_iso(previous_seen)
        if seen_value is not None and previous_value is not None and previous_value > seen_value:
            selected_seen = previous_seen
    accounts[key] = {
        **existing,
        "key": key,
        "provider": provider,
        "label": label,
        "account_uuid_hash": account_uuid_hash,
        "organization_uuid_hash": organization_uuid_hash,
        "email_hash": email_hash,
        "first_seen_at": existing.get("first_seen_at") or selected_seen or now_utc(),
        "last_seen_at": selected_seen or existing.get("last_seen_at") or now_utc(),
    }


def upsert_account_info_for_limits(index: dict[str, Any], account: AccountInfo, provider: str) -> None:
    upsert_known_limit_account(
        index,
        key=account.key,
        provider=provider,
        label=account.label,
        account_uuid_hash=account.account_uuid_hash,
        organization_uuid_hash=account.organization_uuid_hash,
        email_hash=account.email_hash,
        seen_at=account.source_changed_at or now_utc(),
    )


def account_limit_status_is_fresh(
    status: dict[str, Any] | None,
    now: dt.datetime,
    max_age_seconds: int = ACCOUNT_LIMIT_REFRESH_SECONDS,
) -> bool:
    if not isinstance(status, dict):
        return False
    observed = parse_iso(status.get("observed_at") if isinstance(status.get("observed_at"), str) else None)
    if observed is None:
        return False
    return now - observed.astimezone(now.tzinfo) <= dt.timedelta(seconds=max_age_seconds)


def active_limit_account_keys(paths: Paths) -> set[str]:
    account = active_codex_account(paths)
    return {account.key} if account else set()


def chat_limit_account_key(chat: Chat, index: dict[str, Any]) -> str | None:
    key = chat.account_key
    if key:
        return key
    sessions = index.get("sessions") if isinstance(index.get("sessions"), dict) else {}
    session_ids = [chat.session_id, chat.logical_session_id, *chat.session_aliases]
    for session_id in session_ids:
        if not isinstance(session_id, str) or not session_id:
            continue
        candidate = dataclasses.replace(chat, session_id=session_id)
        record = sessions.get(chat_account_session_key(candidate))
        if not isinstance(record, dict):
            continue
        record_key = record.get("account_key") if isinstance(record.get("account_key"), str) else None
        key = record_key
        if key:
            return key
    return None


def codex_transcript_limit_updates(
    chats: list[Chat],
    index: dict[str, Any],
    account_keys: set[str],
    now: dt.datetime,
) -> dict[str, dict[str, Any]]:
    if not account_keys:
        return {}
    grouped: dict[str, list[Chat]] = {}
    for chat in chats:
        if chat.provider != PROVIDER_CODEX:
            continue
        key = chat_limit_account_key(chat, index)
        if key in account_keys:
            grouped.setdefault(key, []).append(chat)
    updates: dict[str, dict[str, Any]] = {}
    for key, candidates in grouped.items():
        for chat in sorted(candidates, key=chat_sort_key, reverse=True)[:ACCOUNT_LIMIT_TRANSCRIPT_SCAN_PER_ACCOUNT]:
            status = codex_limit_status_from_path(chat.jsonl_path, now=now)
            if status is not None and status.get("windows"):
                updates[key] = status
                break
    return updates


def indexed_codex_transcript_limit_updates(
    paths: Paths,
    index: dict[str, Any],
    account_keys: set[str],
    now: dt.datetime,
) -> dict[str, dict[str, Any]]:
    if not account_keys:
        return {}
    rows = codex_thread_rows(paths.codex_home)
    active_files, archived_files = codex_rollout_files(paths.codex_home)
    sessions = index.get("sessions") if isinstance(index.get("sessions"), dict) else {}
    grouped: dict[str, list[tuple[dt.datetime, Path]]] = {}
    for record in sessions.values():
        if not isinstance(record, dict):
            continue
        provider = record.get("provider") if isinstance(record.get("provider"), str) else None
        raw_key = record.get("account_key") if isinstance(record.get("account_key"), str) else None
        if provider != PROVIDER_CODEX and not (raw_key and raw_key.startswith("codex:")):
            continue
        key = raw_key
        session_id = record.get("session_id") if isinstance(record.get("session_id"), str) else None
        if key not in account_keys or not session_id:
            continue
        row = rows.get(session_id, {})
        raw_rollout = row.get("rollout_path") if isinstance(row.get("rollout_path"), str) else None
        path = windows_to_local_path(raw_rollout) if raw_rollout else None
        if path is None or not path.exists():
            path = active_files.get(session_id.lower()) or archived_files.get(session_id.lower())
        if path is None or not path.exists():
            continue
        timestamp = parse_iso(codex_timestamp({}, row))
        if timestamp is None:
            try:
                timestamp = dt.datetime.fromtimestamp(path.stat().st_mtime, tz=UTC)
            except OSError:
                timestamp = dt.datetime.min.replace(tzinfo=UTC)
        grouped.setdefault(key, []).append((timestamp, path))

    updates: dict[str, dict[str, Any]] = {}
    for key, candidates in grouped.items():
        seen_paths: set[str] = set()
        scanned = 0
        for _, path in sorted(candidates, key=lambda item: item[0], reverse=True):
            path_key = str(path).casefold()
            if path_key in seen_paths:
                continue
            seen_paths.add(path_key)
            scanned += 1
            status = codex_limit_status_from_path(path, now=now)
            if status is not None and status.get("windows"):
                updates[key] = status
                break
            if scanned >= ACCOUNT_LIMIT_TRANSCRIPT_SCAN_PER_ACCOUNT:
                break
    return updates


def refresh_account_limits(
    paths: Paths,
    codex_exe: Path | None = None,
    *,
    chats: list[Chat] | None = None,
    force: bool = False,
    allow_codex_live: bool = False,
) -> dict[str, Any]:
    now = local_now()
    index = load_account_index(paths)
    active_codex = active_codex_account(paths)
    if active_codex is not None:
        upsert_account_info_for_limits(index, active_codex, PROVIDER_CODEX)

    accounts = index.setdefault("accounts", {})
    updates: dict[str, dict[str, Any]] = {}
    errors: list[str] = []
    if active_codex is not None:
        previous = accounts.get(active_codex.key, {}).get("limit_status") if isinstance(accounts.get(active_codex.key), dict) else None
        codex_due = force or not account_limit_status_is_fresh(previous, now)
        if allow_codex_live and codex_due and codex_exe is not None and path_exists(codex_exe):
            try:
                payload = codex_app_server_request(
                    codex_exe,
                    "account/rateLimits/read",
                    {},
                    timeout=30,
                    codex_home=paths.codex_home,
                )
                updates[active_codex.key] = codex_limit_status(payload, now=now)
            except Exception as exc:
                errors.append(f"ChatGPT {active_codex.label}: {public_error_message(exc, 'Utilizzo account non disponibile.')}")

    available_chats = chats or []
    codex_account_keys = {
        key
        for key, value in accounts.items()
        if isinstance(value, dict)
        and value.get("provider") == PROVIDER_CODEX
        and key not in updates
        and not account_limit_status_is_fresh(
            value.get("limit_status") if isinstance(value.get("limit_status"), dict) else None,
            now,
            max_age_seconds=ACCOUNT_LIMIT_LIVE_MAX_AGE_SECONDS,
        )
        and (
            force
            or not account_limit_status_is_fresh(
                {"observed_at": value.get("limit_scan_checked_at")},
                now,
                max_age_seconds=ACCOUNT_LIMIT_LIVE_MAX_AGE_SECONDS,
            )
        )
    }
    transcript_updates = codex_transcript_limit_updates(available_chats, index, codex_account_keys, now)
    updates.update(transcript_updates)
    remaining_codex_keys = codex_account_keys - set(transcript_updates)
    updates.update(indexed_codex_transcript_limit_updates(paths, index, remaining_codex_keys, now))
    for key in codex_account_keys:
        account = accounts.get(key)
        if isinstance(account, dict):
            account["limit_scan_checked_at"] = now.astimezone().isoformat()

    with account_index_lock(paths):
        latest = load_account_index(paths)
        for key, value in index.get("accounts", {}).items():
            if not isinstance(value, dict):
                continue
            current = latest.setdefault("accounts", {}).get(key)
            latest["accounts"][key] = {**(current if isinstance(current, dict) else {}), **value}
        for key, status in updates.items():
            account = latest.setdefault("accounts", {}).get(key)
            if not isinstance(account, dict):
                continue
            account["limit_status"] = status
        save_account_index(paths, latest)

    return {
        "checked_at": now.astimezone().isoformat(),
        "updated": len(updates),
        "account_count": len(index.get("accounts", {})),
        "codex_access": "live" if allow_codex_live else "passive",
        "errors": errors,
    }


def account_limit_overview(paths: Paths, now: dt.datetime | None = None) -> dict[str, Any]:
    now = now or local_now()
    index = load_account_index(paths)
    accounts = index.get("accounts") if isinstance(index.get("accounts"), dict) else {}
    active_keys = active_limit_account_keys(paths)
    rows: list[dict[str, Any]] = []
    first_reset_candidates: list[tuple[dt.datetime, dict[str, Any], dict[str, Any]]] = []
    first_available_candidates: list[tuple[dt.datetime, dict[str, Any]]] = []
    latest_observed: dt.datetime | None = None
    for key, account in accounts.items():
        if not isinstance(account, dict) or account.get("provider") != PROVIDER_CODEX:
            continue
        provider = PROVIDER_CODEX
        status = account.get("limit_status") if isinstance(account.get("limit_status"), dict) else {}
        observed = parse_iso(status.get("observed_at") if isinstance(status.get("observed_at"), str) else None)
        if observed is not None and (latest_observed is None or observed > latest_observed):
            latest_observed = observed
        windows = [dict(window) for window in status.get("windows", []) if isinstance(window, dict)]
        future_windows: list[dict[str, Any]] = []
        for window in windows:
            reset = parse_iso(window.get("reset_at") if isinstance(window.get("reset_at"), str) else None)
            window["future"] = bool(reset and reset > now)
            if reset and reset > now:
                future_windows.append(window)
        windows.sort(
            key=lambda window: (
                parse_iso(window.get("reset_at") if isinstance(window.get("reset_at"), str) else None)
                or dt.datetime.max.replace(tzinfo=UTC),
                str(window.get("label") or ""),
            )
        )

        next_reset_at = next_future_reset(windows, now)
        available = parse_iso(status.get("available_at") if isinstance(status.get("available_at"), str) else None)
        actively_limited = bool(status.get("limited") and available and available > now)
        live_fresh = str(status.get("source") or "").endswith("_live") and account_limit_status_is_fresh(
            status,
            now,
            max_age_seconds=ACCOUNT_LIMIT_LIVE_MAX_AGE_SECONDS,
        )
        if actively_limited:
            state = "limited"
        elif live_fresh:
            state = "available"
        elif status and future_windows:
            state = "known"
        elif status:
            state = "stale"
        else:
            state = "unknown"

        row = {
            "key": key,
            "short_key": account.get("account_uuid_hash") or key.removeprefix("codex:")[:8],
            "provider": provider,
            "provider_label": "ChatGPT",
            "label": account.get("label") or f"Account {key[:8]}",
            "active": key in active_keys,
            "state": state,
            "limited": actively_limited,
            "observed_at": status.get("observed_at"),
            "source": status.get("source"),
            "plan": status.get("plan"),
            "next_reset_at": next_reset_at,
            "blocking_reset_at": status.get("blocking_reset_at"),
            "available_at": available.astimezone().isoformat() if actively_limited and available else None,
            "windows": windows,
        }
        rows.append(row)
        for window in future_windows:
            reset = parse_iso(window.get("reset_at") if isinstance(window.get("reset_at"), str) else None)
            if reset is not None:
                first_reset_candidates.append((reset, row, window))
        if actively_limited and available is not None:
            first_available_candidates.append((available, row))

    rows.sort(
        key=lambda row: (
            parse_iso(row.get("next_reset_at")) or dt.datetime.max.replace(tzinfo=UTC),
            str(row.get("provider_label") or ""),
            str(row.get("label") or ""),
            str(row.get("short_key") or ""),
        )
    )
    first_reset = None
    if first_reset_candidates:
        reset, row, window = min(first_reset_candidates, key=lambda item: item[0])
        first_reset = {
            "account_key": row["key"],
            "account_label": row["label"],
            "account_short_key": row["short_key"],
            "provider": row["provider"],
            "provider_label": row["provider_label"],
            "window_label": window.get("label"),
            "reset_at": reset.astimezone().isoformat(),
        }
    first_available = None
    if first_available_candidates:
        available, row = min(first_available_candidates, key=lambda item: item[0])
        first_available = {
            "account_key": row["key"],
            "account_label": row["label"],
            "account_short_key": row["short_key"],
            "provider": row["provider"],
            "provider_label": row["provider_label"],
            "available_at": available.astimezone().isoformat(),
        }
    return {
        "generated_at": now.astimezone().isoformat(),
        "refreshed_at": latest_observed.astimezone().isoformat() if latest_observed else None,
        "accounts": rows,
        "first_reset": first_reset,
        "first_available": first_available,
        "limited_count": len([row for row in rows if row["limited"]]),
    }


def codex_prompt_recorded_after(path: Path, prompt: str, after: dt.datetime) -> bool:
    expected = normalize_prompt(prompt)
    if not expected:
        return False
    for obj in codex_tail_objects(path):
        if obj.get("type") != "event_msg":
            continue
        payload = obj.get("payload") if isinstance(obj.get("payload"), dict) else {}
        if payload.get("type") != "user_message":
            continue
        timestamp = parse_iso(obj.get("timestamp") if isinstance(obj.get("timestamp"), str) else None)
        if timestamp is None or timestamp < after:
            continue
        message = payload.get("message") if isinstance(payload.get("message"), str) else None
        if normalize_prompt(message) == expected:
            return True
    return False


def item_prompt_recorded_after(paths: Paths, item: dict[str, Any], after: dt.datetime) -> bool:
    raw_path = item.get("jsonl_path") or item.get("fingerprint", {}).get("jsonl_path")
    return isinstance(raw_path, str) and codex_prompt_recorded_after(
        windows_to_local_path(raw_path), item.get("prompt", ""), after
    )


def prompt_missing_after_success(paths: Paths, item: dict[str, Any], after: dt.datetime) -> str | None:
    for attempt in range(4):
        if item_prompt_recorded_after(paths, item, after):
            return None
        if attempt < 3:
            time.sleep(0.5)
    return "Codex ha restituito codice 0, ma il prompt non risulta registrato nella transcript: invio considerato non riuscito."


def item_priority(item: dict[str, Any]) -> int:
    value = item.get("priority")
    return value if isinstance(value, int) else 100


def item_order(item: dict[str, Any]) -> int:
    value = item.get("order")
    return value if isinstance(value, int) else 0


def pending_items(queue: dict[str, Any]) -> list[dict[str, Any]]:
    items = [item for item in queue.get("items", []) if item.get("status") == STATUS_PENDING]
    return sorted(items, key=lambda item: (item_priority(item), item_order(item), str(item.get("created_at") or "")))


def active_recovery(queue: dict[str, Any]) -> dict[str, Any] | None:
    recovery = queue.get("recovery")
    if not isinstance(recovery, dict) or not recovery.get("active"):
        return None
    return recovery


def active_auto_continue(queue: dict[str, Any]) -> dict[str, Any] | None:
    active = active_auto_continues(queue)
    selected = min(active, key=auto_continue_schedule_key) if active else None
    queue["auto_continue"] = selected or sync_auto_continue_legacy(queue)
    return selected


def active_auto_continues(queue: dict[str, Any]) -> list[dict[str, Any]]:
    return [state for state in auto_continue_states(queue) if state.get("enabled")]


def item_ready(item: dict[str, Any]) -> bool:
    now = dt.datetime.now(UTC)
    return all(
        deadline is None or deadline <= now
        for deadline in (parse_iso(item.get("not_before")), parse_iso(item.get("limit_wait_until")))
    )


def recovery_ready(recovery: dict[str, Any]) -> bool:
    not_before = parse_iso(recovery.get("not_before"))
    return not_before is None or not_before <= dt.datetime.now(UTC)


def auto_continue_ready(auto_continue: dict[str, Any]) -> bool:
    not_before = parse_iso(auto_continue.get("not_before"))
    return not_before is None or not_before <= dt.datetime.now(UTC)


def recovery_as_item(recovery: dict[str, Any]) -> dict[str, Any]:
    return {
        "id": f"recovery-{recovery.get('source_item_id', 'manual')}",
        "status": STATUS_RECOVERY,
        "session_id": recovery["session_id"],
        "title": recovery.get("title") or "Recovery",
        "cwd": recovery.get("cwd"),
        "prompt": recovery.get("prompt") or RECOVERY_PROMPT,
        "attempts": recovery.get("attempts", 0),
        "not_before": recovery.get("not_before"),
        "last_error": recovery.get("last_error"),
        "last_log": recovery.get("last_log"),
        "fingerprint": recovery.get("fingerprint", {}),
        "provider": recovery.get("provider"),
        "source": recovery.get("source"),
        "source_key": recovery.get("source_key"),
        "jsonl_path": recovery.get("jsonl_path"),
        **item_account_fields(recovery),
        **item_setting_overrides(recovery),
    }


def auto_continue_as_item(auto_continue: dict[str, Any]) -> dict[str, Any]:
    return {
        "id": f"auto-continue-{str(auto_continue.get('session_id', ''))[:8]}",
        "status": STATUS_RECOVERY,
        "session_id": auto_continue["session_id"],
        "title": auto_continue.get("title") or "Auto continua",
        "cwd": auto_continue.get("cwd"),
        "prompt": auto_continue.get("prompt") or RECOVERY_PROMPT,
        "attempts": auto_continue.get("attempts", 0),
        "not_before": auto_continue.get("not_before"),
        "last_error": auto_continue.get("last_error"),
        "last_log": auto_continue.get("last_log"),
        "fingerprint": auto_continue.get("fingerprint", {}),
        "provider": auto_continue.get("provider"),
        "source": auto_continue.get("source"),
        "source_key": auto_continue.get("source_key"),
        "jsonl_path": auto_continue.get("jsonl_path"),
        "allow_cwd_fallback": bool(auto_continue.get("allow_cwd_fallback")),
        "cwd_fallback": auto_continue.get("cwd_fallback"),
        **item_account_fields(auto_continue),
        **item_setting_overrides(auto_continue),
    }


def retry_time_after_limit(result: RunResult, poll_seconds: int) -> str:
    reset_at = parse_iso(result.reset_at)
    if reset_at:
        return (reset_at + dt.timedelta(seconds=RATE_LIMIT_RESET_DELAY_SECONDS)).astimezone().isoformat()
    return (dt.datetime.now(UTC) + dt.timedelta(seconds=poll_seconds)).replace(microsecond=0).isoformat()


def update_auto_continue_state(auto_continue: dict[str, Any], status: str | None = None, **fields: Any) -> None:
    if status is not None:
        auto_continue["status"] = status
    # Internal merge revisions need sub-second precision; the UI still renders
    # these timestamps using the machine locale at whole-second precision.
    auto_continue["updated_at"] = dt.datetime.now().astimezone().isoformat(timespec="microseconds")
    for key, value in fields.items():
        auto_continue[key] = value


def codex_recovery_plan_dict(plan: CodexRecoveryPlan) -> dict[str, Any]:
    return {
        "prompt": plan.prompt,
        "kind": plan.kind,
        "rollback_turn_ids": list(plan.rollback_turn_ids),
        "followup_prompts": list(plan.followup_prompts),
        "source_turn_ids": list(plan.source_turn_ids),
    }


def enqueue_codex_recovery_followups(
    queue: dict[str, Any],
    source: dict[str, Any],
    prompts: list[str],
    recovery_group: str,
) -> int:
    existing_sequences = {
        int(item.get("recovery_sequence"))
        for item in queue.get("items", [])
        if item.get("recovery_group") == recovery_group and isinstance(item.get("recovery_sequence"), int)
    }
    created = now_utc()
    start_order = len(queue.get("items", []))
    added = 0
    for sequence, prompt in enumerate(prompts, start=1):
        if sequence in existing_sequences:
            continue
        queue.setdefault("items", []).append(
            {
                "id": str(uuid.uuid4())[:8],
                "status": STATUS_PENDING,
                "created_at": created,
                "order": start_order + added,
                "priority": CODEX_RECOVERY_PRIORITY,
                "session_id": source["session_id"],
                "title": source.get("title") or "Recupero Codex",
                "cwd": source.get("cwd"),
                "prompt": prompt,
                "attempts": 0,
                "not_before": None,
                "last_error": "Messaggio Codex fallito ripristinato automaticamente in coda.",
                "last_log": None,
                "fingerprint": source.get("fingerprint", {}),
                "provider": PROVIDER_CODEX,
                "source": source.get("source"),
                "source_key": source.get("source_key"),
                "jsonl_path": source.get("jsonl_path"),
                "allow_cwd_fallback": bool(source.get("allow_cwd_fallback")),
                "cwd_fallback": source.get("cwd_fallback"),
                "recovery_group": recovery_group,
                "recovery_sequence": sequence,
                **item_account_fields(source),
                **item_setting_overrides(source),
            }
        )
        added += 1
    return added


def prepare_codex_recovery_state(
    paths: Paths,
    codex_exe: Path,
    queue: dict[str, Any],
    state: dict[str, Any],
) -> None:
    if state.get("activation_id") and auto_continue_is_cancelled(paths.queue_file, state):
        update_auto_continue_state(
            state,
            "disabled",
            enabled=False,
            sending_started_at=None,
            next_check_in_seconds=None,
        )
        save_queue(paths.queue_file, queue)
        raise AutoContinueCancelled("Auto-continua disattivato prima del recupero Codex.")
    raw_plan = state.get("codex_recovery_plan")
    if not isinstance(raw_plan, dict):
        plan = codex_recovery_plan(
            codex_exe,
            state["session_id"],
            codex_home=paths.codex_home,
        )
        source_prompt = state.get("source_prompt")
        if (
            not plan.source_turn_ids
            and state.get("source_prompt_recorded") is False
            and isinstance(source_prompt, str)
            and source_prompt
        ):
            plan = CodexRecoveryPlan(
                prompt=source_prompt,
                kind="retry_failed_prompt",
                rollback_turn_ids=(),
                followup_prompts=(),
                source_turn_ids=(),
            )
        raw_plan = codex_recovery_plan_dict(plan)
        state["codex_recovery_plan"] = raw_plan
        state["prompt"] = plan.prompt
        state["action"] = plan.kind
        state["recovery_prompt_preview"] = truncate(plan.prompt, 180)
        state["recovery_followup_count"] = len(plan.followup_prompts)
        state["recovery_group"] = state.get("recovery_group") or f"codex-recovery-{uuid.uuid4()}"
        state["rollback_applied"] = False
        state["followups_queued"] = False
        save_queue(paths.queue_file, queue)

    prompt = raw_plan.get("prompt")
    if not isinstance(prompt, str) or not prompt:
        raise ValueError("Piano di recupero Codex privo del prompt iniziale.")
    state["prompt"] = prompt

    if state.get("retry_needs_rollback"):
        if state.get("activation_id") and auto_continue_is_cancelled(paths.queue_file, state):
            raise AutoContinueCancelled("Auto-continua disattivato prima del rollback Codex.")
        turn_id = rollback_latest_failed_codex_prompt(
            codex_exe,
            state["session_id"],
            prompt,
            codex_home=paths.codex_home,
        )
        state["retry_needs_rollback"] = False
        state["last_retry_rollback_turn_id"] = turn_id
        state["rollback_applied_at"] = now_utc()
        save_queue(paths.queue_file, queue)

    if not state.get("rollback_applied"):
        if state.get("activation_id") and auto_continue_is_cancelled(paths.queue_file, state):
            raise AutoContinueCancelled("Auto-continua disattivato prima del rollback Codex.")
        raw_ids = raw_plan.get("rollback_turn_ids")
        turn_ids = tuple(value for value in raw_ids if isinstance(value, str)) if isinstance(raw_ids, list) else ()
        apply_codex_rollback(
            codex_exe,
            state["session_id"],
            turn_ids,
            codex_home=paths.codex_home,
        )
        state["rollback_applied"] = True
        state["rollback_applied_at"] = now_utc()
        save_queue(paths.queue_file, queue)

    if not state.get("followups_queued"):
        if state.get("activation_id") and auto_continue_is_cancelled(paths.queue_file, state):
            raise AutoContinueCancelled("Auto-continua disattivato prima del ripristino della coda Codex.")
        raw_prompts = raw_plan.get("followup_prompts")
        prompts = [value for value in raw_prompts if isinstance(value, str) and value] if isinstance(raw_prompts, list) else []
        recovery_group = state.get("recovery_group")
        if not isinstance(recovery_group, str) or not recovery_group:
            recovery_group = f"codex-recovery-{uuid.uuid4()}"
            state["recovery_group"] = recovery_group
        added = enqueue_codex_recovery_followups(queue, state, prompts, recovery_group)
        state["followups_queued"] = True
        state["recovery_followup_count"] = len(prompts)
        state["recovery_followups_added"] = int(state.get("recovery_followups_added") or 0) + added
        save_queue(paths.queue_file, queue)


def set_recovery_after_limit(
    queue: dict[str, Any],
    item: dict[str, Any],
    result: RunResult,
    prompt_was_recorded: bool,
    poll_seconds: int,
) -> None:
    not_before = retry_time_after_limit(result, poll_seconds)
    queue["recovery"] = {
        "active": True,
        "created_at": now_utc(),
        "source_item_id": item.get("id"),
        "source_prompt_recorded": prompt_was_recorded,
        "source_prompt": item.get("prompt"),
        "session_id": item["session_id"],
        "title": item.get("title"),
        "cwd": item.get("cwd"),
        "fingerprint": item.get("fingerprint", {}),
        "provider": item.get("provider"),
        "source": item.get("source"),
        "source_key": item.get("source_key"),
        "jsonl_path": item.get("jsonl_path"),
        "attempts": 0,
        "not_before": not_before,
        "last_error": public_error_message(result.stderr or result.stdout),
        "last_log": item.get("last_log"),
        **item_account_fields(item),
        **item_setting_overrides(item),
    }
    if prompt_was_recorded:
        item["status"] = STATUS_RECOVERY
        item["not_before"] = None
        item["last_error"] = "Session limit: determino il recupero corretto prima di proseguire la coda."
    else:
        item["status"] = STATUS_PENDING
        item["not_before"] = None
        item["last_error"] = "Session limit prima della conferma: recupero il turno senza consumare il prompt successivo."


def complete_recovery(queue: dict[str, Any], recovery: dict[str, Any]) -> None:
    source_item_id = recovery.get("source_item_id")
    retried_source_prompt = recovery.get("action") == "retry_failed_prompt"
    if (recovery.get("source_prompt_recorded") or retried_source_prompt) and source_item_id:
        for item in queue.get("items", []):
            if item.get("id") == source_item_id:
                item["status"] = STATUS_DONE
                item["completed_at"] = now_utc()
                item["last_error"] = None
                item["not_before"] = None
                break
    queue["recovery"] = None


def find_chat_by_session(chats: list[Chat], session_id: str) -> Chat | None:
    return next(
        (chat for chat in chats if session_id in {chat.session_id, chat.logical_session_id, *chat.session_aliases}),
        None,
    )


def find_chat_for_item(chats: list[Chat], item: dict[str, Any]) -> Chat | None:
    if item.get("provider") != PROVIDER_CODEX:
        return None
    return next((chat for chat in chats if chat.session_id == item.get("session_id")), None)


def chat_execution_fields(chat: Chat) -> dict[str, Any]:
    return {
        "provider": chat.provider,
        "source": chat.source,
        "source_key": chat.source_key,
        "jsonl_path": str(chat.jsonl_path),
        "account_key": chat.account_key,
        "account_label": chat.account_label,
    }


def command_doctor(args: argparse.Namespace) -> int:
    paths = resolve_paths(args.windows_home, args.state_dir)
    executable = find_codex_executable(paths, args.codex)
    if executable is None:
        print("CLI Codex non trovato.")
        return 1
    version = run_codex_cli_command(executable, ["--version"], codex_home=paths.codex_home)
    account = active_codex_account(paths)
    tasks = discover_agent_chats(paths, executable)
    print((version.stdout or version.stderr).strip())
    print(f"Account: {account.label if account else 'non rilevato'}")
    print(f"Task: {len(tasks)} | Utilizzabili: {sum(task.can_queue for task in tasks)}")
    print(f"Coda: {paths.queue_file}")
    return 0 if account and version.returncode == 0 else 1


def command_list(args: argparse.Namespace) -> int:
    paths = resolve_paths(args.windows_home, args.state_dir)
    chats = discover_agent_chats(paths, find_codex_executable(paths, args.codex))
    if not chats:
        print("Nessuna task Codex trovata.")
        return 1
    print_chat_list(chats, args.limit)
    return 0


def command_add(args: argparse.Namespace) -> int:
    paths = resolve_paths(args.windows_home, args.state_dir)
    chats = discover_agent_chats(paths, find_codex_executable(paths, args.codex))
    chat = select_chat(args.chat, chats)
    account_error = account_mismatch_for_chat(paths, chat)
    if account_error:
        print(account_error)
        return 1
    if not chat.can_queue:
        print(
            "Questa chat/task e' solo visibile: il suo contesto non e' disponibile per l'invio."
        )
        return 1
    prompts = expand_items(args.items)
    if not prompts:
        print("Nessun messaggio da accodare.")
        return 1

    chat = remember_chat_account(paths, chat)
    fingerprint = settings_fingerprint(paths, chat)
    overrides = selected_setting_overrides(vars(args))
    available_at = known_limit_available_at(paths, chat)
    queue = load_queue(paths.queue_file)
    start_order = len(queue["items"])
    created = now_utc()
    for offset, prompt in enumerate(prompts):
        queue["items"].append(
            {
                "id": str(uuid.uuid4())[:8],
                "status": STATUS_PENDING,
                "created_at": created,
                "order": start_order + offset,
                "priority": int(args.priority),
                "session_id": chat.session_id,
                "title": chat.title,
                "cwd": chat.cwd,
                "prompt": prompt,
                "attempts": 0,
                "not_before": args.not_before,
                "limit_wait_until": available_at.isoformat() if available_at else None,
                "last_error": None,
                "last_log": None,
                "fingerprint": fingerprint,
                **overrides,
                **chat_execution_fields(chat),
            }
        )
    save_queue(paths.queue_file, queue)
    print(f"Accodati {len(prompts)} messaggi per chat {chat.session_id[:8]}: {chat.title}")
    print(f"Coda: {paths.queue_file}")
    return 0


def command_status(args: argparse.Namespace) -> int:
    paths = resolve_paths(args.windows_home, args.state_dir)
    queue = load_queue(paths.queue_file)
    recovery = active_recovery(queue)
    auto_continues = active_auto_continues(queue)
    if recovery:
        print(
            f"Recovery attiva: prossima azione '{truncate(recovery.get('recovery_prompt_preview') or recovery.get('prompt') or 'analisi automatica', 80)}' "
            f"chat={str(recovery.get('session_id', ''))[:8]} not_before={recovery.get('not_before')}"
        )
    for auto_continue in auto_continues:
        print(
            f"Auto-continua attivo: chat={str(auto_continue.get('session_id', ''))[:8]} "
            f"azione={auto_continue.get('action') or 'monitor'} not_before={auto_continue.get('not_before')}"
        )
    items = queue.get("items", [])
    if not items and not recovery and not auto_continues:
        print("Coda vuota.")
        return 0
    for index, item in enumerate(items, start=1):
        print(
            f"{index:>2}. {item.get('id')}  {item.get('status'):<8} "
            f"priority={item_priority(item)}  attempts={item.get('attempts', 0)}  chat={str(item.get('session_id', ''))[:8]}  "
            f"{truncate(item.get('title'), 38)}"
        )
        if args.verbose:
            print(f"    cwd: {item.get('cwd')}")
            print(f"    not_before: {item.get('not_before')}")
            print(f"    last_error: {truncate(item.get('last_error'), 140)}")
            print(f"    prompt: {truncate(item.get('prompt'), 140)}")
    return 0


def command_clear(args: argparse.Namespace) -> int:
    paths = resolve_paths(args.windows_home, args.state_dir)
    queue = load_queue(paths.queue_file)
    before = len(queue.get("items", []))
    if args.all:
        for auto_continue in active_auto_continues(queue):
            mark_auto_continue_cancelled(paths.queue_file, auto_continue)
        queue["items"] = []
        queue["recovery"] = None
        queue["auto_continue"] = None
        queue["auto_continues"] = []
    else:
        queue["items"] = [
            item
            for item in queue.get("items", [])
            if item.get("status") in {STATUS_PENDING, STATUS_RECOVERY}
        ]
    save_queue(paths.queue_file, queue, merge_auto_continues=not args.all)
    print(f"Rimossi {before - len(queue['items'])} elementi.")
    return 0


def command_remove(args: argparse.Namespace) -> int:
    paths = resolve_paths(args.windows_home, args.state_dir)
    queue = load_queue(paths.queue_file)
    before = len(queue.get("items", []))
    selector = args.item.lower()
    queue["items"] = [
        item
        for item in queue.get("items", [])
        if not str(item.get("id", "")).lower().startswith(selector)
    ]
    removed = before - len(queue["items"])
    save_queue(paths.queue_file, queue)
    print(f"Rimossi {removed} elementi.")
    return 0 if removed else 1


def command_reset(args: argparse.Namespace) -> int:
    paths = resolve_paths(args.windows_home, args.state_dir)
    queue = load_queue(paths.queue_file)
    changed = 0
    for item in queue.get("items", []):
        if args.item and item.get("id") != args.item:
            continue
        if item.get("status") in {STATUS_FAILED, STATUS_BLOCKED, STATUS_RECOVERY}:
            item["status"] = STATUS_PENDING
            item["last_error"] = None
            item["not_before"] = None
            changed += 1
    recovery = active_recovery(queue)
    if recovery and (not args.item or recovery.get("source_item_id") == args.item):
        queue["recovery"] = None
        changed += 1
    for auto_continue in active_auto_continues(queue):
        if args.item and auto_continue.get("session_id") != args.item:
            continue
        mark_auto_continue_cancelled(paths.queue_file, auto_continue)
        update_auto_continue_state(
            auto_continue,
            "disabled",
            enabled=False,
            disabled_at=now_utc(),
            sending_started_at=None,
            next_check_in_seconds=None,
        )
        changed += 1
    sync_auto_continue_legacy(queue)
    save_queue(paths.queue_file, queue)
    print(f"Riattivati {changed} elementi.")
    return 0


def command_check_settings(args: argparse.Namespace) -> int:
    paths = resolve_paths(args.windows_home, args.state_dir)
    queue = load_queue(paths.queue_file)
    chats = discover_agent_chats(paths)
    items = queue.get("items", [])
    if args.item:
        items = [item for item in items if item.get("id") == args.item]
    if not items:
        print("Nessun elemento trovato.")
        return 1
    exit_code = 0
    for item in items:
        chat = find_chat_for_item(chats, item)
        if chat is None:
            print(f"{item['id']}: chat non trovata")
            exit_code = 1
            continue
        diffs = compare_fingerprints(item["fingerprint"], settings_fingerprint(paths, chat))
        if diffs:
            print(f"{item['id']}: impostazioni cambiate")
            for diff in diffs:
                print(f"  - {diff}")
            exit_code = 1
        else:
            print(f"{item['id']}: impostazioni invariate")
    return exit_code


def seconds_until_ready(queue: dict[str, Any], default: int) -> int:
    waits: list[int] = []
    now = dt.datetime.now(UTC)
    recovery = active_recovery(queue)
    if recovery:
        not_before = parse_iso(recovery.get("not_before"))
        if not_before and not_before > now:
            waits.append(max(1, int((not_before - now).total_seconds())))
    for auto_continue in active_auto_continues(queue):
        not_before = parse_iso(auto_continue.get("not_before"))
        if not_before and not_before > now:
            waits.append(max(1, int((not_before - now).total_seconds())))
    for item in pending_items(queue):
        item_deadlines = [parse_iso(item.get(key)) for key in ("not_before", "limit_wait_until")]
        ready_at = max((deadline for deadline in item_deadlines if deadline is not None), default=now)
        if ready_at > now:
            waits.append(max(1, int((ready_at - now).total_seconds())))
    return min(waits) if waits else default


def command_import_legacy(args: argparse.Namespace) -> int:
    paths = resolve_paths(args.windows_home, args.state_dir)
    source = windows_to_local_path(args.source)
    if source.resolve() == paths.state_dir.resolve():
        raise ValueError("Scegli una cartella di origine diversa dallo stato attivo.")
    queue_source = source / QUEUE_FILE_NAME
    index_source = source / ACCOUNT_INDEX_FILE_NAME
    if not queue_source.is_file() and not index_source.is_file():
        raise ValueError("Nessuna coda o indice account trovato nella cartella di origine.")
    previous_queue = load_queue(queue_source)
    previous_index = load_durable_json_object(index_source, "Indice precedente") or {}
    accounts = {
        key: record for key, record in previous_index.get("accounts", {}).items()
        if isinstance(record, dict) and record.get("provider") == PROVIDER_CODEX
    }
    sessions = {
        key: record for key, record in previous_index.get("sessions", {}).items()
        if key.startswith("codex:local:") and isinstance(record, dict) and record.get("account_key") in accounts
    }
    queue = load_queue(paths.queue_file)
    existing_ids = {item["id"] for item in queue["items"]}
    items = [item for item in previous_queue["items"] if item["id"] not in existing_ids]
    for item in items:
        item["status"] = STATUS_BLOCKED
        item["last_error"] = "Importato dalla coda precedente. Verifica e riattiva manualmente."
    with account_index_lock(paths):
        index = load_account_index(paths)
        index["accounts"] = {**accounts, **index["accounts"]}
        index["sessions"] = {**sessions, **index["sessions"]}
        save_account_index(paths, index)
    queue["items"].extend(items)
    save_queue(paths.queue_file, queue)
    print(f"Importati {len(items)} elementi Codex da verificare. Auto-continua disattivato.")
    return 0


_RUNNER_LOCK = threading.RLock()


def command_run(args: argparse.Namespace) -> int:
    paths = resolve_paths(args.windows_home, args.state_dir)
    with _state_file_lock(_RUNNER_LOCK, paths.state_dir / "runner"):
        return run_queue(args, paths)


def run_queue(args: argparse.Namespace, paths: Paths) -> int:
    codex_exe = find_codex_executable(paths, args.codex)
    if codex_exe is None:
        print("CLI Codex non trovato. Esegui doctor per dettagli.")
        return 1

    if args.dry_run:
        queue = load_queue(paths.queue_file)
        recovery = active_recovery(queue)
        if recovery:
            print(f"Recupero in coda per {recovery['session_id']}")
        items = pending_items(queue)
        for item in items[:1] if args.once else items:
            print(item["id"], item["session_id"], truncate(item.get("prompt"), 200))
        return 0

    while True:
        queue = load_queue(paths.queue_file)
        # A stopped runner may have submitted the turn before exiting. Keep it
        # blocked until the user can inspect the transcript.
        uncertain = [item for item in queue["items"] if item.get("status") == "running"]
        for item in uncertain:
            item["status"] = STATUS_BLOCKED
            item["last_error"] = "Invio interrotto. Verifica la task prima di riattivare."
        recovery = active_recovery(queue)
        if recovery and recovery.pop("sending", False):
            recovery["blocked"] = True
            recovery["last_error"] = "Recupero interrotto. Verifica la task prima di riattivare."
            uncertain.append(recovery)
        for state in active_auto_continues(queue):
            if state.get("status") == "sending":
                update_auto_continue_state(state, "blocked", enabled=False, last_error="Invio interrotto. Verifica la task.")
                uncertain.append(state)
        if uncertain:
            save_queue(paths.queue_file, queue)
        if recovery:
            if recovery.get("blocked"):
                print(f"Recovery bloccata: {recovery.get('last_error')}")
                return 1
            if not recovery_ready(recovery):
                wait_seconds = seconds_until_ready(queue, args.poll_seconds)
                pending_prompt = truncate(recovery.get("prompt") or RECOVERY_PROMPT, 80)
                if args.once:
                    print(f"Recovery in attesa. Prossimo '{pending_prompt}' tra circa {wait_seconds}s.")
                    return RATE_LIMIT_EXIT
                print(f"Recovery in attesa: prossimo '{pending_prompt}' tra circa {wait_seconds}s.")
                time.sleep(min(wait_seconds, args.poll_seconds))
                continue

            item = recovery_as_item(recovery)
            chats = discover_agent_chats(paths, codex_exe)
            chat = find_chat_for_item(chats, item)
            if chat is None:
                recovery["blocked"] = True
                recovery["last_error"] = "Chat non trovata durante recovery"
                save_queue(paths.queue_file, queue)
                return 1

            diffs = compare_fingerprints(item["fingerprint"], settings_fingerprint(paths, chat))
            if diffs and not args.ignore_settings_change:
                recovery["blocked"] = True
                recovery["last_error"] = "Impostazioni cambiate: " + "; ".join(diffs)
                save_queue(paths.queue_file, queue)
                print("Recovery bloccata: impostazioni della chat cambiate.")
                for diff in diffs:
                    print(f"  - {diff}")
                return CONFIG_CHANGED_EXIT

            account_error = execution_block_reason(paths, chat, item)
            if account_error:
                recovery["blocked"] = True
                recovery["last_error"] = account_error
                save_queue(paths.queue_file, queue)
                print(f"Recovery bloccata: {account_error}")
                return 1

            try:
                prepare_codex_recovery_state(paths, codex_exe, queue, recovery)
            except (OSError, subprocess.SubprocessError, ValueError) as exc:
                recovery["blocked"] = True
                recovery["last_error"] = public_error_message(exc, "Preparazione recupero non riuscita.")
                save_queue(paths.queue_file, queue)
                return 1
            item = recovery_as_item(recovery)

            print(f"Recovery: invio '{truncate(item['prompt'], 80)}' a chat {item['session_id'][:8]}")
            recovery["attempts"] = int(recovery.get("attempts", 0)) + 1
            recovery["sending"] = True
            save_queue(paths.queue_file, queue)
            run_started_at = dt.datetime.now(UTC) - dt.timedelta(seconds=5)
            try:
                result = run_codex(paths, codex_exe, item, args.timeout)
            except subprocess.TimeoutExpired:
                recovery.pop("sending", None)
                recovery["blocked"] = True
                recovery["last_error"] = f"Timeout recovery dopo {args.timeout}s"
                save_queue(paths.queue_file, queue)
                return 1
            except (OSError, SystemExit) as exc:
                recovery.pop("sending", None)
                recovery["blocked"] = True
                recovery["last_error"] = public_error_message(exc, "Recovery non riuscita.")
                save_queue(paths.queue_file, queue)
                return 1

            recovery.pop("sending", None)
            recovery["last_log"] = write_run_log(paths, item, result)
            if result.returncode == 0:
                missing_prompt_error = prompt_missing_after_success(paths, item, run_started_at)
                if missing_prompt_error:
                    recovery["blocked"] = True
                    recovery["last_error"] = missing_prompt_error
                    save_queue(paths.queue_file, queue)
                    print(f"Recovery bloccata: {missing_prompt_error}")
                    return 1
                complete_recovery(queue, recovery)
                save_queue(paths.queue_file, queue)
                print(f"Recovery completata con '{truncate(item['prompt'], 80)}'. Log: {item.get('last_log') or recovery.get('last_log')}")
                if args.once:
                    return 0
                continue

            if result.rate_limited:
                recovery["last_error"] = public_error_message(
                    result.stderr or result.stdout,
                    "Recovery non confermata dal provider.",
                )
                recovery["not_before"] = retry_time_after_limit(result, args.poll_seconds)
                recovery["retry_needs_rollback"] = True
                save_queue(paths.queue_file, queue)
                print(f"Session limit ancora attivo. Prossimo '{truncate(item['prompt'], 80)}' dopo: {recovery['not_before']}")
                if args.once:
                    return RATE_LIMIT_EXIT
                time.sleep(args.poll_seconds)
                continue

            recovery["blocked"] = True
            recovery["last_error"] = public_error_message(
                result.stderr or result.stdout,
                "Recovery non riuscita.",
            )
            source_item_id = recovery.get("source_item_id")
            for queued_item in queue.get("items", []):
                if queued_item.get("id") == source_item_id:
                    queued_item["status"] = STATUS_BLOCKED
                    queued_item["last_error"] = recovery["last_error"]
                    break
            save_queue(paths.queue_file, queue)
            print(f"Recovery fallita. Log: {recovery.get('last_log')}")
            return result.returncode or 1

        auto_continue = active_auto_continue(queue)
        if (
            auto_continue
            and auto_continue.get("status") == "monitoring"
            and not auto_continue_ready(auto_continue)
            and any(item_ready(item) for item in pending_items(queue))
        ):
            auto_continue = None
        if auto_continue:
            if not auto_continue_ready(auto_continue):
                wait_seconds = seconds_until_ready(queue, args.poll_seconds)
                update_auto_continue_state(
                    auto_continue,
                    auto_continue.get("status") or "waiting_limit",
                    last_check_at=now_utc(),
                    next_check_in_seconds=wait_seconds,
                )
                save_queue(paths.queue_file, queue)
                action_label = auto_continue.get("recovery_prompt_preview") or (
                    RECOVERY_PROMPT
                )
                if args.once:
                    print(f"Auto-continua in attesa. Prossima azione '{truncate(str(action_label), 80)}' tra circa {wait_seconds}s.")
                    return RATE_LIMIT_EXIT
                print(f"Auto-continua in attesa: prossima azione '{truncate(str(action_label), 80)}' tra circa {wait_seconds}s.")
                time.sleep(min(wait_seconds, args.poll_seconds))
                continue

            item = auto_continue_as_item(auto_continue)
            chats = discover_agent_chats(paths, codex_exe)
            chat = find_chat_for_item(chats, item)
            if chat is None:
                update_auto_continue_state(
                    auto_continue,
                    "blocked",
                    enabled=False,
                    last_error="Chat non trovata per auto-continua",
                )
                save_queue(paths.queue_file, queue)
                if args.once:
                    return 1
                continue

            diffs = compare_fingerprints(item["fingerprint"], settings_fingerprint(paths, chat))
            if diffs and not args.ignore_settings_change:
                update_auto_continue_state(
                    auto_continue,
                    "blocked",
                    enabled=False,
                    last_error="Impostazioni cambiate: " + "; ".join(diffs),
                )
                save_queue(paths.queue_file, queue)
                print("Auto-continua bloccato: impostazioni della chat cambiate.")
                for diff in diffs:
                    print(f"  - {diff}")
                if args.once:
                    return CONFIG_CHANGED_EXIT
                continue

            account_error = execution_block_reason(paths, chat, item)
            if account_error:
                update_auto_continue_state(
                    auto_continue,
                    "blocked",
                    enabled=False,
                    last_error=account_error,
                    sending_started_at=None,
                    next_check_in_seconds=None,
                )
                save_queue(paths.queue_file, queue)
                print(f"Auto-continua bloccato: {account_error}")
                if args.once:
                    return 1
                continue

            if (
                auto_continue.get("monitor_limit", True)
                and auto_continue.get("status") in {"armed", "monitoring"}
            ):
                reset_at = latest_rate_limit_reset_from_chat(chat)
                if reset_at is None:
                    next_check = (
                        dt.datetime.now(UTC) + dt.timedelta(seconds=args.poll_seconds)
                    ).replace(microsecond=0).isoformat()
                    update_auto_continue_state(
                        auto_continue,
                        "monitoring",
                        not_before=next_check,
                        last_check_at=now_utc(),
                        next_check_in_seconds=args.poll_seconds,
                        last_error=None,
                    )
                    save_queue(paths.queue_file, queue)
                    print("Auto-continua armato: nessun limite attivo rilevato, non invio nulla.")
                    if args.once:
                        return RATE_LIMIT_EXIT
                    continue
                ready_at = reset_at + dt.timedelta(seconds=RATE_LIMIT_RESET_DELAY_SECONDS)
                update_auto_continue_state(
                    auto_continue,
                    "waiting_limit",
                    not_before=ready_at.astimezone().replace(microsecond=0).isoformat(),
                    last_check_at=now_utc(),
                    next_check_in_seconds=max(1, int((ready_at - local_now()).total_seconds())),
                    last_error="Usage limit attivo: attendo il reset e il margine di sicurezza.",
                )
                save_queue(paths.queue_file, queue)
                continue

            try:
                prepare_codex_recovery_state(paths, codex_exe, queue, auto_continue)
            except AutoContinueCancelled as exc:
                print(str(exc))
                if args.once:
                    return 0
                continue
            except (OSError, subprocess.SubprocessError, ValueError) as exc:
                error = public_error_message(exc, "Preparazione auto-continua Codex non riuscita.")
                update_auto_continue_state(auto_continue, "blocked", enabled=False, last_error=error)
                save_queue(paths.queue_file, queue)
                if args.once:
                    return 1
                continue
            item = auto_continue_as_item(auto_continue)

            action_preview = auto_continue.get("recovery_prompt_preview") or truncate(item["prompt"], 80)
            print(f"Auto-continua: eseguo '{action_preview}' sulla chat {item['session_id'][:8]}")
            update_auto_continue_state(
                auto_continue,
                "sending",
                attempts=int(auto_continue.get("attempts", 0)) + 1,
                sending_started_at=now_utc(),
                last_check_at=now_utc(),
                next_check_in_seconds=None,
                last_error=None,
                not_before=None,
            )
            save_queue(paths.queue_file, queue)
            if not auto_continue.get("enabled"):
                print("Auto-continua disattivato prima dell'invio: nessuna azione eseguita.")
                if args.once:
                    return 0
                continue
            run_started_at = dt.datetime.now(UTC) - dt.timedelta(seconds=5)
            try:
                result = run_codex(paths, codex_exe, item, args.timeout)
            except subprocess.TimeoutExpired:
                update_auto_continue_state(
                    auto_continue,
                    "failed",
                    enabled=False,
                    last_error=f"Timeout auto-continua dopo {args.timeout}s",
                )
                save_queue(paths.queue_file, queue)
                if args.once:
                    return 1
                continue
            except (OSError, SystemExit) as exc:
                update_auto_continue_state(
                    auto_continue,
                    "failed",
                    enabled=False,
                    last_error=public_error_message(exc, "Auto-continua non riuscita."),
                )
                save_queue(paths.queue_file, queue)
                if args.once:
                    return 1
                continue

            auto_continue["last_log"] = write_run_log(paths, item, result)
            if result.returncode == 0:
                missing_prompt_error = prompt_missing_after_success(paths, item, run_started_at)
                if missing_prompt_error:
                    update_auto_continue_state(
                        auto_continue,
                        "blocked",
                        enabled=False,
                        last_error=missing_prompt_error,
                        sending_started_at=None,
                        next_check_in_seconds=None,
                    )
                    save_queue(paths.queue_file, queue)
                    print(f"Auto-continua bloccato: {missing_prompt_error}")
                    if args.once:
                        return 1
                    continue
                combined_output = f"{result.stdout}\n{result.stderr}"
                if is_permission_wait_text(combined_output):
                    update_auto_continue_state(
                        auto_continue,
                        "blocked_permission",
                        enabled=False,
                        last_error=public_error_message(
                            combined_output,
                            "Auto-continua non confermata dal provider.",
                        ),
                        sending_started_at=None,
                        next_check_in_seconds=None,
                    )
                    save_queue(paths.queue_file, queue)
                    print(f"Auto-continua bloccato: il provider richiede approvazione. Log: {auto_continue.get('last_log')}")
                    if args.once:
                        return 1
                    continue
                update_auto_continue_state(
                    auto_continue,
                    "done",
                    enabled=False,
                    completed_at=now_utc(),
                    last_error=None,
                    not_before=None,
                    next_check_in_seconds=None,
                )
                save_queue(paths.queue_file, queue)
                print(f"Auto-continua completato. Log: {auto_continue.get('last_log')}")
                if args.once:
                    return 0
                continue

            if result.rate_limited:
                update_auto_continue_state(
                    auto_continue,
                    "waiting_limit",
                    last_error=public_error_message(
                        result.stderr or result.stdout,
                        "Auto-continua non confermata dal provider.",
                    ),
                    not_before=retry_time_after_limit(result, args.poll_seconds),
                    sending_started_at=None,
                    next_check_in_seconds=None,
                    last_check_at=now_utc(),
                    retry_needs_rollback=True,
                )
                save_queue(paths.queue_file, queue)
                print(f"Session limit ancora attivo. Auto-continua dopo: {auto_continue['not_before']}")
                if args.once:
                    return RATE_LIMIT_EXIT
                continue

            update_auto_continue_state(
                auto_continue,
                "failed",
                enabled=False,
                last_error=public_error_message(
                    result.stderr or result.stdout,
                    "Auto-continua non riuscita.",
                ),
                sending_started_at=None,
            )
            save_queue(paths.queue_file, queue)
            print(f"Auto-continua fallito. Log: {auto_continue.get('last_log')}")
            if args.once:
                return result.returncode or 1
            continue

        candidates = [item for item in pending_items(queue) if item_ready(item)]
        if not candidates:

            if not pending_items(queue) and not active_auto_continue(queue):
                print("Coda completata.")
                return 0
            wait_seconds = seconds_until_ready(queue, args.poll_seconds)
            if args.once:
                print(f"Nessun elemento pronto. Prossimo controllo tra circa {wait_seconds}s.")
                return RATE_LIMIT_EXIT
            print(f"In attesa: prossimo elemento tra circa {wait_seconds}s.")
            time.sleep(min(wait_seconds, args.poll_seconds))
            continue

        item = candidates[0]
        chats = discover_agent_chats(paths, codex_exe)
        chat = find_chat_for_item(chats, item)
        if chat is None:
            item["status"] = STATUS_FAILED
            item["last_error"] = "Chat non trovata"
            save_queue(paths.queue_file, queue)
            return 1

        diffs = compare_fingerprints(item["fingerprint"], settings_fingerprint(paths, chat))
        if diffs and not args.ignore_settings_change:
            item["status"] = STATUS_BLOCKED
            item["last_error"] = "Impostazioni cambiate: " + "; ".join(diffs)
            save_queue(paths.queue_file, queue)
            print(f"Bloccato {item['id']}: impostazioni della chat cambiate.")
            for diff in diffs:
                print(f"  - {diff}")
            return CONFIG_CHANGED_EXIT

        account_error = execution_block_reason(paths, chat, item)
        if account_error:
            item["status"] = STATUS_BLOCKED
            item["last_error"] = account_error
            save_queue(paths.queue_file, queue)
            print(f"Bloccato {item['id']}: {account_error}")
            return 1

        available_at = known_limit_available_at(paths, chat)
        if available_at:
            deadline = available_at.isoformat()
            for pending in pending_items(queue):
                if pending.get("account_key") == item.get("account_key"):
                    pending["limit_wait_until"] = deadline
            save_queue(paths.queue_file, queue)
            print(f"Limite Codex attivo. Coda in attesa fino a {deadline}.")
            if args.once:
                return RATE_LIMIT_EXIT
            continue

        print(f"Invio {item['id']} a chat {item['session_id'][:8]}: {truncate(item.get('title'), 60)}")
        item.pop("limit_wait_until", None)
        item["attempts"] = int(item.get("attempts", 0)) + 1
        item["status"] = "running"
        save_queue(paths.queue_file, queue)
        run_started_at = dt.datetime.now(UTC) - dt.timedelta(seconds=5)
        try:
            result = run_codex(paths, codex_exe, item, args.timeout)
        except subprocess.TimeoutExpired:
            item["status"] = STATUS_FAILED
            item["last_error"] = f"Timeout dopo {args.timeout}s"
            save_queue(paths.queue_file, queue)
            return 1
        except (OSError, SystemExit) as exc:
            item["status"] = STATUS_FAILED
            item["last_error"] = public_error_message(exc, "Invio non riuscito.")
            save_queue(paths.queue_file, queue)
            return 1

        item["last_log"] = write_run_log(paths, item, result)
        if result.returncode == 0:
            missing_prompt_error = prompt_missing_after_success(paths, item, run_started_at)
            if missing_prompt_error:
                item["status"] = STATUS_FAILED
                item["last_error"] = missing_prompt_error
                save_queue(paths.queue_file, queue)
                print(f"Errore provider su {item['id']}: {missing_prompt_error}")
                return 1
            item["status"] = STATUS_DONE
            item["completed_at"] = now_utc()
            item["last_error"] = None
            save_queue(paths.queue_file, queue)
            print(f"Completato {item['id']}. Log: {item['last_log']}")
            if args.once:
                return 0
            continue

        if result.rate_limited:
            prompt_was_recorded = item_prompt_recorded_after(paths, item, run_started_at)
            set_recovery_after_limit(queue, item, result, prompt_was_recorded, args.poll_seconds)
            save_queue(paths.queue_file, queue)
            print(
                "Session limit rilevato. Prima della coda determinero' il recupero corretto "
                f"dopo: {queue['recovery']['not_before']}"
            )
            if args.once:
                return RATE_LIMIT_EXIT
            time.sleep(args.poll_seconds)
            continue

        item["status"] = STATUS_FAILED
        item["last_error"] = public_error_message(
            result.stderr or result.stdout,
            "Invio non riuscito.",
        )
        save_queue(paths.queue_file, queue)
        print(f"Errore provider su {item['id']}. Log: {item['last_log']}")
        return result.returncode or 1


def add_common_options(parser: argparse.ArgumentParser, suppress_default: bool = False) -> None:
    default: Any = argparse.SUPPRESS if suppress_default else None
    parser.add_argument("--windows-home", default=default, help="Home Windows da usare, es. C:\\Users\\me")
    parser.add_argument(
        "--state-dir",
        default=default,
        help="Cartella stato/coda. Default: <windows-home>/.codex-queue",
    )
    parser.add_argument("--codex", default=default, help="Percorso esplicito al CLI codex")


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="codex-queue",
        description="Coda locale e auto-continua per task Codex.",
    )
    add_common_options(parser)
    sub = parser.add_subparsers(dest="command", required=True)

    doctor = sub.add_parser("doctor", help="Verifica ambiente, CLI e chat/task")
    add_common_options(doctor, suppress_default=True)
    doctor.set_defaults(func=command_doctor)

    list_cmd = sub.add_parser("list", help="Lista task Codex selezionabili")
    add_common_options(list_cmd, suppress_default=True)
    list_cmd.add_argument("--limit", type=int, default=25)
    list_cmd.set_defaults(func=command_list)

    add = sub.add_parser("add", help="Accoda messaggi in ordine")
    add_common_options(add, suppress_default=True)
    add.add_argument("--chat", help="Numero/list selector/session id/titolo/cwd")
    add.add_argument("--not-before", help="ISO datetime prima del quale non inviare")
    add.add_argument("--priority", type=int, default=100, help="Priorita' coda: numero piu' basso = prima")
    add.add_argument("--model-override", help="Modello da usare al posto di quello della chat/task")
    add.add_argument("--effort-level-override", help="Effort da usare al posto di quello della chat/task")
    add.add_argument(
        "--sandbox-mode-override",
        choices=sorted(VALID_CODEX_SANDBOX_MODES),
        help="Sandbox Codex da usare al posto di quella della task",
    )
    add.add_argument(
        "--approval-policy-override",
        choices=sorted(VALID_CODEX_APPROVAL_POLICIES),
        help="Approval policy Codex da usare al posto di quella della task",
    )
    add.add_argument("items", nargs="*", help="Messaggi in ordine. Usa @file.md per leggere un file, - per stdin.")
    add.set_defaults(func=command_add)

    migrate = sub.add_parser("import-legacy", help="Importa le voci Codex da una cartella di stato precedente")
    add_common_options(migrate, suppress_default=True)
    migrate.add_argument("source")
    migrate.set_defaults(func=command_import_legacy)

    status = sub.add_parser("status", help="Mostra la coda")
    add_common_options(status, suppress_default=True)
    status.add_argument("-v", "--verbose", action="store_true")
    status.set_defaults(func=command_status)

    run = sub.add_parser("run", help="Processa la coda e ritenta dopo rate/session limit")
    add_common_options(run, suppress_default=True)
    run.add_argument("--once", action="store_true", help="Un solo tentativo/controllo, poi esce")
    run.add_argument("--dry-run", action="store_true", help="Mostra cosa invierebbe senza chiamare il provider")
    run.add_argument("--poll-seconds", type=int, default=300, help="Secondi tra tentativi durante rate limit")
    run.add_argument("--timeout", type=int, default=21600, help="Timeout per singolo messaggio")
    run.add_argument("--ignore-settings-change", action="store_true", help="Invia anche se le impostazioni sono cambiate")
    run.set_defaults(func=command_run)

    check = sub.add_parser("check-settings", help="Controlla fingerprint impostazioni per elementi in coda")
    add_common_options(check, suppress_default=True)
    check.add_argument("item", nargs="?")
    check.set_defaults(func=command_check_settings)

    reset = sub.add_parser("reset", help="Riporta failed/blocked a pending")
    add_common_options(reset, suppress_default=True)
    reset.add_argument("item", nargs="?")
    reset.set_defaults(func=command_reset)

    remove = sub.add_parser("remove", help="Rimuove un singolo elemento per id/prefisso")
    add_common_options(remove, suppress_default=True)
    remove.add_argument("item")
    remove.set_defaults(func=command_remove)

    clear = sub.add_parser("clear", help="Rimuove elementi completati/falliti/bloccati")
    add_common_options(clear, suppress_default=True)
    clear.add_argument("--all", action="store_true", help="Svuota tutta la coda, inclusi pending")
    clear.set_defaults(func=command_clear)

    return parser


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    return int(args.func(args))


def settings_fingerprint(paths: Paths, chat: Chat) -> dict[str, Any]:
    setting_paths = candidate_codex_settings_files(paths, chat.cwd)
    files = []
    for path in setting_paths:
        exists = path.exists()
        files.append(
            {
                "path": str(path),
                "exists": exists,
                "sha256": sha256_file(path) if exists else None,
            }
        )
    return {
        "created_at": now_utc(),
        "provider": PROVIDER_CODEX,
        "session_id": chat.logical_session_id or chat.session_id,
        "physical_session_id": chat.session_id,
        "cwd": chat.cwd,
        "jsonl_path": str(chat.jsonl_path),
        "account": {
            "key": chat.account_key,
            "label": chat.account_label,
            "status": chat.account_status,
        },
        "effective": {
            "model": real_model_value(chat.model),
            "effortLevel": chat.effort_level,
            "sandboxMode": chat.sandbox_mode or chat.permission_mode,
            "approvalPolicy": chat.approval_policy,
        },
        "files": files,
    }


if __name__ == "__main__":
    raise SystemExit(main())
