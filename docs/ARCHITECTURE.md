# Architecture

- `codex_queue.app` discovers tasks through the local session index, read-only
  SQLite and JSONL transcripts. It owns queue persistence, settings checks,
  usage snapshots and the runner.
- `codex_queue.web` serves the loopback dashboard and supervises the runner.
  Task list and quota refreshes never issue prompts. Usage refresh uses
  transcript data without starting another Codex app-server.
- The runner calls `codex exec resume` with the original session ID and working
  directory. Prompt text travels through stdin. Success requires a matching
  user event in the transcript. A per-state runner lock prevents concurrent
  consumers; per-write merging preserves queue additions made during a send.
- Recovery reads turns through Codex app-server, checks the task and account,
  and records a recovery plan before rolling back failed, unprocessed turns.
  Failed turns with non-text input need manual attention.
- Account copies use Codex fork and lifecycle commands. The account index
  tracks ownership and the relationships between local copies. Discovery
  uses read-only SQLite access and deduplicates linked copies for display.
