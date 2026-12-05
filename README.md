# Codex Queue

![Codex Queue icon](codex_queue/assets/codex-queue-128.png)

Queue prompts for existing Codex tasks, wait for usage limits to reset, and resume
interrupted work. Codex Queue runs locally and uses your signed-in Codex CLI.

![Codex Queue dashboard with synthetic tasks](docs/assets/dashboard.png)

## Quick start

Requires Python 3.10+ and the Codex CLI signed into ChatGPT on the same machine
as the tasks. Use Windows Python for Windows Codex tasks, or run the dashboard
inside WSL for tasks stored in that distribution.

```sh
git clone https://github.com/ravhello/codex-queue.git
cd codex-queue
python -m pip install .
codex-queue doctor
codex-queue-web
```

Open [http://127.0.0.1:8765/](http://127.0.0.1:8765/). Launch the dashboard
when you need it. Keep the server running for the queue or auto-continue to
operate. The browser tab can be closed. **Stop** pauses the runner for the
current dashboard session, and **Start runner** resumes it.

- Pick an existing task, check its last message, and add prompts in order.
  Separate multiple prompts with a line containing only `---`.
- The default uses the task's saved model, effort, sandbox and approval policy
  when available. Change them per submission in the composer.
- Enable auto-continue on individual tasks to watch for a recorded usage
  limit. Multiple tasks can be watched at once.
- Recovery waits for the recorded reset plus one minute. It retries an
  unprocessed text prompt or sends `continua` after interrupted work.
  Remaining failed prompts keep their original order.
- The usage panel displays the latest recorded reset and account snapshot.
  Dates and times follow the browser's regional settings. Italian browsers
  show Italian labels. `?lang=en` or `?lang=it` changes the language for that tab.

## CLI

```sh
codex-queue list
codex-queue add --chat TASK_ID "First prompt" "Second prompt"
codex-queue status
codex-queue run
```

Set `CODEX_HOME` to select a different local Codex store. Use `--state-dir`
or `CODEX_QUEUE_STATE` to keep queues separate. The default private state
folder is `.codex-queue` under the user profile.

## Migrating from the previous release

```powershell
codex-queue import-legacy "$env:USERPROFILE\.claude-vscode-queue"
```

Use the old state folder that contains `queue.json` or `accounts.json`
(`.claude-vscode-queue` or `.claude-codex-queue`). The command copies Codex
items and account associations. Imported items are blocked until you review
and reset them. Existing recovery, auto-continue and linked deletion state
stay in the original folder. Resending an imported item is a manual decision.

## Account copies

When a task is associated with a different Codex account, **Copy to active
ChatGPT account** uses Codex's fork operation and records the local link.
Archive, restore and delete propagate to linked copies when their owning
account becomes available. This operates on local Codex stores and is not
a general sync service for ChatGPT conversations.

Codex Queue is an independent project. It uses Codex interfaces and local
metadata that can change between CLI releases.

[Architecture](docs/ARCHITECTURE.md) · [Changelog](CHANGELOG.md) · [MIT License](LICENSE)
