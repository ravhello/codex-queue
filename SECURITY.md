# Security

Codex Queue serves a local dashboard on loopback. Processes running under
your user account can access queue prompts and logs. Keep the state directory
private and avoid forwarding the dashboard to the network.

The runner uses the authentication in the selected Codex store and clears
external API key and API URL overrides from its subprocess environment. It
checks the account, workspace and task settings before sending or recovering
a prompt. The dashboard reads task history and uses Codex commands for
explicit sends, recovery and linked account lifecycle changes.

Please report security issues through
[GitHub private vulnerability reporting](https://github.com/ravhello/codex-queue/security/advisories/new).
Use synthetic transcripts and redact paths, credentials and prompt contents.
