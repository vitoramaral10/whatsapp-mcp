# Changelog

Notable changes, newest first. The format follows [Keep a Changelog](https://keepachangelog.com),
and versions follow [Semantic Versioning](https://semver.org).

## [Unreleased]

### Added
- MCP 2026-07-28: a client that can ask its user (form elicitation) is asked to confirm, through
  `input_required`, before `send_message`, `send_file`, `send_audio_message`, `edit_message` and
  `delete_message`; a refusal sends nothing. Clients without elicitation, and older protocol versions,
  work as before. `WHATSAPP_CONFIRM_SENDS=false` turns the question off.
- Every tool declares the four MCP annotations (`readOnlyHint`, `destructiveHint`, `idempotentHint`,
  `openWorldHint`); before, none did, so every tool read as destructive.
- `server/discover` and `tools/list` say they may be cached for an hour by anyone (`ttlMs`, `cacheScope: public`);
  the server's title is `WhatsApp`.
- MCP skills (`io.modelcontextprotocol/skills`): three guides built into the binary and served as
  `skill://` resources: `read-chats` (find a chat and read it), `catch-up` (summarize a period) and
  `reply-with-care` (send, react, edit or delete only when asked, to the right chat). Listed in
  `skills/list` and `resources/list`, public for an hour.
- MCP tasks (`io.modelcontextprotocol/tasks`): `download_media` runs as a task for a client that
  declares the extension, and then waits for a voice note's transcript instead of returning
  `transcription_pending`. Results stay for 90 minutes; at most 8 tasks run at once. Other clients
  get the same synchronous call as before.

### Changed
- Bad arguments (a malformed recipient or date, a file name without an extension) are a tool error
  with the message, like any other failure, instead of a JSON-RPC invalid_params error.
- `rmcp` 3.10 at least.

## [0.3.1] - 2026-11-15

### Security
- `opus` 0.4 links libopus through the maintained `opusic-sys` instead of the unmaintained `audiopus_sys`
  (RUSTSEC-2026-0150).

## [0.3.0] - 2026-11-15

### Added
- `return_upload_url` in `send_file` and `send_audio_message`: a one-shot URL the client PUTs
  a file from its own disk to (`curl -T`), sent when the upload completes. Served on its own
  listener (`WHATSAPP_UPLOAD_URL`, `WHATSAPP_UPLOAD_PORT`). The tool descriptions now steer away
  from typing files out as `content_base64`.
- Unread counts in `list_chats` (`unread_only`), `mark_chat_read`, `send_reaction` and `get_digest`.
- `edit_message` and `delete_message` for messages you sent.
- Voice notes are transcribed as they arrive, and transcripts are stored as the message text.
- Message IDs in every listing; send tools return the new message's ID.
- CI (fmt, clippy, tests, Docker build), security policy, compose and `.env` examples.

### Changed
- Semantic search embeds each message with up to 4 earlier messages of its conversation (within
  2 hours), so short replies are found by what they answer; neighbouring hits of one conversation
  collapse into one. Existing vectors are dropped once on upgrade and re-embedded in the background.
- The repository is no longer a GitHub fork of lharries/whatsapp-mcp; the credit stays in the
  README and the license.
- The REST API honours `WHATSAPP_READ_ONLY` and `WHATSAPP_ALLOWED_CHATS`, and listens on
  `WHATSAPP_API_HOST` (defaults to `MCP_HOST`).
- Every tool failure is a tool error (`isError: true`) with `{"success": false, "message": ...}`;
  malformed arguments (bad dates, invalid recipients, unknown `sort_by`) are protocol errors.
- Recipients are validated: 8–15 digits, or a JID on `s.whatsapp.net`, `g.us` or `lid`. A bad
  `WHATSAPP_ALLOWED_CHATS` entry stops startup instead of being ignored.
- `limit` is capped at 200, context at 50 and digest sizes at 100.
- Polls, locations, contacts, invites, events and view-once media are stored with a `[poll]`,
  `[location]`, `[contact]`, `[group invite]`, `[event]` or `[view-once]` prefix.
- `send_file` takes an optional `caption`; base64 uploads accept data URLs and must stay under
  about 3 MB (larger files go through `media_path`).
- Audio over 30 minutes or 100 MiB, and files to send over 100 MiB, are refused.
- The server announces itself as `whatsapp-mcp` with its version and usage instructions.
- Release builds unwind on panic, so a decoder panic on a malformed file fails that call
  instead of the whole server.

### Fixed
- Expired media is requested from the phone with the right address, and only when the CDN
  refuses the file.
- A redelivered message no longer undoes an edit, a deletion or a transcript, and no longer
  drops its stored media fields or its embedding; media fields move as one set.
- Downloads are streamed to a temporary file and renamed when complete, so a partial file is
  never served.
- The client shuts down cleanly on SIGTERM, flushing its session state. A logged-out session
  is logged as such and the history stays readable, instead of a restart loop.
- Message context keeps neighbours sent in the same second, in order, and each message is
  listed once.
- Sender names, contact chats and last interactions match senders stored by number.
- Hybrid search ranks deterministically; vectors of another model are ignored.
- Merging a LID chat keeps the real name, read marks and edited or transcribed text.
- Auto-transcription no longer starves on failed notes or stops for a whisper outage.
- Faster unread counts and contact lookups through new indexes.

### Security
- `rmcp` 3.10, which fixes RUSTSEC-2026-0462.

## [0.2.0] - 2026-11-03

### Changed
- **Breaking:** the lharries/whatsapp-mcp Go bridge and Python MCP server are replaced by one static Rust binary
  in a `FROM scratch` image. The history store keeps its schema; the device must be paired again.

### Added
- Hybrid search (embeddings + FTS5), mentions, replies, recovery of expired media, chat allowlist
  and read-only mode.

## 2026-09-04

- Docker deployment of the lharries/whatsapp-mcp Go bridge and Python server, on which this
  project started.

[Unreleased]: https://github.com/vitoramaral10/whatsapp-mcp/compare/v0.3.1...HEAD
[0.3.1]: https://github.com/vitoramaral10/whatsapp-mcp/compare/v0.3.0...v0.3.1
[0.3.0]: https://github.com/vitoramaral10/whatsapp-mcp/compare/v0.2.0...v0.3.0
[0.2.0]: https://github.com/vitoramaral10/whatsapp-mcp/releases/tag/v0.2.0
