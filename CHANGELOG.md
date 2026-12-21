# Changelog

Notable changes, newest first. The format follows [Keep a Changelog](https://keepachangelog.com),
and versions follow [Semantic Versioning](https://semver.org).

## [Unreleased]

### Added
- `WHISPER_MODEL`: transcribes through an OpenAI-compatible `/v1/audio/transcriptions` with that
  model (Mistral's Voxtral, for one) instead of whisper.cpp's `/inference`. Unset, nothing changes.
- Tool `pair`: pairs from any MCP client, no log needed. Returns the current QR code as a PNG image
  block (1-bit, ~20 KB, encoded without new dependencies) or, with `phone_number`, an 8-character
  pairing code (the same one while it is valid). Already paired: changes nothing. Logged out:
  sets the session aside (`<session>.logged-out-<time>`, with its -wal and -shm, moved before the
  database) and starts a new client in the same process; a locked account keeps its session. A
  client stopped otherwise (replaced, out of QR codes) gets a new client on the same session.
  Concurrent calls start one client. Paired means the stored identity, so a session in a long
  reconnect backoff is never restarted. Hidden in read-only mode.
- `GET /api/status` on the REST API: the pairing state (`paired`, `paired_reconnecting`,
  `waiting_for_pairing`, `starting`, `stopped`, `logged_out`).
- MCP Apps (`io.modelcontextprotocol/ui`, 2026-01-26): new read tool `show_list_menu` returns a bot
  list menu's options with their ids. For a client that declares `text/html;profile=mcp-app`, the
  tool points (`_meta.ui.resourceUri`) at `ui://whatsapp-mcp/list-menu`, a self-contained screen
  (inline script, no network) that shows the options as buttons and sends the tapped one through
  `select_list_option`, confirmation included. Clients without MCP Apps get the plain tool. In
  read-only mode the tool stays and the screen goes.
- Request-scoped logging (MCP 2026-07-28, deprecated there): a `download_media` call whose `_meta`
  carries `io.modelcontextprotocol/logLevel` gets `notifications/message` for its steps (debug: the
  download starts; info: transcribing; warning: the download or the transcript failed) at that
  level and above, on its own stream; without it nothing is sent, and an unknown level is refused
  with -32602. A call that runs as a task logs nothing.
- `completion/complete` for the prompts: `conversa` suggests up to 20 chat names matching what was
  typed, most recently active first and only within the allowlist; `periodo` suggests `hoje`,
  `ontem`, `esta semana` and `este mês`.
- MCP prompts (`prompts/list`, `prompts/get`): `catch-up`, `read-chats` and `reply-with-care`, the
  three skills as commands the user picks, each a request in Portuguese with the skill's guide
  embedded. `reply-with-care` is absent in read-only mode. Listed with the cache hints.
- `resources/templates/list` answers an empty list with the cache hints (public, one hour), and
  `subscriptions/listen` is acknowledged with nothing honored instead of "method not found": nothing
  the server lists ever changes while it runs, so there is no notification to subscribe to.
- `tools/list`, `resources/list` and `skills/list` refuse a cursor with -32602: each list is one page
  and the server never hands out a `nextCursor`, so any cursor is invalid; before, it was ignored
  and the whole list came back.
- `download_media` returns audio and voice notes as MCP `audio` blocks instead of an embedded
  resource, and a file over the inline limit as a `resource_link` (its `file://` path, MIME type
  and size) instead of the path alone.
- `outputSchema` and `structuredContent` on the 15 tools that return JSON: contacts, chats, message
  context, every send/edit/delete/react/mark-read status, `send_file`/`send_audio_message` (with the
  upload URL fields) and `download_media`'s metadata. The text block keeps the same JSON as before;
  lists come in it as the bare array and in `structuredContent` under `contacts` or `chats`.
  `list_messages`, `search_messages`, `get_last_interaction` and `get_digest` still return text only.
- Every tool has a `title` in Portuguese (e.g. `Enviar mensagem`), which clients show instead of the name.
- `MCP_AUTH_TOKEN`: `/mcp` requires `Authorization: Bearer <token>` and answers anything else with
  401 and `WWW-Authenticate` (RFC 6750). At least 32 characters, or the server does not start.
  Unset, `/mcp` stays open as before and the start logs a warning. The REST API is not covered.
- MCP 2026-07-28 `x-mcp-header`: the ten tools aimed at one chat mark `recipient` or `chat_jid`,
  so 2026-07-28 clients also send it as the `Mcp-Param-Chat` HTTP header, for gateways that log,
  route or limit by chat; a header that disagrees with the arguments is refused (400, `-32020`).
  Older clients are not affected.
- `select_list_option`: answers a bot's list menu with the option's row id, as tapping it on the
  phone does, for bots that answer typed text with the same menu again. Asks for confirmation like
  the other sends and is absent in read-only mode.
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
- Message logs: at `info` they carry only direction, id, kind and size; sender, chat, content (including edits and reactions), downloaded file paths and renamed chat names moved to `debug`, and warnings no longer name the chat or contact.
- The `healthcheck` command reads `/api/status` and fails unless the device is paired (reconnecting
  counts as paired): a logged-out bridge used to stay healthy because only the MCP port was checked.
- A stopped client no longer waits for a container restart: the process keeps serving the history
  and the `pair` tool starts a new client.
- Outside Docker the listeners bind `127.0.0.1` by default instead of `0.0.0.0` (MCP 2026-07-28: a
  local server should not take every interface); set `MCP_HOST=0.0.0.0` to reach it from other
  machines. The Docker image sets `MCP_HOST=0.0.0.0` itself, so containers work as before.
- Bad arguments (a malformed recipient or date, a file name without an extension) are a tool error
  with the message, like any other failure, instead of a JSON-RPC invalid_params error.
- `rmcp` 3.10 at least.

## [0.3.1] - 2026-11-15

### Security
- The send confirmation is bound to the call the user saw: the question carries a `requestState`
  sealed (HMAC-SHA256, a key per process) to the tool and its exact arguments, valid for 10 minutes
  and redeemable once. An "accept" without it, with arguments changed since, forged or reused is
  asked again instead of sending. Before, any `inputResponses` with an accept went through.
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
