# WhatsApp MCP Server

[![ci](https://github.com/vitoramaral10/whatsapp-mcp/actions/workflows/ci.yml/badge.svg)](https://github.com/vitoramaral10/whatsapp-mcp/actions/workflows/ci.yml)

A [Model Context Protocol](https://modelcontextprotocol.io) server for your personal WhatsApp
account: search and read messages (images, videos, documents, voice notes), search contacts,
and send text, files and voice notes to people or groups.

> An independent Rust rewrite that started from Luke Harries'
> [whatsapp-mcp](https://github.com/lharries/whatsapp-mcp) (Go bridge + Python server). It shares
> no code with it today, but keeps its tool names, parameters and history database, so existing
> setups can switch over; see [Migrating from lharries/whatsapp-mcp](#migrating-from-lharrieswhatsapp-mcp).

It connects through the WhatsApp Web multi-device protocol using
[whatsapp-rust](https://github.com/oxidezap/whatsapp-rust). Messages are stored in a local
SQLite database and only reach an LLM when the agent calls a tool.

> **Caution:** like many MCP servers, this one is subject to
> [the lethal trifecta](https://simonwillison.net/2025/Jun/16/the-lethal-trifecta/): prompt
> injection could lead to private data exfiltration. Read [Security](#security) before exposing it.

## What runs

One static binary, `whatsapp-mcp`, in a `FROM scratch` image (~20 MB):

- the WhatsApp session (pairing, history sync, live messages, contacts, LID ↔ phone mapping);
- the MCP server, streamable HTTP on `:8000/mcp`;
- a small REST API on `:8080/api` (`POST /api/send`, `POST /api/download`) for other services;
- audio handling without ffmpeg: Ogg/Opus via a statically linked libopus, MP3/AAC/M4A/WAV/FLAC/Vorbis
  via symphonia;
- optional: semantic search through an embedding server, and voice-note transcription through a
  whisper.cpp server.

## Running

```sh
docker build -t whatsapp-mcp .
mkdir -p store && sudo chown 1000:1000 store   # the image runs as 1000:1000
docker run -it -v "$PWD/store:/app/whatsapp-bridge/store" -p 127.0.0.1:8000:8000 whatsapp-mcp
```

To pair, call the **pair** tool from any MCP client: it returns the QR code as an image to scan in
WhatsApp → *Linked devices*, or, with `phone_number`, an 8-character code to type under *Link with
phone number* (the way to go when the client runs on the same phone). The QR code is also printed
to the log (`docker logs`), and `WHATSAPP_PAIR_PHONE` (country code, digits only) still asks for a
code at startup. When WhatsApp logs the device out, `pair` sets the dead session aside and starts a
new one; when the client stopped for another reason (replaced by another session, out of QR codes)
it starts a new client on the same session. The container keeps running throughout.

A [`docker-compose.example.yml`](docker-compose.example.yml) and an [`.env.example`](.env.example)
show a hardened setup (read-only root filesystem, no capabilities, ports on localhost only).

### Connecting a client

```sh
# Claude Code
claude mcp add --transport http whatsapp http://127.0.0.1:8000/mcp
```

Other clients that speak streamable HTTP:

```json
{ "mcpServers": { "whatsapp": { "type": "http", "url": "http://127.0.0.1:8000/mcp" } } }
```

Clients that only speak stdio can go through [`mcp-remote`](https://www.npmjs.com/package/mcp-remote):
`npx mcp-remote http://127.0.0.1:8000/mcp`.

### Configuration

| Variable | Default | Meaning |
|---|---|---|
| `WHATSAPP_STORE_DIR` | `/app/whatsapp-bridge/store` | History (`messages.db`), session (`whatsapp-rs.db`), downloaded media |
| `WHATSAPP_SESSION_DB` | `whatsapp-rs.db` | Session file name inside the store |
| `WHATSAPP_PAIR_PHONE` | — | Pair with a code instead of a QR |
| `MCP_HOST` / `MCP_PORT` | `127.0.0.1` / `8000` | MCP listener; also the default host of the REST API and upload listeners. The Docker image sets `0.0.0.0`, and the published port decides who reaches it |
| `MCP_AUTH_TOKEN` | — | Bearer token `/mcp` requires (`Authorization: Bearer <token>`), at least 32 characters (`openssl rand -hex 32`); a request without it gets a 401. Unset leaves `/mcp` open. The REST API is not covered |
| `MCP_ALLOWED_ORIGINS` | — | `,`-separated browser origins allowed on `/mcp` (e.g. `https://app.example.com,http://localhost:*`); a request with any other `Origin` gets a 403. Clients outside a browser send none and are not affected |
| `WHATSAPP_API_HOST` / `WHATSAPP_API_PORT` | `MCP_HOST` / `8080` | REST API listener |
| `WHATSAPP_SEND_DIRS` | store dir | `:`-separated directories `send_file` and `/api/send` may read from; databases and files in the store root are always refused |
| `WHATSAPP_ATTACHMENT_DIR` | unset | Directory the Google Workspace MCP saves attachments to (its `WORKSPACE_ATTACHMENT_DIR`, shared with this container and inside a send dir): `send_file` then takes its `…/attachments/<id>` download URLs as `media_path` |
| `WHATSAPP_UPLOAD_URL` | — | Public base URL of the upload listener (e.g. `http://homelab:8090`); turns on `return_upload_url` in `send_file` and `send_audio_message` |
| `WHATSAPP_UPLOAD_HOST` / `WHATSAPP_UPLOAD_PORT` | `MCP_HOST` / `8090` | Upload listener; it serves only `PUT /upload/<token>` and starts only with `WHATSAPP_UPLOAD_URL` set |
| `WHATSAPP_MEDIA_HOST_PATH` | — | Host side of the store bind mount, so returned paths open on the host |
| `WHATSAPP_MEDIA_MAX_INLINE_BYTES` | `8388608` | Larger media come back as a `resource_link` to the file instead of inline |
| `WHATSAPP_READ_ONLY` | — | `true` hides every tool that writes (send, edit, delete, react, mark read) and makes `/api/send` refuse |
| `WHATSAPP_CONFIRM_SENDS` | `true` | `false` stops asking the user (elicitation) before `send_*`, `edit_message` and `delete_message`; the client's own permissions are then the only gate |
| `WHATSAPP_ALLOWED_CHATS` | — | `,`-separated JIDs or phone numbers: tools and the REST API read, download and send only in these chats; the history still records every chat |
| `EMBED_URL` / `EMBED_MODEL` | — / `bge-m3` | OpenAI-compatible `/v1/embeddings` server (e.g. `llama-server --embedding`); enables the semantic half of `search_messages` |
| `WHISPER_URL` | — | whisper.cpp server; voice notes of the last 3 days are transcribed as they arrive, and older ones when downloaded; the transcript is saved as the text of the message (`[transcription] ` prefix) so `list_messages` and `search_messages` find it |
| `WHISPER_MODEL` | — | Set: `WHISPER_URL` is an OpenAI-compatible server and this model is sent to `/v1/audio/transcriptions` (e.g. `voxtral-mini-latest` behind a proxy that adds the Mistral key); unset: whisper.cpp's `/inference` |
| `WHISPER_WAIT_S` / `WHISPER_TIMEOUT_S` | `10` / `180` | How long a call waits for the transcript / per-run limit |
| `WHATSAPP_LOG_LEVEL` | `info` | Log level of the WhatsApp library only |
| `WHATSAPP_LOG` | — | Full [`env_logger`](https://docs.rs/env_logger) filter; overrides the level above. At `info` the message log has only direction, id, kind and size; for sender and content use `WHATSAPP_LOG=info,whatsapp_mcp=debug` |

The default store path keeps the layout of the lharries/whatsapp-mcp Go bridge, so existing
deployments keep working.

## MCP tools

- **pair**: link the server to WhatsApp: the QR code as a PNG image, or an 8-character code with
  `phone_number` (asked again while valid, the same code); says so and changes nothing when
  already paired; after a logout it sets the dead session aside (`whatsapp-rs.db.logged-out-<time>`,
  kept) and starts a new one. Hidden in read-only mode
- **search_contacts**: contacts by name or phone number
- **search_messages**: best matches first, by meaning (embeddings) and by words (SQLite FTS5),
  merged by reciprocal rank; full-text only when no embedding server is set; each message is
  embedded with up to 4 earlier messages of its conversation (within 2 hours), so a short reply is
  found by the topic it answers, and one stretch of chat takes one result slot
- **list_messages**: messages with filters (date, sender, chat, words via FTS5) and surrounding context
- **list_chats** (`unread_only`), **get_chat**, **get_direct_chat_by_contact**, **get_contact_chats**
- **get_last_interaction**, **get_message_context**
- **send_message**: text to a phone number or JID; `reply_to_message_id` quotes a message, and
  every `@<phone number>` in the text becomes a mention
- **send_file**: image, video or document, from a path in the send dirs, from the client's disk
  with `return_upload_url` + `filename`, or a small `content_base64` + `filename`
- **send_audio_message**: MP3, AAC/M4A, WAV, FLAC, Ogg Vorbis or Ogg Opus, sent as an Opus voice note
- **get_digest**: a period chat by chat, busiest first, with message and unread counts and the
  latest messages in order, for "what happened today" summaries
- **send_reaction**: an emoji on a message (empty removes it)
- **select_list_option**: choose an option of a bot's list menu, as tapping it does (bots that ignore typed text)
- **show_list_menu**: a bot's list menu options with their ids; in hosts that draw MCP Apps, a screen with one button per option
- **mark_chat_read**: read receipts for the unread messages and the chat read on the phone
- **edit_message**, **delete_message**: rewrite (text only, within WhatsApp's ~15 min window)
  or delete for everyone a message you sent
- **download_media**: the file itself (image, audio or embedded resource block; a `resource_link` when too big) plus metadata; voice
  notes also carry `transcription`, or `transcription_pending` while whisper is still running.
  A client that accepts MCP tasks gets a task instead, which waits for the transcript

Clients that support MCP skills also get three guides from the server: `read-chats`, `catch-up`
and `reply-with-care`.
The same three are MCP prompts the user can pick (in Claude Code, `/mcp__whatsapp__catch-up` and
so on): `catch-up` (`periodo`), `read-chats` (`conversa`, `assunto`) and `reply-with-care`
(`conversa`, `pedido`; absent in read-only mode), each a request with the guide attached. While the user types, `conversa` suggests chat names
(most recently active first, within `WHATSAPP_ALLOWED_CHATS`) and `periodo` the usual periods.

New messages are resources a client can subscribe to (MCP 2026-07-28 `subscriptions/listen`):
`whatsapp://inbox` for every chat and `whatsapp://chat/{jid}` for one, each read as its latest 20
messages. When someone else's message arrives, the server sends `notifications/resources/updated`
for the inbox and for that chat, so the client hears of it without polling. Chats outside
`WHATSAPP_ALLOWED_CHATS` are neither readable nor subscribable, and the history sync sends nothing.

A client on another machine has no path in the send dirs, and a model cannot type a PDF out as
base64. With `return_upload_url: true` (and `WHATSAPP_UPLOAD_URL` set) the send tools send
nothing yet and return a one-shot `upload_url`; the client runs `curl -sS -T <file> '<upload_url>'`
and the message goes out when the upload completes, with the send result as the response. The
URL is a 128-bit random token, works once and expires in 15 minutes; publish the upload port
only where the clients are (a VPN, the LAN), since the token is its only credential.

Every listed message carries its `Message ID` and `Chat JID`, and the send tools return the new
message's ID: those are what replies, edits, deletions and reactions take. Unread counts start
after the later of your own last message and the last read your phone reported; at the first
start with this version everything before counts as read.

Edits rewrite the stored message (`[edited] ` prefix), deletions keep the text under a
`[deleted] ` prefix, and reactions are stored as their own line quoting the message.

Media whose CDN copy expired is requested again from the phone, which must be online. This works
for recent media; for old media the phone uploads a copy under a key it does not share, so those
files cannot be recovered by any linked device.

## REST API

For services on the same network that need to send without speaking MCP. It honours
`WHATSAPP_READ_ONLY` and `WHATSAPP_ALLOWED_CHATS` like the tools do.

```sh
curl -X POST localhost:8080/api/send -H 'Content-Type: application/json' \
  -d '{"recipient": "5511900000000", "message": "hello", "media_path": ""}'
curl -X POST localhost:8080/api/download -H 'Content-Type: application/json' \
  -d '{"message_id": "ABC123", "chat_jid": "5511900000000@s.whatsapp.net"}'
```

Both answer `{"success": bool, "message": string}`; `/api/download` adds `filename` and `path`.

`GET /api/status` answers `{"state": ..., "paired": bool}`, where `state` is `paired`,
`paired_reconnecting`, `waiting_for_pairing`, `starting`, `stopped` or `logged_out`. The image's
`healthcheck` command reads it: the container is healthy while the device is paired, reconnecting
included, and unhealthy when someone has to act (never paired, logged out, stopped), so a logout
shows up in `docker ps` instead of hiding behind a server that still answers. Unhealthy means
"needs a human", not "restart me": do not wire it to an auto-restarter.

## Security

- **Set `MCP_AUTH_TOKEN`.** Without it anyone who can reach port 8000 can read your whole history
  and send as you; with it, clients send `Authorization: Bearer <token>` (in Claude Code:
  `claude mcp add --transport http whatsapp http://127.0.0.1:8000/mcp --header "Authorization: Bearer <token>"`).
  It is one shared token, not OAuth.
- **The REST API has no authentication**: anyone who can reach port 8080 can send. Publish the
  ports on `127.0.0.1` only, keep them on a private container network, or put an authenticating
  reverse proxy in front.
- The store holds the session keys: whoever has a copy is logged in as you. The server creates
  it with mode `700`/`600`; keep backups encrypted.
- To limit what a prompt-injected agent can do, combine `WHATSAPP_READ_ONLY=true` with
  `WHATSAPP_ALLOWED_CHATS`.
- Report vulnerabilities as described in [SECURITY.md](SECURITY.md).

## Migrating from lharries/whatsapp-mcp

A store from its Go bridge works as is: `messages.db` keeps its schema, and contacts
and LID mappings are imported once from its `whatsapp.db`. The session itself cannot be carried
over, so the device has to be paired again. The MCP tools keep their names and parameters.

## Development

Building needs Rust 1.100+, cmake, a C/C++ compiler and perl: libopus and SQLite are compiled
from source, and [`.cargo/config.toml`](.cargo/config.toml) sets the flags. The `simd` feature of
whatsapp-rust needs nightly and stays disabled.

```sh
cargo fmt --check
cargo clippy --all-targets -- -D warnings
cargo test
```

Tests cover the history store against the Go bridge's format, full-text and hybrid search, the
chat allowlist, unread counts, message text extraction (menus, polls, wrappers, edits,
reactions), mentions, read-only mode, audio decode/encode, media paths and transcripts. CI runs
the same three commands and a Docker build on every push and pull request.

Changes are listed in [CHANGELOG.md](CHANGELOG.md).

## License

MIT, see [LICENSE](LICENSE). Note that `wacore-libsignal`, a dependency, carries
`AGPL-3.0-only` headers on some files
([upstream issue #1828](https://github.com/oxidezap/whatsapp-rust/issues/1828)).
