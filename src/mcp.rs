//! The MCP tools. Names, parameters and output shapes match the Python server
//! they replace, so existing clients see no change.

use std::sync::{Arc, LazyLock};

use base64::Engine;
use rmcp::handler::server::{router::tool::ToolRouter, tool::IntoCallToolResult, wrapper::Parameters};
use rmcp::model::*;
use rmcp::service::RequestContext;
use rmcp::{ErrorData, RoleServer, ServerHandler, tool, tool_handler, tool_router};
use schemars::JsonSchema;
use serde::Deserialize;
use serde_json::json;

use crate::embed::Embedder;
use crate::media::{self, PathMap};
use crate::skills::{Embedded, Skills};
use crate::store::{MessageFilter, Store, format_message, format_messages, parse_ts};
use crate::tasks::{self, Progress, Tasks};
use crate::transcribe::{Outcome, Transcriber};
use crate::upload::{Slot, Uploads};
use crate::wa::Wa;

pub struct Ctx {
    pub store: Arc<Store>,
    pub wa: Arc<Wa>,
    pub paths: PathMap,
    pub transcriber: Option<Arc<Transcriber>>,
    /// Above this size download_media returns only the path.
    pub max_inline: u64,
    /// Semantic half of search_messages; without it the search is full-text only.
    pub embedder: Option<Arc<Embedder>>,
    /// Hides the send tools: whatever a message says, the model cannot answer it.
    pub read_only: bool,
    /// Asks the user (elicitation) before sending, editing or deleting; off when the client already decided.
    pub confirm_sends: bool,
    /// One-shot upload URLs for send_*; None when no public upload URL is set.
    pub uploads: Option<Arc<Uploads>>,
}

impl Ctx {
    /// The chat allowlist as a check media::outgoing can carry off-thread.
    pub fn allowed_chat(&self) -> impl Fn(&str) -> bool + Send + 'static {
        let store = Arc::clone(&self.store);
        move |jid| store.allowed(jid)
    }
}

/// Page sizes and context lengths are capped, so one call cannot pull the
/// whole history into a reply.
const MAX_LIMIT: u32 = 200;
const MAX_CONTEXT: u32 = 50;
const MAX_DIGEST: u32 = 100;

#[derive(Clone)]
pub struct Server {
    ctx: Arc<Ctx>,
    tool_router: ToolRouter<Server>,
}

/// Why a tool call failed. It reaches the caller as an `isError` result with
/// `{"success":false,"message":...}`, bad arguments included, so the model can
/// read it and correct the call (MCP 2026-07-28).
#[derive(Debug)]
enum Fail {
    Tool(String),
}

impl From<anyhow::Error> for Fail {
    fn from(e: anyhow::Error) -> Self {
        Fail::Tool(format!("{e:#}"))
    }
}

impl From<ErrorData> for Fail {
    fn from(e: ErrorData) -> Self {
        Fail::Tool(e.message.into_owned())
    }
}

impl Fail {
    fn into_result(self) -> CallToolResult {
        let Fail::Tool(message) = self;
        CallToolResult::error(vec![ContentBlock::text(json!({ "success": false, "message": message }).to_string())])
    }
}

impl IntoCallToolResult for Fail {
    fn into_call_tool_result(self) -> Result<CallToolResponse, ErrorData> {
        Ok(self.into_result().into())
    }
}

fn fail<T>(message: impl Into<String>) -> Result<T, Fail> {
    Err(Fail::Tool(message.into()))
}

type R = Result<CallToolResult, Fail>;

fn text(t: impl Into<String>) -> R {
    Ok(CallToolResult::success(vec![ContentBlock::text(t)]))
}

fn json_out(v: impl serde::Serialize) -> R {
    text(serde_json::to_string(&v).unwrap_or_else(|_| "null".into()))
}

fn d20() -> u32 {
    20
}
fn d1() -> u32 {
    1
}
fn d5() -> u32 {
    5
}
fn dtrue() -> bool {
    true
}

#[derive(Deserialize, JsonSchema, Default, PartialEq)]
#[serde(rename_all = "snake_case")]
enum SortBy {
    /// Most recently active first
    #[default]
    LastActive,
    /// Alphabetical by chat name
    Name,
}

#[derive(Deserialize, JsonSchema)]
pub struct QueryArgs {
    /// Search term to match against contact names or phone numbers
    query: String,
}

#[derive(Deserialize, JsonSchema)]
pub struct ListMessagesArgs {
    /// Optional ISO-8601 formatted string to only return messages after this date
    after: Option<String>,
    /// Optional ISO-8601 formatted string to only return messages before this date
    before: Option<String>,
    /// Optional phone number to filter messages by sender
    sender_phone_number: Option<String>,
    /// Optional chat JID to filter messages by chat
    chat_jid: Option<String>,
    /// Optional search term to filter messages by content
    query: Option<String>,
    /// Maximum number of messages to return (default 20, at most 200)
    #[serde(default = "d20")]
    limit: u32,
    /// Page number for pagination (default 0)
    #[serde(default)]
    page: u32,
    /// Whether to include messages before and after matches (default True)
    #[serde(default = "dtrue")]
    include_context: bool,
    /// Number of messages to include before each match (default 1, at most 50)
    #[serde(default = "d1")]
    context_before: u32,
    /// Number of messages to include after each match (default 1, at most 50)
    #[serde(default = "d1")]
    context_after: u32,
}

#[derive(Deserialize, JsonSchema)]
pub struct ListChatsArgs {
    /// Optional search term to filter chats by name or JID
    query: Option<String>,
    /// Maximum number of chats to return (default 20, at most 200)
    #[serde(default = "d20")]
    limit: u32,
    /// Page number for pagination (default 0)
    #[serde(default)]
    page: u32,
    /// Whether to include the last message in each chat (default True)
    #[serde(default = "dtrue")]
    include_last_message: bool,
    /// Field to sort results by, either "last_active" or "name" (default "last_active")
    #[serde(default)]
    sort_by: SortBy,
    /// Only chats with unread messages (default False)
    #[serde(default)]
    unread_only: bool,
}

#[derive(Deserialize, JsonSchema)]
pub struct GetChatArgs {
    /// The JID of the chat to retrieve
    chat_jid: String,
    /// Whether to include the last message (default True)
    #[serde(default = "dtrue")]
    include_last_message: bool,
}

#[derive(Deserialize, JsonSchema)]
pub struct PhoneArgs {
    /// The phone number to search for
    sender_phone_number: String,
}

#[derive(Deserialize, JsonSchema)]
pub struct ContactChatsArgs {
    /// The contact's JID to search for
    jid: String,
    /// Maximum number of chats to return (default 20, at most 200)
    #[serde(default = "d20")]
    limit: u32,
    /// Page number for pagination (default 0)
    #[serde(default)]
    page: u32,
}

#[derive(Deserialize, JsonSchema)]
pub struct JidArgs {
    /// The JID of the contact to search for
    jid: String,
}

#[derive(Deserialize, JsonSchema)]
pub struct ContextArgs {
    /// The ID of the message to get context for
    message_id: String,
    /// Optional JID of the chat containing the message; IDs are only unique within a chat
    #[serde(default)]
    chat_jid: Option<String>,
    /// Number of messages to include before the target message (default 5, at most 50)
    #[serde(default = "d5")]
    before: u32,
    /// Number of messages to include after the target message (default 5, at most 50)
    #[serde(default = "d5")]
    after: u32,
}

#[derive(Deserialize, JsonSchema)]
pub struct SendMessageArgs {
    /// The recipient - either a phone number with country code but no + or other symbols,
    /// or a JID (e.g., "123456789@s.whatsapp.net" or a group JID like "123456789@g.us")
    recipient: String,
    /// The message text to send. To mention someone in a group, write @ followed by their
    /// phone number with country code (e.g. "@5511999999999"); WhatsApp shows their name.
    message: String,
    /// Optional ID of a message in this chat to reply to; it appears quoted above the reply
    #[serde(default)]
    reply_to_message_id: Option<String>,
}

#[derive(Deserialize, JsonSchema)]
pub struct EditMessageArgs {
    /// The chat the message was sent to: a phone number with country code or a JID
    recipient: String,
    /// The ID of a text message you sent
    message_id: String,
    /// The new text
    message: String,
}

#[derive(Deserialize, JsonSchema)]
pub struct DeleteMessageArgs {
    /// The chat the message was sent to: a phone number with country code or a JID
    recipient: String,
    /// The ID of a message you sent
    message_id: String,
}

#[derive(Deserialize, JsonSchema)]
pub struct ReactionArgs {
    /// The chat of the message: a phone number with country code or a JID
    recipient: String,
    /// The ID of the message to react to
    message_id: String,
    /// One emoji, e.g. "👍"; an empty string removes your reaction
    emoji: String,
}

#[derive(Deserialize, JsonSchema)]
pub struct ChatArgs {
    /// The chat: a phone number with country code or a JID
    recipient: String,
}

#[derive(Deserialize, JsonSchema)]
pub struct DigestArgs {
    /// ISO-8601 start of the period (e.g. "2026-11-04T00:00:00-03:00" or "2026-11-04";
    /// without a timezone it is UTC)
    after: String,
    /// Optional ISO-8601 end of the period (default now)
    before: Option<String>,
    /// Maximum number of chats, busiest first (default 20, at most 100)
    #[serde(default = "d20")]
    max_chats: u32,
    /// Maximum number of messages shown per chat, the latest ones (default 30, at most 100)
    #[serde(default = "d30")]
    max_messages_per_chat: u32,
}

fn d30() -> u32 {
    30
}

#[derive(Deserialize, JsonSchema)]
pub struct SearchArgs {
    /// What to look for, in any words: matches by meaning as well as by the words themselves
    query: String,
    /// Optional chat JID to search only that chat
    chat_jid: Option<String>,
    /// Optional phone number to only match messages from that sender
    sender_phone_number: Option<String>,
    /// Optional ISO-8601 formatted string to only return messages after this date
    after: Option<String>,
    /// Optional ISO-8601 formatted string to only return messages before this date
    before: Option<String>,
    /// Maximum number of messages to return (default 20, at most 200)
    #[serde(default = "d20")]
    limit: u32,
    /// Page number for pagination (default 0)
    #[serde(default)]
    page: u32,
}

#[derive(Deserialize, JsonSchema)]
pub struct SendFileArgs {
    /// The recipient - either a phone number with country code but no + or other symbols,
    /// or a JID (e.g., "123456789@s.whatsapp.net" or a group JID like "123456789@g.us")
    recipient: String,
    /// Path to a file already on the WhatsApp server (e.g. one returned by download_media),
    /// up to 100 MB, or the download URL (…/attachments/<id>) that the Gmail and Drive tools
    /// return, as is. Not a path on the client's machine: for those use return_upload_url.
    #[serde(default)]
    media_path: String,
    /// The file content, base64-encoded (a data: URL prefix is accepted). Only for a few KB
    /// already in base64 in hand: never type a file's bytes out as base64, and never use it
    /// for a file on disk, which goes with return_upload_url.
    #[serde(default)]
    content_base64: String,
    /// Required with content_base64 or return_upload_url; its extension picks the media type
    /// and it is shown as the document name (e.g. "report.pdf")
    #[serde(default)]
    filename: String,
    /// The way to send a file from the client's own disk, of any size up to 100 MB: nothing
    /// is sent yet, and the result has a one-shot upload_url. PUT the file there
    /// (curl -sS -T /path/to/file '<upload_url>'); the message goes out when the upload
    /// completes, and curl prints its result. The URL expires in 15 minutes.
    #[serde(default)]
    return_upload_url: bool,
    /// Optional text shown under a picture, video or document (not on voice notes or stickers)
    #[serde(default)]
    caption: String,
    /// Optional ID of a message in this chat to reply to
    #[serde(default)]
    reply_to_message_id: Option<String>,
}

#[derive(Deserialize, JsonSchema)]
pub struct SendAudioArgs {
    /// The recipient - either a phone number with country code but no + or other symbols,
    /// or a JID (e.g., "123456789@s.whatsapp.net" or a group JID like "123456789@g.us")
    recipient: String,
    /// Path to an audio file already on the WhatsApp server (e.g. one returned by
    /// download_media), up to 100 MB. Not a path on the client's machine: for those use
    /// return_upload_url.
    #[serde(default)]
    media_path: String,
    /// The audio, base64-encoded (a data: URL prefix is accepted). Only for a few KB already
    /// in base64 in hand: a file on disk goes with return_upload_url.
    #[serde(default)]
    content_base64: String,
    /// Required with content_base64 or return_upload_url; its extension tells the decoder
    /// the format (e.g. "note.mp3")
    #[serde(default)]
    filename: String,
    /// The way to send audio from the client's own disk: the result has a one-shot
    /// upload_url to PUT the file to (curl -sS -T /path/to/file '<upload_url>'), and the
    /// voice note goes out when the upload completes. The URL expires in 15 minutes.
    #[serde(default)]
    return_upload_url: bool,
    /// Optional ID of a message in this chat to reply to
    #[serde(default)]
    reply_to_message_id: Option<String>,
}

#[derive(Deserialize, JsonSchema)]
pub struct DownloadArgs {
    /// The ID of the message containing the media
    message_id: String,
    /// The JID of the chat containing the message
    chat_jid: String,
}

fn invalid(e: anyhow::Error) -> ErrorData {
    ErrorData::invalid_params(format!("{e:#}"), None)
}

fn iso(raw: &Option<String>, name: &str) -> Result<Option<chrono::DateTime<chrono::Utc>>, ErrorData> {
    let Some(raw) = raw.as_deref().filter(|r| !r.is_empty()) else { return Ok(None) };
    let parsed = parse_ts(raw)
        .or_else(|| {
            // Naive ISO dates and datetimes are taken as UTC, as Python did.
            chrono::NaiveDateTime::parse_from_str(raw, "%Y-%m-%dT%H:%M:%S%.f")
                .or_else(|_| chrono::NaiveDateTime::parse_from_str(raw, "%Y-%m-%d %H:%M:%S%.f"))
                .or_else(|_| chrono::NaiveDate::parse_from_str(raw, "%Y-%m-%d").map(|d| d.and_hms_opt(0, 0, 0).unwrap()))
                .ok()
                .map(|n| n.and_utc())
        })
        .ok_or_else(|| ErrorData::invalid_params(format!("Invalid date format for '{name}': {raw}. Please use ISO-8601 format."), None))?;
    Ok(Some(parsed))
}

fn status(result: Result<String, impl Into<Fail>>) -> R {
    json_out(json!({ "success": true, "message": result.map_err(Into::into)? }))
}

#[tool_router]
impl Server {
    pub fn new(ctx: Arc<Ctx>) -> Self {
        let mut tool_router = Self::tool_router();
        if ctx.read_only {
            for name in
                ["send_message", "send_file", "send_audio_message", "edit_message", "delete_message", "send_reaction", "mark_chat_read"]
            {
                tool_router.remove_route(name);
            }
        }
        Self { ctx, tool_router }
    }

    #[tool(
        description = "Search WhatsApp contacts by name or phone number.",
        annotations(read_only_hint = true, destructive_hint = false, idempotent_hint = true, open_world_hint = false)
    )]
    async fn search_contacts(&self, Parameters(a): Parameters<QueryArgs>) -> R {
        json_out(self.ctx.store.search_contacts(&a.query)?)
    }

    #[tool(
        description = "Get WhatsApp messages matching specified criteria with optional context.",
        annotations(read_only_hint = true, destructive_hint = false, idempotent_hint = true, open_world_hint = false)
    )]
    async fn list_messages(&self, Parameters(a): Parameters<ListMessagesArgs>) -> R {
        let s = &self.ctx.store;
        let filter = MessageFilter {
            after: iso(&a.after, "after")?,
            before: iso(&a.before, "before")?,
            sender: a.sender_phone_number.filter(|v| !v.is_empty()),
            chat_jid: a.chat_jid.filter(|v| !v.is_empty()),
            query: a.query.filter(|v| !v.is_empty()),
            limit: a.limit.min(MAX_LIMIT),
            page: a.page,
        };
        let found = s.list_messages(&filter)?;
        if !a.include_context || found.is_empty() {
            return text(format_messages(s, &found));
        }
        // Neighbouring matches share context: each message is shown once.
        let mut seen = std::collections::HashSet::new();
        let mut all = Vec::new();
        for m in found {
            let group =
                match s.message_context(&m.id, Some(&m.chat_jid), a.context_before.min(MAX_CONTEXT), a.context_after.min(MAX_CONTEXT))? {
                    Some(ctx) => ctx.before.into_iter().chain([ctx.message]).chain(ctx.after).collect(),
                    None => vec![m],
                };
            all.extend(group.into_iter().filter(|x| seen.insert((x.chat_jid.clone(), x.id.clone()))));
        }
        text(format_messages(s, &all))
    }

    #[tool(
        description = "Search WhatsApp messages by meaning and by words at once (semantic + full-text, ranked best match first). Prefer this over list_messages' query for questions like \"when did we talk about the trip\": it finds the messages even when they use other words.",
        annotations(read_only_hint = true, destructive_hint = false, idempotent_hint = true, open_world_hint = false)
    )]
    async fn search_messages(&self, Parameters(a): Parameters<SearchArgs>) -> R {
        let s = &self.ctx.store;
        let filter = MessageFilter {
            after: iso(&a.after, "after")?,
            before: iso(&a.before, "before")?,
            sender: a.sender_phone_number.filter(|v| !v.is_empty()),
            chat_jid: a.chat_jid.filter(|v| !v.is_empty()),
            query: None,
            limit: a.limit.min(MAX_LIMIT),
            page: a.page,
        };
        let qvec = match &self.ctx.embedder {
            Some(e) => match e.embed_one(&a.query).await {
                Ok(v) => Some(v),
                Err(err) => {
                    log::warn!("semantic search unavailable, full-text only: {err:#}");
                    None
                }
            },
            None => None,
        };
        text(format_messages(s, &s.search(&a.query, qvec.as_deref(), &filter)?))
    }

    #[tool(
        description = "Get WhatsApp chats matching specified criteria.",
        annotations(read_only_hint = true, destructive_hint = false, idempotent_hint = true, open_world_hint = false)
    )]
    async fn list_chats(&self, Parameters(a): Parameters<ListChatsArgs>) -> R {
        let s = &self.ctx.store;
        json_out(s.list_chats(
            a.query.as_deref(),
            a.limit.min(MAX_LIMIT),
            a.page,
            a.include_last_message,
            a.sort_by == SortBy::Name,
            a.unread_only,
        )?)
    }

    #[tool(
        description = "Get WhatsApp chat metadata by JID.",
        annotations(read_only_hint = true, destructive_hint = false, idempotent_hint = true, open_world_hint = false)
    )]
    async fn get_chat(&self, Parameters(a): Parameters<GetChatArgs>) -> R {
        match self.ctx.store.get_chat(&a.chat_jid, a.include_last_message)? {
            Some(chat) => json_out(chat),
            None => fail(format!("No chat with JID {}", a.chat_jid)),
        }
    }

    #[tool(
        description = "Get WhatsApp chat metadata by sender phone number.",
        annotations(read_only_hint = true, destructive_hint = false, idempotent_hint = true, open_world_hint = false)
    )]
    async fn get_direct_chat_by_contact(&self, Parameters(a): Parameters<PhoneArgs>) -> R {
        match self.ctx.store.direct_chat_by_phone(&a.sender_phone_number)? {
            Some(chat) => json_out(chat),
            None => fail(format!("No direct chat with phone number {}", a.sender_phone_number)),
        }
    }

    #[tool(
        description = "Get all WhatsApp chats involving the contact.",
        annotations(read_only_hint = true, destructive_hint = false, idempotent_hint = true, open_world_hint = false)
    )]
    async fn get_contact_chats(&self, Parameters(a): Parameters<ContactChatsArgs>) -> R {
        json_out(self.ctx.store.contact_chats(&a.jid, a.limit.min(MAX_LIMIT), a.page)?)
    }

    #[tool(
        description = "Get most recent WhatsApp message involving the contact.",
        annotations(read_only_hint = true, destructive_hint = false, idempotent_hint = true, open_world_hint = false)
    )]
    async fn get_last_interaction(&self, Parameters(a): Parameters<JidArgs>) -> R {
        let s = &self.ctx.store;
        match s.last_interaction(&a.jid)? {
            Some(m) => text(format_message(s, &m, true)),
            None => text(format!("No messages with {} found.", a.jid)),
        }
    }

    #[tool(
        description = "Get context around a specific WhatsApp message.",
        annotations(read_only_hint = true, destructive_hint = false, idempotent_hint = true, open_world_hint = false)
    )]
    async fn get_message_context(&self, Parameters(a): Parameters<ContextArgs>) -> R {
        let chat = a.chat_jid.as_deref().filter(|c| !c.is_empty());
        match self.ctx.store.message_context(&a.message_id, chat, a.before.min(MAX_CONTEXT), a.after.min(MAX_CONTEXT))? {
            Some(ctx) => json_out(ctx),
            None => fail(format!("No message with ID {}", a.message_id)),
        }
    }

    #[tool(
        description = "Send a WhatsApp message to a person or group. For group chats use the JID.\n\nReturns a dictionary containing success status and a status message",
        annotations(read_only_hint = false, destructive_hint = false, idempotent_hint = false, open_world_hint = true)
    )]
    async fn send_message(&self, Parameters(a): Parameters<SendMessageArgs>) -> R {
        self.allowed_recipient(&a.recipient)?;
        status(self.ctx.wa.send(&a.recipient, &a.message, None, false, a.reply_to_message_id.as_deref()).await)
    }

    #[tool(
        description = "Edit the text of a WhatsApp text message you sent. WhatsApp only accepts edits in the first 15 minutes or so after sending.\n\nReturns a dictionary containing success status and a status message",
        annotations(read_only_hint = false, destructive_hint = true, idempotent_hint = true, open_world_hint = true)
    )]
    async fn edit_message(&self, Parameters(a): Parameters<EditMessageArgs>) -> R {
        self.allowed_recipient(&a.recipient)?;
        status(self.ctx.wa.edit(&a.recipient, &a.message_id, &a.message).await)
    }

    #[tool(
        description = "Delete a WhatsApp message you sent, for everyone in the chat.\n\nReturns a dictionary containing success status and a status message",
        annotations(read_only_hint = false, destructive_hint = true, idempotent_hint = true, open_world_hint = true)
    )]
    async fn delete_message(&self, Parameters(a): Parameters<DeleteMessageArgs>) -> R {
        self.allowed_recipient(&a.recipient)?;
        status(self.ctx.wa.delete(&a.recipient, &a.message_id).await)
    }

    #[tool(
        description = "React to a WhatsApp message with an emoji, or remove your reaction with an empty emoji.\n\nReturns a dictionary containing success status and a status message",
        annotations(read_only_hint = false, destructive_hint = true, idempotent_hint = true, open_world_hint = true)
    )]
    async fn send_reaction(&self, Parameters(a): Parameters<ReactionArgs>) -> R {
        self.allowed_recipient(&a.recipient)?;
        status(self.ctx.wa.react(&a.recipient, &a.message_id, &a.emoji).await)
    }

    #[tool(
        description = "Mark every unread message of a WhatsApp chat as read: the senders see blue ticks and the chat shows as read on your phone.\n\nReturns a dictionary containing success status and a status message",
        annotations(read_only_hint = false, destructive_hint = false, idempotent_hint = true, open_world_hint = true)
    )]
    async fn mark_chat_read(&self, Parameters(a): Parameters<ChatArgs>) -> R {
        self.allowed_recipient(&a.recipient)?;
        status(self.ctx.wa.mark_read(&a.recipient).await)
    }

    #[tool(
        description = "Everything said in a period, chat by chat (busiest first), with each chat's message and unread counts and its latest messages in order. Made for summaries such as \"what happened today\".",
        annotations(read_only_hint = true, destructive_hint = false, idempotent_hint = true, open_world_hint = false)
    )]
    async fn get_digest(&self, Parameters(a): Parameters<DigestArgs>) -> R {
        let after = iso(&Some(a.after), "after")?.ok_or_else(|| ErrorData::invalid_params("after is required", None))?;
        let before = iso(&a.before, "before")?;
        let s = &self.ctx.store;
        let chats = s.active_chats(after, before, a.max_chats.min(MAX_DIGEST))?;
        if chats.is_empty() {
            return text("No messages in this period.");
        }
        let mut out = String::new();
        for (chat, n) in chats {
            let filter = MessageFilter {
                chat_jid: Some(chat.jid.clone()),
                after: Some(after),
                before,
                limit: a.max_messages_per_chat.min(MAX_DIGEST),
                ..Default::default()
            };
            let mut msgs = s.list_messages(&filter)?;
            msgs.reverse();
            let name = chat.name.as_deref().unwrap_or(&chat.jid);
            out.push_str(&format!("## {name} ({}) - {n} messages, {} unread\n", chat.jid, chat.unread_count));
            msgs.iter().for_each(|m| out.push_str(&format_message(s, m, false)));
            out.push('\n');
        }
        text(out)
    }

    #[tool(
        description = "Send a file via WhatsApp to the specified recipient: jpg, png and gif go as pictures, webp as a sticker (no caption), mp4, avi and mov as videos, .ogg/.opus audio as a voice note, and anything else (other audio included) as a document. For group messages use the JID. To send audio as a voice note in any format, use send_audio_message. A file on the client's own machine goes with return_upload_url, never as base64 typed into the call.\n\nReturns a dictionary containing success status and a status message",
        annotations(read_only_hint = false, destructive_hint = false, idempotent_hint = false, open_world_hint = true)
    )]
    async fn send_file(&self, Parameters(a): Parameters<SendFileArgs>) -> R {
        if a.return_upload_url {
            return self.upload_url(a, false);
        }
        status(self.send_outgoing(a, false).await)
    }

    #[tool(
        description = "Send an audio file as a WhatsApp voice note to the specified recipient. For group messages use the JID. MP3, AAC/M4A, WAV, FLAC, Ogg Vorbis and Ogg Opus are accepted, up to 30 minutes and 100 MB; anything but Ogg Opus is converted to Opus. A file on the client's own machine goes with return_upload_url.\n\nReturns a dictionary containing success status and a status message",
        annotations(read_only_hint = false, destructive_hint = false, idempotent_hint = false, open_world_hint = true)
    )]
    async fn send_audio_message(&self, Parameters(a): Parameters<SendAudioArgs>) -> R {
        let a = SendFileArgs {
            recipient: a.recipient,
            media_path: a.media_path,
            content_base64: a.content_base64,
            filename: a.filename,
            caption: String::new(),
            reply_to_message_id: a.reply_to_message_id,
            return_upload_url: a.return_upload_url,
        };
        if a.return_upload_url {
            return self.upload_url(a, true);
        }
        status(self.send_outgoing(a, true).await)
    }

    #[tool(
        description = "Download media from a WhatsApp message and return its content.\n\nReturns a JSON text block with success status, message, file_path, mime_type and size_bytes (plus transcription, transcription_pending or transcription_error for audio), followed by the file itself: an image block for pictures, an embedded resource (base64 blob) for everything else. Files over the inline limit come back as path only. A client that accepts MCP tasks gets a task, which waits for the transcript instead of returning transcription_pending.",
        annotations(read_only_hint = true, destructive_hint = false, idempotent_hint = true, open_world_hint = true)
    )]
    async fn download_media(&self, Parameters(a): Parameters<DownloadArgs>, context: RequestContext<RoleServer>) -> CallToolResponse {
        // A download can take minutes (a large video, a re-upload from the phone, a long voice note
        // to transcribe): over the client's timeout, so it runs as a task when the client accepts one.
        let wait_for_transcript = tasks::client_accepts(&context);
        let ctx = Arc::clone(&self.ctx);
        TASKS
            .maybe_task(&context, move |progress| async move {
                fetch_media(&ctx, a, wait_for_transcript, progress).await.unwrap_or_else(Fail::into_result)
            })
            .await
    }
}

/// download_media's work: the file, its metadata and, for a voice note, its transcript.
async fn fetch_media(ctx: &Ctx, a: DownloadArgs, wait_for_transcript: bool, progress: Progress) -> R {
    // Normalized like a recipient; status@broadcast and the like are kept as given.
    let jid = crate::wa::recipient_jid(&a.chat_jid).map(|j| j.to_string()).unwrap_or_else(|_| a.chat_jid.trim().to_string());
    if !ctx.store.allowed(&jid) {
        return fail(format!("{} is not in the allowed chats", a.chat_jid));
    }
    progress.report(0.0, Some(2.0), "downloading the media").await;
    let (_, path) = match ctx.wa.download(&a.message_id, &jid).await {
        Ok(r) => r,
        Err(e) => {
            log::warn!("download {} failed: {e:#}", a.message_id);
            return fail(format!("Failed to download media: {e:#}"));
        }
    };
    // The row the transcript belongs to: a LID chat is stored under its phone number.
    let chat = ctx.wa.canonical_jid(&jid).await;
    let host_path = ctx.paths.to_host(&path.to_string_lossy());
    let mime = media::mime_of(&path);
    let size = tokio::fs::metadata(&path).await.map(|m| m.len()).unwrap_or(0);
    let mut info = json!({
        "success": true, "message": "Media downloaded successfully",
        "file_path": host_path, "mime_type": mime, "size_bytes": size,
    });
    if mime.starts_with("audio/")
        && let Some(t) = &ctx.transcriber
    {
        progress.report(1.0, Some(2.0), "transcribing the voice note").await;
        let mut outcome = t.transcription(&a.message_id, &chat, &path).await;
        // A task has no client timeout to beat: wait the transcription out, a `wait` at a time.
        while wait_for_transcript && outcome == Outcome::Pending {
            // WHISPER_WAIT_S may be 0: never spin.
            tokio::time::sleep(std::time::Duration::from_secs(1)).await;
            outcome = t.transcription(&a.message_id, &chat, &path).await;
        }
        match outcome {
            Outcome::Text(text) => info["transcription"] = text.into(),
            Outcome::Pending => info["transcription_pending"] = "Still transcribing; call download_media again in about 30 seconds".into(),
            Outcome::Error(e) | Outcome::Unreachable(e) => info["transcription_error"] = e.into(),
        }
    }
    if size > ctx.max_inline {
        info["message"] =
            format!("Media downloaded successfully; over the {}-byte inline limit, so only the path is returned", ctx.max_inline).into();
        return text(info.to_string());
    }
    let data = tokio::fs::read(&path).await.map_err(anyhow::Error::from)?;
    let b64 = base64::engine::general_purpose::STANDARD.encode(data);
    // Only the formats clients can render go as an image; svg, heic and the rest as a file.
    let content = if matches!(mime.as_str(), "image/jpeg" | "image/png" | "image/gif" | "image/webp") {
        ContentBlock::image(b64, mime)
    } else {
        ContentBlock::resource(ResourceContents::blob(b64, media::file_uri(&host_path)).with_mime_type(mime))
    };
    Ok(CallToolResult::success(vec![ContentBlock::text(info.to_string()), content]))
}

impl Server {
    /// Checks a recipient: malformed or outside the allowlist, a tool error.
    fn allowed_recipient(&self, recipient: &str) -> Result<(), Fail> {
        let jid = crate::wa::recipient_jid(recipient).map_err(invalid)?;
        if !self.ctx.store.allowed(&jid.to_string()) {
            return fail(format!("{recipient} is not in the allowed chats"));
        }
        Ok(())
    }

    /// Registers the send and returns where to PUT the file; the upload sends it.
    fn upload_url(&self, a: SendFileArgs, voice: bool) -> R {
        self.allowed_recipient(&a.recipient)?;
        let Some(uploads) = &self.ctx.uploads else {
            return fail(
                "Upload URLs are off on this server (WHATSAPP_UPLOAD_URL is not set); put the file in a send dir and use media_path",
            );
        };
        if !a.media_path.is_empty() || !a.content_base64.is_empty() {
            return fail("return_upload_url takes the file by upload: leave media_path and content_base64 empty");
        }
        let name = media::client_name(&a.filename).map_err(invalid)?;
        let slot = Slot { recipient: a.recipient, caption: a.caption, name, voice, reply_to: a.reply_to_message_id };
        let url = uploads.create(slot)?;
        json_out(json!({
            "success": true,
            "message": "Nothing sent yet: PUT the file to upload_url and the message goes out when the upload completes; \
                        the response to the PUT is the send result",
            "upload_url": url,
            "example": format!("curl -sS -T /path/to/file '{url}'"),
            "expires_in_seconds": crate::upload::TTL.as_secs(),
        }))
    }

    async fn send_outgoing(&self, a: SendFileArgs, voice: bool) -> Result<String, Fail> {
        self.allowed_recipient(&a.recipient)?;
        let file = media::outgoing(&self.ctx.paths, self.ctx.allowed_chat(), &a.media_path, &a.content_base64, &a.filename)
            .await
            .map_err(|e| e.context("Invalid file content"))?;
        Ok(self.ctx.wa.send(&a.recipient, &a.caption, Some(file), voice, a.reply_to_message_id.as_deref()).await?)
    }
}

/// How long a client may cache what changes only with a release: discovery, the tool list and the skills.
const STATIC_TTL_MS: u64 = 3_600_000;

/// The how-to guides served as skills, from `src/skills/<name>/SKILL.md`.
static SKILLS: LazyLock<Skills> = LazyLock::new(|| {
    macro_rules! skill {
        ($path:literal) => {
            Embedded { path: $path, files: &[("SKILL.md", include_bytes!(concat!("skills/", $path, "/SKILL.md")) as &[u8])] }
        };
    }
    Skills::new(&[skill!("catch-up"), skill!("read-chats"), skill!("reply-with-care")])
        .expect("the built-in skills are valid (a test builds them)")
});

/// One per process: every session's handler shares it, so a taskId holds across connections.
static TASKS: LazyLock<Tasks> = LazyLock::new(Tasks::new);

/// Whether the session speaks 2026-07-28, which knows the cache hints.
fn modern(context: &RequestContext<RoleServer>) -> bool {
    context.protocol_version().is_some_and(|v| v.as_str() >= ProtocolVersion::V_2026_07_28.as_str())
}

/// The key of the confirmation in the MRTR inputRequests.
const CONFIRM: &str = "confirmar";

/// What the user confirms before a call runs: what goes out to someone else or cannot be undone.
/// Reactions and marking as read are routine, repeated often, and stay out.
fn confirm_message(name: &str, args: Option<&JsonObject>) -> Option<String> {
    let arg = |k: &str| args.and_then(|a| a.get(k)).and_then(serde_json::Value::as_str).unwrap_or_default();
    let to = arg("recipient");
    let file = || {
        [arg("filename"), arg("media_path").rsplit('/').next().unwrap_or_default()].into_iter().find(|f| !f.is_empty()).unwrap_or("arquivo")
    };
    let what = match name {
        "send_message" => format!("Enviar a {to} no WhatsApp a mensagem \"{}\"", arg("message")),
        "send_file" => format!("Enviar o arquivo {} a {to} no WhatsApp", file()),
        "send_audio_message" => format!("Enviar o áudio {} a {to} no WhatsApp, como mensagem de voz", file()),
        "edit_message" => format!("Trocar o texto da mensagem {} na conversa com {to} por \"{}\"", arg("message_id"), arg("message")),
        "delete_message" => format!("Apagar para todos a mensagem {} na conversa com {to}", arg("message_id")),
        _ => return None,
    };
    Some(format!("{what}. Não dá para desfazer. Confirma?"))
}

/// Asks the user, by elicitation, before a call that sends or cannot be undone; None lets it run.
///
/// A client that cannot ask goes on as before: no form elicitation in this request, or a session
/// older than 2026-07-28, where input_required would reach it as a protocol error.
fn confirmation(request: &CallToolRequestParams, context: &rmcp::service::RequestContext<rmcp::RoleServer>) -> Option<CallToolResponse> {
    // elicitation {} with no mode counts as form (spec compatibility).
    let form = context.client_capabilities().and_then(|c| c.elicitation).is_some_and(|e| e.form.is_some() || e.url.is_none());
    if !(modern(context) && form) {
        return None;
    }
    let message = confirm_message(&request.name, request.arguments.as_ref())?;
    let Some(answer) = request.input_responses.as_ref().and_then(|r| r.get(CONFIRM)) else {
        let ask = ElicitRequestParams::FormElicitationParams {
            meta: None,
            message,
            requested_schema: ElicitationSchema::new(Default::default()),
        };
        let asks = std::collections::BTreeMap::from([(CONFIRM.to_string(), InputRequest::Elicitation(ElicitRequest::new(ask)))]);
        return Some(InputRequiredResult::from_input_requests(asks).into());
    };
    // Anything but a well-formed accept counts as no.
    if serde_json::from_value::<ElicitResult>(answer.clone()).is_ok_and(|r| r.action == ElicitationAction::Accept) {
        return None;
    }
    let body =
        json!({ "success": false, "message": "O usuário não confirmou; nada foi enviado nem alterado. Não tente de novo sem ele pedir." });
    Some(CallToolResult::success(vec![ContentBlock::text(body.to_string())]).into())
}

#[tool_handler(router = self.tool_router)]
impl ServerHandler for Server {
    /// The discovery result changes only with a new release: the same for every caller.
    async fn discover(&self, _context: rmcp::service::RequestContext<rmcp::RoleServer>) -> Result<DiscoverResult, ErrorData> {
        Ok(DiscoverResult::from_server_info(self.supported_protocol_versions().into_owned(), self.get_info())
            .with_ttl_ms(STATIC_TTL_MS)
            .with_cache_scope(CacheScope::Public))
    }

    /// The tool list is fixed at startup (read-only mode) and holds no account data.
    async fn list_tools(
        &self,
        _request: Option<PaginatedRequestParams>,
        context: rmcp::service::RequestContext<rmcp::RoleServer>,
    ) -> Result<ListToolsResult, ErrorData> {
        // Peers before 2026-07-28 do not know the hints.
        let mut result = ListToolsResult::with_all_items(self.tool_router.list_all());
        if modern(&context) {
            result = result.with_ttl_ms(STATIC_TTL_MS).with_cache_scope(CacheScope::Public);
        }
        Ok(result)
    }

    async fn call_tool(
        &self,
        request: CallToolRequestParams,
        context: rmcp::service::RequestContext<rmcp::RoleServer>,
    ) -> Result<CallToolResponse, ErrorData> {
        if let Some(early) = self.ctx.confirm_sends.then(|| confirmation(&request, &context)).flatten() {
            return Ok(early);
        }
        self.tool_router.call(rmcp::handler::server::tool::ToolCallContext::new(self, request, context)).await
    }

    /// The skills are built into the binary: the same for every caller.
    async fn list_skills(
        &self,
        _request: Option<PaginatedRequestParams>,
        _context: RequestContext<RoleServer>,
    ) -> Result<ListSkillsResult, ErrorData> {
        Ok(SKILLS.list().with_ttl_ms(STATIC_TTL_MS).with_cache_scope(CacheScope::Public))
    }

    async fn get_skill(&self, request: GetSkillRequestParams, _context: RequestContext<RoleServer>) -> Result<GetSkillResult, ErrorData> {
        Ok(SKILLS.get(&request.uri)?.with_ttl_ms(STATIC_TTL_MS).with_cache_scope(CacheScope::Public))
    }

    /// The only resources are the skill files; no account data is served as a resource.
    async fn list_resources(
        &self,
        _request: Option<PaginatedRequestParams>,
        context: RequestContext<RoleServer>,
    ) -> Result<ListResourcesResult, ErrorData> {
        let mut result = ListResourcesResult::with_all_items(SKILLS.resources());
        if modern(&context) {
            result = result.with_ttl_ms(STATIC_TTL_MS).with_cache_scope(CacheScope::Public);
        }
        Ok(result)
    }

    async fn read_resource(
        &self,
        request: ReadResourceRequestParams,
        context: RequestContext<RoleServer>,
    ) -> Result<ReadResourceResponse, ErrorData> {
        let mut result =
            SKILLS.read(&request.uri).ok_or_else(|| ErrorData::resource_not_found(format!("unknown resource: {}", request.uri), None))?;
        if modern(&context) {
            result = result.with_ttl_ms(STATIC_TTL_MS).with_cache_scope(CacheScope::Public);
        }
        Ok(result.into())
    }

    async fn get_task(&self, params: GetTaskParams, _context: RequestContext<RoleServer>) -> Result<GetTaskResult, ErrorData> {
        TASKS.get(params)
    }

    async fn update_task(&self, params: UpdateTaskParams, _context: RequestContext<RoleServer>) -> Result<(), ErrorData> {
        TASKS.update(params)
    }

    async fn cancel_task(&self, params: CancelTaskParams, _context: RequestContext<RoleServer>) -> Result<(), ErrorData> {
        TASKS.cancel(params)
    }

    fn get_info(&self) -> ServerConfig {
        let capabilities = ServerCapabilities::builder().enable_tools().enable_resources().enable_tasks().enable_skills().build();
        ServerConfig::new(capabilities)
            .with_server_info(Implementation::new("whatsapp-mcp", env!("CARGO_PKG_VERSION")).with_title("WhatsApp"))
            .with_instructions(
                "Tools over one personal WhatsApp account and its stored message history. Find a chat with \
                 search_contacts or list_chats, read it with list_messages, get_message_context or get_digest, \
                 and use search_messages for questions by meaning. Chats and recipients are JIDs \
                 (e.g. 5511999999999@s.whatsapp.net, or ...@g.us for groups); a phone number with country \
                 code also works for recipients. With a whisper server configured, download_media also returns the transcript of a voice note. \
                 Sending tools act as the account owner, so send only what the user asked for; they are \
                 absent in read-only mode, and an allowlist may limit which chats any tool can see. \
                 Guides for reading chats, catching up and replying are the skill:// resources.",
            )
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn server(read_only: bool) -> (tempfile::TempDir, Server) {
        server_with(read_only, true)
    }

    fn server_with(read_only: bool, confirm_sends: bool) -> (tempfile::TempDir, Server) {
        let dir = tempfile::tempdir().unwrap();
        let store = Arc::new(Store::open(&dir.path().join("messages.db")).unwrap());
        let wa = Wa::new(Arc::clone(&store), dir.path().to_path_buf());
        let uploads = Some(Arc::new(Uploads::new("http://h:8090".into())));
        let ctx = Ctx {
            store,
            wa,
            paths: PathMap::default(),
            transcriber: None,
            max_inline: 0,
            embedder: None,
            read_only,
            confirm_sends,
            uploads,
        };
        (dir, Server::new(Arc::new(ctx)))
    }

    #[test]
    fn read_only_hides_exactly_the_tools_that_write() {
        let names = |s: &Server| {
            let mut n: Vec<String> = s.tool_router.list_all().into_iter().map(|t| t.name.to_string()).collect();
            n.sort();
            n
        };
        let (_a, full) = server(false);
        let (_b, ro) = server(true);
        assert_eq!(names(&full).len(), 18);
        assert!(names(&full).contains(&"search_messages".to_string()));
        let hidden: Vec<String> = names(&full).into_iter().filter(|n| !names(&ro).contains(n)).collect();
        assert_eq!(
            hidden,
            ["delete_message", "edit_message", "mark_chat_read", "send_audio_message", "send_file", "send_message", "send_reaction"]
        );
    }

    #[test]
    fn every_tool_declares_all_four_hints() {
        // Hosts warn before destructive calls only when the hints are set (destructiveHint absent reads as true).
        let (_a, full) = server(false);
        let (_b, ro) = server(true);
        for t in full.tool_router.list_all() {
            let a = t.annotations.as_ref().unwrap_or_else(|| panic!("{} has no annotations", t.name));
            let read_only = a.read_only_hint.unwrap_or_else(|| panic!("{}: no read_only_hint", t.name));
            assert!(a.destructive_hint.is_some() && a.idempotent_hint.is_some() && a.open_world_hint.is_some(), "{}: missing hint", t.name);
            assert_eq!(
                read_only,
                ro.tool_router.get(t.name.as_ref()).is_some(),
                "{}: read_only_hint disagrees with read-only mode",
                t.name
            );
            assert_eq!(confirm_message(&t.name, None).is_some(), CONFIRMED.contains(&t.name.as_ref()), "{}", t.name);
        }
    }

    #[test]
    fn the_skills_build_and_name_only_real_tools_and_parameters() {
        // A skill that drifts from the tools teaches the model calls that fail: every `word` in code
        // style must be a tool, a parameter or a parameter value, or a result field.
        fn strings(v: &serde_json::Value, out: &mut std::collections::HashSet<String>) {
            match v {
                serde_json::Value::String(s) => drop(out.insert(s.clone())),
                serde_json::Value::Array(a) => a.iter().for_each(|x| strings(x, out)),
                serde_json::Value::Object(o) => o.iter().for_each(|(k, x)| {
                    out.insert(k.clone());
                    strings(x, out)
                }),
                _ => {}
            }
        }
        let mut known: std::collections::HashSet<String> = ["transcription", "transcription_pending"].map(String::from).into();
        for t in Server::tool_router().list_all() {
            known.insert(t.name.to_string());
            strings(&serde_json::Value::Object((*t.input_schema).clone()), &mut known);
        }
        let mut unknown = vec![];
        for s in &SKILLS.list().skills {
            let read = serde_json::to_value(SKILLS.read(&s.uri).unwrap()).unwrap();
            let text = read["contents"][0]["text"].as_str().unwrap().to_string();
            for code in text.split('`').skip(1).step_by(2) {
                let word = !code.is_empty() && code.chars().all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '_');
                if word && !known.contains(code) {
                    unknown.push(format!("{}: {code}", s.name()));
                }
            }
        }
        assert_eq!(unknown, Vec::<String>::new());
    }

    const CONFIRMED: [&str; 5] = ["send_message", "send_file", "send_audio_message", "edit_message", "delete_message"];

    /// The server as main serves it, on a free port, with a real rmcp client on the other end.
    mod end_to_end {
        use std::sync::atomic::{AtomicUsize, Ordering};

        use rmcp::service::{ClientLifecycleMode, ClientServiceExt, RequestContext, RunningService};
        use rmcp::transport::StreamableHttpClientTransport;
        use rmcp::transport::streamable_http_server::{
            StreamableHttpServerConfig, StreamableHttpService, session::local::LocalSessionManager,
        };
        use rmcp::{RoleClient, ServiceExt};
        use serde_json::Value;

        use super::*;

        /// The user behind the client: what they answer, and how many times they were asked.
        /// `None` is a client that declares no elicitation.
        #[derive(Clone)]
        struct User {
            answer: Option<ElicitationAction>,
            asked: Arc<AtomicUsize>,
            seen: Arc<std::sync::Mutex<String>>,
            /// Declares the tasks extension.
            tasks: bool,
        }

        impl rmcp::ClientHandler for User {
            fn get_info(&self) -> ClientConfig {
                // What the gateway forwards: the form mode, spelled out.
                let mut caps = if self.answer.is_some() { json!({"elicitation": {"form": {}}}) } else { json!({}) };
                if self.tasks {
                    caps["extensions"] = json!({"io.modelcontextprotocol/tasks": {}});
                }
                ClientConfig::new(serde_json::from_value(caps).unwrap(), Implementation::new("teste", "1"))
            }

            async fn create_elicitation(
                &self,
                request: ElicitRequestParams,
                _context: RequestContext<RoleClient>,
            ) -> Result<ElicitResult, ErrorData> {
                self.asked.fetch_add(1, Ordering::SeqCst);
                if let ElicitRequestParams::FormElicitationParams { message, .. } = request {
                    *self.seen.lock().unwrap() = message;
                }
                Ok(ElicitResult::new(self.answer.clone().expect("asked a client without elicitation")))
            }
        }

        fn user(answer: Option<ElicitationAction>) -> User {
            User { answer, asked: Arc::new(AtomicUsize::new(0)), seen: Default::default(), tasks: false }
        }

        async fn serve() -> (tempfile::TempDir, String) {
            serve_with(true).await
        }

        async fn serve_with(confirm_sends: bool) -> (tempfile::TempDir, String) {
            let (dir, srv) = server_with(false, confirm_sends);
            let service = StreamableHttpService::new(
                move || Ok(srv.clone()),
                LocalSessionManager::default().into(),
                StreamableHttpServerConfig::default().disable_allowed_hosts(),
            );
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let url = format!("http://{}/mcp", listener.local_addr().unwrap());
            tokio::spawn(axum::serve(listener, axum::Router::new().nest_service("/mcp", service)).into_future());
            (dir, url)
        }

        async fn connect(url: &str, user: &User, modern: bool) -> RunningService<RoleClient, User> {
            let transport = StreamableHttpClientTransport::from_uri(url.to_string());
            if modern {
                let lifecycle = ClientLifecycleMode::Discover { preferred_versions: vec![ProtocolVersion::V_2026_07_28] };
                user.clone().serve_with_lifecycle(transport, lifecycle).await.unwrap()
            } else {
                user.clone().serve(transport).await.unwrap()
            }
        }

        async fn call(client: &RunningService<RoleClient, User>, name: &'static str, args: Value) -> (bool, String) {
            let r = client.call_tool(CallToolRequestParams::new(name).with_arguments(args.as_object().unwrap().clone())).await.unwrap();
            let body = r.content.iter().filter_map(|c| c.as_text().map(|t| t.text.clone())).collect();
            (r.is_error == Some(true), body)
        }

        /// The test has no WhatsApp connection, so a call that reaches the account fails with this.
        const REACHED: &str = "WhatsApp client is not started";

        #[tokio::test]
        async fn sending_editing_and_deleting_ask_the_user_and_only_accept_goes_out() {
            let (_dir, url) = serve().await;
            let to = "5511900000001";
            let calls = [
                ("send_message", json!({"recipient": to, "message": "oi"}), "a mensagem \"oi\""),
                ("send_file", json!({"recipient": to, "content_base64": "aGk=", "filename": "laudo.pdf"}), "arquivo laudo.pdf"),
                ("send_audio_message", json!({"recipient": to, "media_path": "/x/nota.mp3"}), "áudio nota.mp3"),
                ("edit_message", json!({"recipient": to, "message_id": "M1", "message": "novo"}), "mensagem M1"),
                ("delete_message", json!({"recipient": to, "message_id": "M2"}), "mensagem M2"),
            ];
            for answer in [ElicitationAction::Decline, ElicitationAction::Cancel] {
                let u = user(Some(answer));
                let client = connect(&url, &u, true).await;
                assert_eq!(client.peer_info().unwrap().protocol_version, ProtocolVersion::V_2026_07_28);
                for (n, (name, args, target)) in calls.iter().enumerate() {
                    let (is_error, body) = call(&client, name, args.clone()).await;
                    assert!(!is_error && body.contains("nada foi enviado") && !body.contains(REACHED), "{name}: {body}");
                    assert_eq!(u.asked.load(Ordering::SeqCst), n + 1, "{name}");
                    let seen = u.seen.lock().unwrap().clone();
                    assert!(seen.contains(target) && seen.contains(to) && seen.contains("Não dá para desfazer"), "{name}: {seen}");
                }
            }
            let u = user(Some(ElicitationAction::Accept));
            let client = connect(&url, &u, true).await;
            for (name, args, _) in &calls {
                let (is_error, body) = call(&client, name, args.clone()).await;
                // The files stop at reading them (no such file here); the rest reach the account.
                let reached = name.starts_with("send_") && *name != "send_message" || body.contains(REACHED);
                assert!(is_error && reached && !body.contains("nada foi enviado"), "{name}: {body}");
            }
            assert_eq!(u.asked.load(Ordering::SeqCst), calls.len());
            // Reactions, marking as read and reads never ask.
            for (name, args) in [
                ("send_reaction", json!({"recipient": to, "message_id": "M1", "emoji": "👍"})),
                ("mark_chat_read", json!({"recipient": to})),
                ("list_chats", json!({})),
            ] {
                call(&client, name, args).await;
            }
            assert_eq!(u.asked.load(Ordering::SeqCst), calls.len());
            // Without elicitation, or on a legacy session that declares it, the call goes out as before.
            for (answer, modern) in [(None, true), (None, false), (Some(ElicitationAction::Decline), false)] {
                let u = user(answer);
                let client = connect(&url, &u, modern).await;
                let (is_error, body) = call(&client, "delete_message", json!({"recipient": to, "message_id": "M2"})).await;
                assert!(is_error && body.contains(REACHED), "{body}");
                assert_eq!(u.asked.load(Ordering::SeqCst), 0);
            }
        }

        #[tokio::test]
        async fn confirm_sends_off_never_asks() {
            let (_dir, url) = serve_with(false).await;
            let u = user(Some(ElicitationAction::Decline));
            let client = connect(&url, &u, true).await;
            let (is_error, body) = call(&client, "send_message", json!({"recipient": "5511900000001", "message": "oi"})).await;
            assert!(is_error && body.contains(REACHED), "{body}");
            assert_eq!(u.asked.load(Ordering::SeqCst), 0);
        }

        #[tokio::test]
        async fn skills_are_served_with_their_digests() {
            let (_dir, url) = serve().await;
            let client = connect(&url, &user(None), true).await;
            let caps = &client.peer_info().unwrap().capabilities;
            assert!(caps.supports_skills() && caps.supports_tasks() && caps.resources.is_some());
            let skills = client.list_skills(None).await.unwrap();
            assert_eq!((skills.ttl_ms, skills.cache_scope), (Some(STATIC_TTL_MS), Some(CacheScope::Public)));
            assert_eq!(skills.skills.iter().map(|s| s.name()).collect::<Vec<_>>(), ["catch-up", "read-chats", "reply-with-care"]);
            for s in &skills.skills {
                let SkillResources::Files(files) = &s.resources else { panic!("{} lists no files", s.uri) };
                for f in files {
                    let read = client.read_resource(ReadResourceRequestParams::new(&f.uri)).await.unwrap();
                    assert_eq!((read.ttl_ms, read.cache_scope), (Some(STATIC_TTL_MS), Some(CacheScope::Public)));
                    let ResourceContents::TextResourceContents { text, .. } = &read.contents[0] else { panic!("{} is not text", f.uri) };
                    f.verify(text.as_bytes()).unwrap();
                }
                assert_eq!(client.get_skill(GetSkillRequestParams::new(&s.uri)).await.unwrap().skill.uri, s.uri);
            }
            let listed = client.list_resources(None).await.unwrap();
            let listed: Vec<&str> = listed.resources.iter().map(|r| r.uri.as_str()).collect();
            assert_eq!(listed, skills.skills.iter().map(|s| s.uri.as_str()).collect::<Vec<_>>());
            assert!(client.get_skill(GetSkillRequestParams::new("skill://nothing/SKILL.md")).await.is_err());
            assert!(client.read_resource(ReadResourceRequestParams::new("file:///etc/passwd")).await.is_err());
        }

        #[tokio::test]
        async fn download_media_is_a_task_only_for_a_client_that_accepts_one() {
            let (_dir, url) = serve().await;
            let args = json!({"message_id": "M1", "chat_jid": "5511900000001@s.whatsapp.net"});
            // Without the extension: the same synchronous call as before (the message is not stored here).
            let plain = connect(&url, &user(None), true).await;
            let (is_error, body) = call(&plain, "download_media", args.clone()).await;
            assert!(is_error && body.contains("Failed to download media"), "{body}");

            let u = User { tasks: true, ..user(None) };
            let client = connect(&url, &u, true).await;
            let request = CallToolRequestParams::new("download_media").with_arguments(args.as_object().unwrap().clone());
            let CallToolResponse::Task(t) = client.call_tool_once(request).await.unwrap() else { panic!("expected a task") };
            assert_eq!((t.task.ttl_ms, t.task.poll_interval_ms), (Some(tasks::TTL_MS), Some(tasks::POLL_MS)));
            let mut done = Value::Null;
            for _ in 0..200 {
                done = serde_json::to_value(client.get_task(GetTaskParams::new(&t.task.task_id)).await.unwrap()).unwrap();
                if done["status"] != "working" {
                    break;
                }
                tokio::time::sleep(std::time::Duration::from_millis(20)).await;
            }
            // A failed download is a completed task whose result is the tool error.
            assert_eq!(done["status"], "completed", "{done}");
            assert_eq!(done["result"]["isError"], true, "{done}");
            assert!(done["result"]["content"][0]["text"].as_str().is_some_and(|t| t.contains("Failed to download media")), "{done}");
            let e = client.get_task(GetTaskParams::new("no-such-task")).await.unwrap_err().to_string();
            assert!(e.contains("-32602") || e.contains("nknown task"), "{e}");
        }

        #[tokio::test]
        async fn discovery_and_the_tool_list_are_public_for_an_hour() {
            let (_dir, url) = serve().await;
            let client = connect(&url, &user(None), true).await;
            let tools = client.list_tools(None).await.unwrap();
            assert_eq!((tools.ttl_ms, tools.cache_scope), (Some(STATIC_TTL_MS), Some(CacheScope::Public)));
            for t in &tools.tools {
                assert_eq!(t.input_schema.get("type"), Some(&json!("object")), "{}", t.name);
            }
            // server/discover by hand: the client keeps only the negotiated version.
            let meta = json!({
                "io.modelcontextprotocol/protocolVersion": "2026-07-28",
                "io.modelcontextprotocol/clientInfo": {"name": "teste", "version": "1"},
                "io.modelcontextprotocol/clientCapabilities": {},
            });
            let body = reqwest::Client::new()
                .post(&url)
                .header("Accept", "application/json, text/event-stream")
                .header("MCP-Protocol-Version", "2026-07-28")
                .header("Mcp-Method", "server/discover")
                .json(&json!({"jsonrpc": "2.0", "id": 1, "method": "server/discover", "params": {"_meta": meta}}))
                .send()
                .await
                .unwrap()
                .text()
                .await
                .unwrap();
            let data = body.lines().find_map(|l| l.strip_prefix("data:")).map_or(body.as_str(), str::trim);
            let r: Value = serde_json::from_str(data).unwrap_or_else(|e| panic!("{e}: {body}"));
            let r = &r["result"];
            assert!(!r.is_null(), "{body}");
            assert_eq!((r["ttlMs"].as_u64(), r["cacheScope"].as_str()), (Some(STATIC_TTL_MS), Some("public")), "{r}");
            assert!(r["supportedVersions"].as_array().unwrap().contains(&json!("2026-07-28")), "{r}");
            let info = &r["_meta"]["io.modelcontextprotocol/serverInfo"];
            assert_eq!((info["name"].as_str(), info["title"].as_str()), (Some("whatsapp-mcp"), Some("WhatsApp")), "{r}");
            assert!(r["instructions"].as_str().is_some_and(|i| !i.is_empty()));
        }
    }

    /// What the client gets: (isError, JSON body) or the JSON-RPC error.
    fn wire(r: R) -> Result<(bool, serde_json::Value), ErrorData> {
        let CallToolResponse::Complete(r) = r.into_call_tool_result()? else { panic!("not complete") };
        let body = r.content[0].as_text().map(|t| t.text.clone()).unwrap_or_default();
        Ok((r.is_error == Some(true), serde_json::from_str(&body).unwrap_or(serde_json::Value::String(body))))
    }

    #[tokio::test]
    async fn failures_and_bad_arguments_are_tool_errors() {
        let (_d, srv) = server(false);
        let args = serde_json::from_value(json!({ "chat_jid": "1@g.us" })).unwrap();
        let (is_error, body) = wire(srv.get_chat(Parameters(args)).await).unwrap();
        assert!(is_error);
        assert_eq!(body, json!({ "success": false, "message": "No chat with JID 1@g.us" }));
        // A send that fails (no client) is a tool error too.
        let args = serde_json::from_value(json!({ "recipient": "5511900000001", "message": "oi" })).unwrap();
        let (is_error, body) = wire(srv.send_message(Parameters(args)).await).unwrap();
        assert!(is_error && body["success"] == false, "{body}");
        let args = serde_json::from_value(json!({ "recipient": "not a number", "message": "oi" })).unwrap();
        let (is_error, body) = wire(srv.send_message(Parameters(args)).await).unwrap();
        assert!(is_error && body["message"].as_str().unwrap().contains("not a number"), "{body}");
        let args = serde_json::from_value(json!({ "after": "yesterday" })).unwrap();
        let (is_error, body) = wire(srv.get_digest(Parameters(args)).await).unwrap();
        assert!(is_error && body["message"].as_str().unwrap().contains("ISO-8601"), "{body}");
        let args = serde_json::from_value(json!({ "jid": "1@s.whatsapp.net" })).unwrap();
        assert_eq!(
            wire(srv.get_last_interaction(Parameters(args)).await).unwrap(),
            (false, json!("No messages with 1@s.whatsapp.net found."))
        );
        assert_eq!(srv.get_info().server_info.name, "whatsapp-mcp");
    }

    #[tokio::test]
    async fn upload_urls_are_handed_out_only_for_a_clean_request() {
        let (_d, srv) = server(false);
        let call = |v: serde_json::Value| serde_json::from_value::<SendFileArgs>(v).unwrap();
        let args = call(json!({ "recipient": "5511900000001", "filename": "../laudo.pdf", "caption": "oi", "return_upload_url": true }));
        let (is_error, body) = wire(srv.send_file(Parameters(args)).await).unwrap();
        assert!(!is_error, "{body}");
        let url = body["upload_url"].as_str().unwrap();
        let token = url.strip_prefix("http://h:8090/upload/").unwrap();
        let slot = srv.ctx.uploads.as_ref().unwrap().take(token).unwrap();
        assert_eq!((slot.name.as_str(), slot.caption.as_str(), slot.voice), ("laudo.pdf", "oi", false));
        // Voice notes keep the flag.
        let args = serde_json::from_value(json!({ "recipient": "5511900000001", "filename": "a.mp3", "return_upload_url": true })).unwrap();
        let (_, body) = wire(srv.send_audio_message(Parameters(args)).await).unwrap();
        let token = body["upload_url"].as_str().unwrap().rsplit('/').next().unwrap().to_string();
        assert!(srv.ctx.uploads.as_ref().unwrap().take(&token).unwrap().voice);
        // Another source alongside, no extension or a bad recipient: each a tool error.
        let args = call(json!({ "recipient": "5511900000001", "filename": "a.pdf", "media_path": "/x.pdf", "return_upload_url": true }));
        assert!(wire(srv.send_file(Parameters(args)).await).unwrap().0);
        let args = call(json!({ "recipient": "5511900000001", "filename": "semextensao", "return_upload_url": true }));
        assert!(wire(srv.send_file(Parameters(args)).await).unwrap().0);
        let args = call(json!({ "recipient": "not a number", "filename": "a.pdf", "return_upload_url": true }));
        assert!(wire(srv.send_file(Parameters(args)).await).unwrap().0);
    }

    #[tokio::test]
    async fn digest_takes_plain_dates_and_sort_by_only_its_two_values() {
        let (_d, srv) = server(true);
        srv.ctx.store.store_chat("55@s.whatsapp.net", "Ana", chrono::Utc::now()).unwrap();
        srv.ctx.store.store_message("A", "55@s.whatsapp.net", "55", "oi", chrono::Utc::now(), false, &Default::default()).unwrap();
        let today = chrono::Utc::now().format("%Y-%m-%d").to_string();
        let args = serde_json::from_value(json!({ "after": today })).unwrap();
        let (is_error, body) = wire(srv.get_digest(Parameters(args)).await).unwrap();
        assert!(!is_error && body.as_str().unwrap().contains("## Ana"), "{body}");
        for ok in ["name", "last_active"] {
            assert!(serde_json::from_value::<ListChatsArgs>(json!({ "sort_by": ok })).is_ok());
        }
        assert!(serde_json::from_value::<ListChatsArgs>(json!({ "sort_by": "date" })).is_err());
    }

    #[tokio::test]
    async fn context_shared_by_neighbouring_matches_is_listed_once() {
        let (_d, srv) = server(true);
        let s = &srv.ctx.store;
        let t = chrono::Utc::now();
        s.store_chat("55@s.whatsapp.net", "Ana", t).unwrap();
        for (i, id) in ["A", "B", "C"].into_iter().enumerate() {
            s.store_message(id, "55@s.whatsapp.net", "55", "oi", t + chrono::Duration::seconds(i as i64), false, &Default::default())
                .unwrap();
        }
        let args = serde_json::from_value(json!({ "chat_jid": "55@s.whatsapp.net" })).unwrap();
        let out = serde_json::to_string(&srv.list_messages(Parameters(args)).await.unwrap()).unwrap();
        for id in ["A", "B", "C"] {
            assert_eq!(out.matches(&format!("Message ID: {id} ")).count(), 1, "{out}");
        }
    }
}
