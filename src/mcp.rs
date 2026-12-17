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

/// A result the client can read as data (`structuredContent`, matching the tool's
/// `outputSchema`) and, as before, as the same JSON in a text block.
fn structured(v: impl serde::Serialize) -> R {
    Ok(CallToolResult::structured(serde_json::to_value(v).map_err(anyhow::Error::from)?))
}

/// A list: the text block keeps the bare array older clients read, and `structuredContent`
/// wraps it in an object under `key`, the shape every protocol version accepts.
fn listed<T: serde::Serialize>(key: &str, items: Vec<T>) -> R {
    let items = serde_json::to_value(items).map_err(anyhow::Error::from)?;
    let mut r = CallToolResult::success(vec![ContentBlock::text(items.to_string())]);
    r.structured_content = Some(json!({ key: items }));
    Ok(r)
}

/// The outputSchema of a tool that returns `T`.
fn schema<T: JsonSchema + 'static>() -> Arc<JsonObject> {
    rmcp::handler::server::tool::schema_for_output::<T>()
}

/// A bot's list menu, as show_list_menu answers and its screen draws it.
#[derive(serde::Serialize, JsonSchema)]
struct ListMenu {
    /// The chat, as the call named it: select_list_option takes it back as `recipient`
    recipient: String,
    /// The menu message
    message_id: String,
    /// The options, in the menu's order
    options: Vec<MenuOption>,
}

#[derive(serde::Serialize, JsonSchema)]
struct MenuOption {
    /// What select_list_option takes as `row_id`
    id: String,
    title: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    description: Option<String>,
}

/// MCP Apps: the screen show_list_menu opens in hosts that draw `ui://` resources.
const UI_EXTENSION: &str = "io.modelcontextprotocol/ui";
const UI_MIME: &str = "text/html;profile=mcp-app";
const LIST_MENU_UI: &str = "ui://whatsapp-mcp/list-menu";
const LIST_MENU_HTML: &str = include_str!("list-menu.html");

/// Whether the client draws MCP Apps screens: only then do tools point at one.
fn draws_apps(context: &RequestContext<RoleServer>) -> bool {
    context
        .client_capabilities()
        .and_then(|c| c.extensions?.remove(UI_EXTENSION))
        .and_then(|ui| ui.get("mimeTypes")?.as_array().map(|m| m.iter().any(|t| t == UI_MIME)))
        .unwrap_or(false)
}

/// New messages from others, in every chat the server may read. Subscribe to hear of each one.
const INBOX: &str = "whatsapp://inbox";
/// One chat's messages: this prefix and the chat JID.
const CHAT_PREFIX: &str = "whatsapp://chat/";
/// How many recent messages reading a message resource returns.
const RESOURCE_MESSAGES: u32 = 20;

fn inbox_resource() -> Resource {
    Resource::new(INBOX, "inbox")
        .with_description("The latest WhatsApp messages across chats. Subscribe to be told when someone sends a new one.")
        .with_mime_type("text/plain")
}

/// The subscribable URIs of a request: the inbox, and chat URIs for chats the server may read.
fn subscribable(store: &Store, uri: &str) -> bool {
    uri == INBOX || uri.strip_prefix(CHAT_PREFIX).is_some_and(|jid| !jid.is_empty() && store.allowed(jid))
}

fn list_menu_resource() -> Resource {
    Resource::new(LIST_MENU_UI, "list-menu")
        .with_description("Screen with a bot's list menu options as buttons; tapping one calls select_list_option")
        .with_mime_type(UI_MIME)
        .with_size(LIST_MENU_HTML.len() as u64)
}

/// What a tool that sends or changes something answers.
#[derive(serde::Serialize, JsonSchema)]
struct Status {
    /// True when it went through; a failure comes back as an error result instead
    success: bool,
    /// What was done, with the new message's ID when one was sent
    message: String,
}

/// send_file and send_audio_message: a status, or with return_upload_url where to upload.
#[derive(serde::Serialize, JsonSchema)]
struct SendResult {
    success: bool,
    message: String,
    /// One-shot URL to PUT the file to (return_upload_url only)
    #[serde(skip_serializing_if = "Option::is_none")]
    upload_url: Option<String>,
    /// A curl command that uploads a file to upload_url
    #[serde(skip_serializing_if = "Option::is_none")]
    example: Option<String>,
    /// Seconds until upload_url stops working
    #[serde(skip_serializing_if = "Option::is_none")]
    expires_in_seconds: Option<u64>,
}

#[derive(serde::Serialize, JsonSchema)]
struct Contacts {
    contacts: Vec<crate::store::Contact>,
}

#[derive(serde::Serialize, JsonSchema)]
struct Chats {
    chats: Vec<crate::store::Chat>,
}

/// download_media's metadata; the file itself follows as an image or resource block.
#[derive(serde::Serialize, JsonSchema, Default)]
struct Download {
    success: bool,
    message: String,
    /// Where the file is, as a path on the host
    file_path: String,
    mime_type: String,
    size_bytes: u64,
    /// The voice note's transcript
    #[serde(skip_serializing_if = "Option::is_none")]
    transcription: Option<String>,
    /// Set while the transcript is not ready yet
    #[serde(skip_serializing_if = "Option::is_none")]
    transcription_pending: Option<String>,
    /// Why there is no transcript
    #[serde(skip_serializing_if = "Option::is_none")]
    transcription_error: Option<String>,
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
pub struct PairArgs {
    /// Your own WhatsApp number with the country code, digits only (e.g. 5543999999999). Given, the
    /// reply is an 8-character code to type on the phone instead of a QR code: the way to pair when
    /// this conversation is on the same phone's screen. Omitted, the reply is the QR code as an image.
    #[serde(default)]
    phone_number: Option<String>,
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
    // x-mcp-header (MCP 2026-07-28): clients copy the chat into `Mcp-Param-Chat`, so a gateway can
    // log, route or limit by chat without reading the body; rmcp refuses a header that disagrees.
    #[schemars(extend("x-mcp-header" = "Chat"))]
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
    #[schemars(extend("x-mcp-header" = "Chat"))]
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
    #[schemars(extend("x-mcp-header" = "Chat"))]
    recipient: String,
    /// The ID of a text message you sent
    message_id: String,
    /// The new text
    message: String,
}

#[derive(Deserialize, JsonSchema)]
pub struct DeleteMessageArgs {
    /// The chat the message was sent to: a phone number with country code or a JID
    #[schemars(extend("x-mcp-header" = "Chat"))]
    recipient: String,
    /// The ID of a message you sent
    message_id: String,
}

#[derive(Deserialize, JsonSchema)]
pub struct ReactionArgs {
    /// The chat of the message: a phone number with country code or a JID
    #[schemars(extend("x-mcp-header" = "Chat"))]
    recipient: String,
    /// The ID of the message to react to
    message_id: String,
    /// One emoji, e.g. "👍"; an empty string removes your reaction
    emoji: String,
}

#[derive(Deserialize, JsonSchema)]
pub struct ListOptionArgs {
    /// The chat of the menu: a phone number with country code or a JID
    #[schemars(extend("x-mcp-header" = "Chat"))]
    recipient: String,
    /// The ID of the menu message (the one listing "- option [id]" lines)
    message_id: String,
    /// The id in brackets after the chosen option, exactly as that message shows it
    row_id: String,
}

#[derive(Deserialize, JsonSchema)]
pub struct MenuArgs {
    /// The chat of the menu: a phone number with country code or a JID
    #[schemars(extend("x-mcp-header" = "Chat"))]
    recipient: String,
    /// The ID of the menu message (the one listing "- option [id]" lines)
    message_id: String,
}

#[derive(Deserialize, JsonSchema)]
pub struct ChatArgs {
    /// The chat: a phone number with country code or a JID
    #[schemars(extend("x-mcp-header" = "Chat"))]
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
    #[schemars(extend("x-mcp-header" = "Chat"))]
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
    #[schemars(extend("x-mcp-header" = "Chat"))]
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
    #[schemars(extend("x-mcp-header" = "Chat"))]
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
    structured(Status { success: true, message: result.map_err(Into::into)? })
}

#[tool_router]
impl Server {
    pub fn new(ctx: Arc<Ctx>) -> Self {
        let mut tool_router = Self::tool_router();
        if ctx.read_only {
            for name in [
                "send_message",
                "send_file",
                "send_audio_message",
                "edit_message",
                "delete_message",
                "send_reaction",
                "mark_chat_read",
                "select_list_option",
                // Changes the session: in read-only mode pairing stays with the operator (log or WHATSAPP_PAIR_PHONE).
                "pair",
            ] {
                tool_router.remove_route(name);
            }
        }
        Self { ctx, tool_router }
    }

    #[tool(
        title = "Buscar contatos",
        output_schema = schema::<Contacts>(),
        description = "Search WhatsApp contacts by name or phone number.",
        annotations(read_only_hint = true, destructive_hint = false, idempotent_hint = true, open_world_hint = false)
    )]
    async fn search_contacts(&self, Parameters(a): Parameters<QueryArgs>) -> R {
        listed("contacts", self.ctx.store.search_contacts(&a.query)?)
    }

    #[tool(
        title = "Listar mensagens",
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
        title = "Buscar mensagens",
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
        title = "Listar conversas",
        output_schema = schema::<Chats>(),
        description = "Get WhatsApp chats matching specified criteria.",
        annotations(read_only_hint = true, destructive_hint = false, idempotent_hint = true, open_world_hint = false)
    )]
    async fn list_chats(&self, Parameters(a): Parameters<ListChatsArgs>) -> R {
        let s = &self.ctx.store;
        listed(
            "chats",
            s.list_chats(
                a.query.as_deref(),
                a.limit.min(MAX_LIMIT),
                a.page,
                a.include_last_message,
                a.sort_by == SortBy::Name,
                a.unread_only,
            )?,
        )
    }

    #[tool(
        title = "Ver conversa",
        output_schema = schema::<crate::store::Chat>(),
        description = "Get WhatsApp chat metadata by JID.",
        annotations(read_only_hint = true, destructive_hint = false, idempotent_hint = true, open_world_hint = false)
    )]
    async fn get_chat(&self, Parameters(a): Parameters<GetChatArgs>) -> R {
        match self.ctx.store.get_chat(&a.chat_jid, a.include_last_message)? {
            Some(chat) => structured(chat),
            None => fail(format!("No chat with JID {}", a.chat_jid)),
        }
    }

    #[tool(
        title = "Conversa com o contato",
        output_schema = schema::<crate::store::Chat>(),
        description = "Get WhatsApp chat metadata by sender phone number.",
        annotations(read_only_hint = true, destructive_hint = false, idempotent_hint = true, open_world_hint = false)
    )]
    async fn get_direct_chat_by_contact(&self, Parameters(a): Parameters<PhoneArgs>) -> R {
        match self.ctx.store.direct_chat_by_phone(&a.sender_phone_number)? {
            Some(chat) => structured(chat),
            None => fail(format!("No direct chat with phone number {}", a.sender_phone_number)),
        }
    }

    #[tool(
        title = "Conversas do contato",
        output_schema = schema::<Chats>(),
        description = "Get all WhatsApp chats involving the contact.",
        annotations(read_only_hint = true, destructive_hint = false, idempotent_hint = true, open_world_hint = false)
    )]
    async fn get_contact_chats(&self, Parameters(a): Parameters<ContactChatsArgs>) -> R {
        listed("chats", self.ctx.store.contact_chats(&a.jid, a.limit.min(MAX_LIMIT), a.page)?)
    }

    #[tool(
        title = "Última interação",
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
        title = "Contexto da mensagem",
        output_schema = schema::<crate::store::MessageContext>(),
        description = "Get context around a specific WhatsApp message.",
        annotations(read_only_hint = true, destructive_hint = false, idempotent_hint = true, open_world_hint = false)
    )]
    async fn get_message_context(&self, Parameters(a): Parameters<ContextArgs>) -> R {
        let chat = a.chat_jid.as_deref().filter(|c| !c.is_empty());
        match self.ctx.store.message_context(&a.message_id, chat, a.before.min(MAX_CONTEXT), a.after.min(MAX_CONTEXT))? {
            Some(ctx) => structured(ctx),
            None => fail(format!("No message with ID {}", a.message_id)),
        }
    }

    #[tool(
        title = "Enviar mensagem",
        output_schema = schema::<Status>(),
        description = "Send a WhatsApp message to a person or group. For group chats use the JID.\n\nReturns a dictionary containing success status and a status message",
        annotations(read_only_hint = false, destructive_hint = false, idempotent_hint = false, open_world_hint = true)
    )]
    async fn send_message(&self, Parameters(a): Parameters<SendMessageArgs>) -> R {
        self.allowed_recipient(&a.recipient)?;
        status(self.ctx.wa.send(&a.recipient, &a.message, None, false, a.reply_to_message_id.as_deref()).await)
    }

    #[tool(
        title = "Escolher opção do menu",
        output_schema = schema::<Status>(),
        description = "Choose an option of a bot's list menu (\"- option [id]\" lines in a received message), as tapping it on the phone does. Use it when a bot keeps answering typed text with the same menu or \"I did not understand\": many only accept the tapped option. Take the id from the latest menu, since bots change them on every menu.\n\nReturns a dictionary containing success status and a status message",
        annotations(read_only_hint = false, destructive_hint = false, idempotent_hint = false, open_world_hint = true)
    )]
    async fn select_list_option(&self, Parameters(a): Parameters<ListOptionArgs>) -> R {
        self.allowed_recipient(&a.recipient)?;
        status(self.ctx.wa.select_list_option(&a.recipient, &a.message_id, &a.row_id).await)
    }

    #[tool(
        title = "Ver menu do bot",
        output_schema = schema::<ListMenu>(),
        description = "Show the options of a bot's list menu (a received message with \"- option [id]\" lines) with their ids for select_list_option. Hosts that draw MCP Apps show them as buttons the user taps.",
        annotations(read_only_hint = true, destructive_hint = false, idempotent_hint = true, open_world_hint = false)
    )]
    async fn show_list_menu(&self, Parameters(a): Parameters<MenuArgs>) -> R {
        self.allowed_recipient(&a.recipient)?;
        let (_, menu) = self.ctx.wa.menu(&a.recipient, &a.message_id).await?;
        let options = crate::wa::list_rows(&menu)
            .map(|(id, title, description)| MenuOption {
                id: id.to_string(),
                title: title.to_string(),
                description: description.map(str::to_string),
            })
            .collect();
        structured(ListMenu { recipient: a.recipient, message_id: a.message_id, options })
    }

    #[tool(
        title = "Editar mensagem",
        output_schema = schema::<Status>(),
        description = "Edit the text of a WhatsApp text message you sent. WhatsApp only accepts edits in the first 15 minutes or so after sending.\n\nReturns a dictionary containing success status and a status message",
        annotations(read_only_hint = false, destructive_hint = true, idempotent_hint = true, open_world_hint = true)
    )]
    async fn edit_message(&self, Parameters(a): Parameters<EditMessageArgs>) -> R {
        self.allowed_recipient(&a.recipient)?;
        status(self.ctx.wa.edit(&a.recipient, &a.message_id, &a.message).await)
    }

    #[tool(
        title = "Apagar mensagem",
        output_schema = schema::<Status>(),
        description = "Delete a WhatsApp message you sent, for everyone in the chat.\n\nReturns a dictionary containing success status and a status message",
        annotations(read_only_hint = false, destructive_hint = true, idempotent_hint = true, open_world_hint = true)
    )]
    async fn delete_message(&self, Parameters(a): Parameters<DeleteMessageArgs>) -> R {
        self.allowed_recipient(&a.recipient)?;
        status(self.ctx.wa.delete(&a.recipient, &a.message_id).await)
    }

    #[tool(
        title = "Reagir à mensagem",
        output_schema = schema::<Status>(),
        description = "React to a WhatsApp message with an emoji, or remove your reaction with an empty emoji.\n\nReturns a dictionary containing success status and a status message",
        annotations(read_only_hint = false, destructive_hint = true, idempotent_hint = true, open_world_hint = true)
    )]
    async fn send_reaction(&self, Parameters(a): Parameters<ReactionArgs>) -> R {
        self.allowed_recipient(&a.recipient)?;
        status(self.ctx.wa.react(&a.recipient, &a.message_id, &a.emoji).await)
    }

    #[tool(
        title = "Marcar conversa como lida",
        output_schema = schema::<Status>(),
        description = "Mark every unread message of a WhatsApp chat as read: the senders see blue ticks and the chat shows as read on your phone.\n\nReturns a dictionary containing success status and a status message",
        annotations(read_only_hint = false, destructive_hint = false, idempotent_hint = true, open_world_hint = true)
    )]
    async fn mark_chat_read(&self, Parameters(a): Parameters<ChatArgs>) -> R {
        self.allowed_recipient(&a.recipient)?;
        status(self.ctx.wa.mark_read(&a.recipient).await)
    }

    #[tool(
        title = "Resumo do período",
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
        title = "Enviar arquivo",
        output_schema = schema::<SendResult>(),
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
        title = "Enviar mensagem de voz",
        output_schema = schema::<SendResult>(),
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
        title = "Parear o WhatsApp",
        description = "Link this server to WhatsApp as a linked device, or say that it already is.\n\nAlready paired: changes nothing and says so. Not paired: returns the current pairing QR code as an image (scan it in WhatsApp → Linked devices → Link a device; each code lasts about 20 s, call again for the next one), or, with phone_number, an 8-character code to type after choosing 'Link with phone number instead'. Logged out by WhatsApp: sets the dead session aside (kept on disk, not deleted) and starts a new one first.",
        annotations(read_only_hint = false, destructive_hint = false, idempotent_hint = false, open_world_hint = true)
    )]
    async fn pair(&self, Parameters(a): Parameters<PairArgs>) -> R {
        pair(&self.ctx.wa, a.phone_number.filter(|p| !p.trim().is_empty()), PAIR_WAIT).await
    }

    #[tool(
        title = "Baixar mídia",
        output_schema = schema::<Download>(),
        description = "Download media from a WhatsApp message and return its content.\n\nReturns a JSON text block with success status, message, file_path, mime_type and size_bytes (plus transcription, transcription_pending or transcription_error for audio), followed by the file itself: an image block for pictures, an audio block for audio and voice notes, an embedded resource (base64 blob) for everything else. Files over the inline limit come back as a resource_link to the file on the server's disk instead. A client that accepts MCP tasks gets a task, which waits for the transcript instead of returning transcription_pending.",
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

/// How long pair waits for WhatsApp to offer a QR code, before and after asking for a new connection.
const PAIR_WAIT: std::time::Duration = std::time::Duration::from_secs(25);

/// The pair tool's work, apart from the server for the tests.
async fn pair(wa: &Wa, phone: Option<String>, wait: std::time::Duration) -> R {
    use crate::wa::PairState;
    if let PairState::Paired { connected, phone } = wa.pair_state() {
        let how = if connected { "" } else { " (reconnecting right now)" };
        return text(format!(
            "Already paired as +{phone}{how}. Nothing was changed. To link this server again, first remove it on the phone (WhatsApp → Linked devices), then call pair."
        ));
    }
    let deadline = tokio::time::Instant::now() + wait;
    loop {
        match wa.pair_state() {
            PairState::Paired { phone, .. } => return text(format!("Paired as +{phone}.")),
            PairState::CodePending { .. } | PairState::WaitingQr { .. } if phone.is_some() => {
                let (code, valid_for) = wa.pair_code(phone.as_deref().unwrap_or_default()).await?;
                let shown = if code.len() == 8 { format!("{}-{}", &code[..4], &code[4..]) } else { code };
                return text(format!(
                    "Pairing code: {shown} (valid {} s)\nOn the phone: WhatsApp → Linked devices → Link a device → Link with phone number instead, and type the code.",
                    valid_for.as_secs()
                ));
            }
            // Too close to expiring to scan: the next code comes within a second or two.
            PairState::WaitingQr { code, valid_for } if valid_for >= std::time::Duration::from_secs(5) => {
                let png = crate::qr::png(&code)?;
                let b64 = base64::engine::general_purpose::STANDARD.encode(png);
                return Ok(CallToolResult::success(vec![
                    ContentBlock::text(format!(
                        "Scan within {} s: WhatsApp → Linked devices → Link a device. Expired? Call pair again for the next code. On this same phone? Call pair with phone_number instead.",
                        valid_for.as_secs()
                    )),
                    ContentBlock::image(b64, "image/png"),
                ]));
            }
            PairState::CodePending { code, valid_for } => {
                return text(format!(
                    "A pairing code is pending: {code} (valid {} s). Type it on the phone, or call pair again once it expires for a QR code.",
                    valid_for.as_secs()
                ));
            }
            // Logged out (set aside first), stopped, or out of QR codes: a new client. Claimed
            // atomically, so concurrent calls start one; the others just wait for its code.
            PairState::LoggedOut | PairState::Stopped | PairState::QrExpired => {
                wa.claim_restart();
            }
            _ => {}
        }
        if tokio::time::Instant::now() >= deadline {
            return fail("WhatsApp has not offered a QR code yet: the server is still connecting. Try pair again in a minute.");
        }
        tokio::time::sleep(std::time::Duration::from_millis(300)).await;
    }
}

#[allow(deprecated)]
use rmcp::model::LoggingLevel as Level;

/// download_media's work: the file, its metadata and, for a voice note, its transcript.
#[allow(deprecated)] // the log levels: logging is deprecated, kept until a revision removes it
async fn fetch_media(ctx: &Ctx, a: DownloadArgs, wait_for_transcript: bool, progress: Progress) -> R {
    // Normalized like a recipient; status@broadcast and the like are kept as given.
    let jid = crate::wa::recipient_jid(&a.chat_jid).map(|j| j.to_string()).unwrap_or_else(|_| a.chat_jid.trim().to_string());
    if !ctx.store.allowed(&jid) {
        return fail(format!("{} is not in the allowed chats", a.chat_jid));
    }
    progress.report(0.0, Some(2.0), "downloading the media").await;
    progress.log(Level::Debug, &format!("downloading the media of {} in {jid}", a.message_id)).await;
    let (_, path) = match ctx.wa.download(&a.message_id, &jid).await {
        Ok(r) => r,
        Err(e) => {
            log::warn!("download {} failed: {e:#}", a.message_id);
            progress.log(Level::Warning, &format!("download of {} failed: {e:#}", a.message_id)).await;
            return fail(format!("Failed to download media: {e:#}"));
        }
    };
    // The row the transcript belongs to: a LID chat is stored under its phone number.
    let chat = ctx.wa.canonical_jid(&jid).await;
    let host_path = ctx.paths.to_host(&path.to_string_lossy());
    let mime = media::mime_of(&path);
    let size = tokio::fs::metadata(&path).await.map(|m| m.len()).unwrap_or(0);
    let mut info = Download {
        success: true,
        message: "Media downloaded successfully".into(),
        file_path: host_path.clone(),
        mime_type: mime.clone(),
        size_bytes: size,
        ..Default::default()
    };
    if mime.starts_with("audio/")
        && let Some(t) = &ctx.transcriber
    {
        progress.report(1.0, Some(2.0), "transcribing the voice note").await;
        progress.log(Level::Info, "transcribing the voice note").await;
        let mut outcome = t.transcription(&a.message_id, &chat, &path).await;
        // A task has no client timeout to beat: wait the transcription out, a `wait` at a time.
        while wait_for_transcript && outcome == Outcome::Pending {
            // WHISPER_WAIT_S may be 0: never spin.
            tokio::time::sleep(std::time::Duration::from_secs(1)).await;
            outcome = t.transcription(&a.message_id, &chat, &path).await;
        }
        match outcome {
            Outcome::Text(text) => info.transcription = Some(text),
            Outcome::Pending => {
                info.transcription_pending = Some("Still transcribing; call download_media again in about 30 seconds".into())
            }
            Outcome::Error(e) | Outcome::Unreachable(e) => {
                progress.log(Level::Warning, &format!("no transcript: {e}")).await;
                info.transcription_error = Some(e)
            }
        }
    }
    if size > ctx.max_inline {
        info.message =
            format!("Media downloaded successfully; over the {}-byte inline limit, so only a link to the file is returned", ctx.max_inline);
        let mut r = structured(info)?;
        r.content.push(file_link(&host_path, &mime, size));
        return Ok(r);
    }
    let data = tokio::fs::read(&path).await.map_err(anyhow::Error::from)?;
    let mut r = structured(info)?;
    r.content.push(file_block(&base64::engine::general_purpose::STANDARD.encode(data), &mime, &host_path));
    Ok(r)
}

/// The file inline: pictures clients render as an image, audio as audio, the rest (svg, heic,
/// video, documents) as an embedded resource.
fn file_block(b64: &str, mime: &str, host_path: &str) -> ContentBlock {
    match mime {
        "image/jpeg" | "image/png" | "image/gif" | "image/webp" => ContentBlock::image(b64, mime),
        m if m.starts_with("audio/") => ContentBlock::audio(b64, mime),
        _ => ContentBlock::resource(ResourceContents::blob(b64, media::file_uri(host_path)).with_mime_type(mime)),
    }
}

/// A file too big to inline, as a resource_link to where it is on disk.
///
/// shortcut: a file:// URI that resources/read does not serve (only a client on the same machine
/// opens it); serve media over resources/read if remote clients need the bytes.
fn file_link(host_path: &str, mime: &str, size: u64) -> ContentBlock {
    let name = host_path.rsplit('/').next().unwrap_or(host_path);
    ContentBlock::resource_link(
        Resource::new(media::file_uri(host_path), name)
            .with_mime_type(mime)
            .with_size(size)
            .with_description("The downloaded file on the WhatsApp server's disk, too big to return inline"),
    )
}

impl Server {
    /// The inbox or a chat as text, newest last; `None` for a URI that names neither.
    fn read_messages(&self, uri: &str) -> Result<Option<ReadResourceResult>, ErrorData> {
        let chat_jid = match uri.strip_prefix(CHAT_PREFIX) {
            _ if uri == INBOX => None,
            Some(jid) if subscribable(&self.ctx.store, uri) => Some(jid.to_string()),
            _ => return Ok(None),
        };
        let filter = MessageFilter { chat_jid, limit: RESOURCE_MESSAGES, ..Default::default() };
        let mut found = self.ctx.store.list_messages(&filter).map_err(|e| ErrorData::internal_error(format!("{e:#}"), None))?;
        found.reverse();
        let body = format_messages(&self.ctx.store, &found);
        Ok(Some(ReadResourceResult::new(vec![ResourceContents::text(body, uri).with_mime_type("text/plain")])))
    }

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
        structured(SendResult {
            success: true,
            message: "Nothing sent yet: PUT the file to upload_url and the message goes out when the upload completes; \
                      the response to the PUT is the send result"
                .into(),
            example: Some(format!("curl -sS -T /path/to/file '{url}'")),
            upload_url: Some(url),
            expires_in_seconds: Some(crate::upload::TTL.as_secs()),
        })
    }

    async fn send_outgoing(&self, a: SendFileArgs, voice: bool) -> Result<String, Fail> {
        self.allowed_recipient(&a.recipient)?;
        let file = media::outgoing(&self.ctx.paths, self.ctx.allowed_chat(), &a.media_path, &a.content_base64, &a.filename)
            .await
            .map_err(|e| e.context("Invalid file content"))?;
        Ok(self.ctx.wa.send(&a.recipient, &a.caption, Some(file), voice, a.reply_to_message_id.as_deref()).await?)
    }
}

/// Shortest `MCP_AUTH_TOKEN` accepted: 32 characters, e.g. `openssl rand -hex 32` gives 64.
pub const MIN_TOKEN_LEN: usize = 32;

/// Puts `/mcp` behind a static bearer token (RFC 6750): a request without it, or with another,
/// gets a 401 with `WWW-Authenticate`, before the MCP layer reads anything. `None` leaves the
/// endpoint open, as before.
///
/// shortcut: one shared token, no OAuth (no RFC 9728 metadata or RFC 8707 audience: there is no
/// authorization server to announce); upgrade when a gateway can get audience-bound tokens.
pub fn require_bearer(app: axum::Router, token: Option<String>) -> axum::Router {
    use axum::http::{HeaderValue, StatusCode, header};
    use axum::response::{IntoResponse, Response};
    let Some(token) = token else { return app };
    let expected = Arc::new(format!("Bearer {token}").into_bytes());
    app.layer(axum::middleware::from_fn(move |req: axum::extract::Request, next: axum::middleware::Next| {
        let expected = Arc::clone(&expected);
        async move {
            let given = req.headers().get(header::AUTHORIZATION).map(HeaderValue::as_bytes);
            if given.is_some_and(|g| same(g, &expected)) {
                return next.run(req).await;
            }
            let challenge = if given.is_some() {
                r#"Bearer realm="whatsapp-mcp", error="invalid_token", error_description="The access token is not valid""#
            } else {
                r#"Bearer realm="whatsapp-mcp""#
            };
            let mut response: Response = StatusCode::UNAUTHORIZED.into_response();
            response.headers_mut().insert(header::WWW_AUTHENTICATE, HeaderValue::from_static(challenge));
            response
        }
    }))
}

/// Compares in time that depends on the length only, so the token cannot be guessed byte by byte.
fn same(a: &[u8], b: &[u8]) -> bool {
    a.len() == b.len() && a.iter().zip(b).fold(0u8, |acc, (x, y)| acc | (x ^ y)) == 0
}

/// The MCP endpoint's HTTP rules. A request whose `Origin` is not in `allowed_origins`
/// (`,`-separated, e.g. `https://app.example.com,http://localhost:*`) gets a 403, so a web page
/// cannot drive the account from the user's browser (DNS rebinding included); clients outside a
/// browser send no `Origin` and pass. Any `Host` is accepted: clients reach this behind proxies.
pub fn http_config(allowed_origins: &str) -> rmcp::transport::streamable_http_server::StreamableHttpServerConfig {
    rmcp::transport::streamable_http_server::StreamableHttpServerConfig::default()
        .disable_allowed_hosts()
        .with_allowed_origins(allowed_origins.split(',').map(str::trim).filter(|o| !o.is_empty()))
        .enforce_origin_validation()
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

/// The server's and every tool's icon: a PNG (which every client that draws icons reads) and the
/// SVG it is drawn from, as data: URIs so they work behind any proxy and host name.
static ICONS: LazyLock<Vec<Icon>> = LazyLock::new(|| {
    let uri = |mime: &str, bytes: &[u8]| format!("data:{mime};base64,{}", base64::engine::general_purpose::STANDARD.encode(bytes));
    vec![
        Icon::new(uri("image/png", include_bytes!("icon.png"))).with_mime_type("image/png").with_sizes(vec!["64x64".into()]),
        Icon::new(uri("image/svg+xml", include_bytes!("icon.svg"))).with_mime_type("image/svg+xml").with_sizes(vec!["any".into()]),
    ]
});

/// One per process: every session's handler shares it, so a taskId holds across connections.
static TASKS: LazyLock<Tasks> = LazyLock::new(Tasks::new);

/// Whether the session speaks 2026-07-28, which knows the cache hints.
fn modern(context: &RequestContext<RoleServer>) -> bool {
    context.protocol_version().is_some_and(|v| v.as_str() >= ProtocolVersion::V_2026_07_28.as_str())
}

/// The lists (tools, resources, skills) are a few dozen entries, so they fit one page and no
/// `nextCursor` is ever handed out: any cursor, "" included, is one this server never issued,
/// and the spec asks for -32602 rather than silently starting over.
fn single_page(request: Option<PaginatedRequestParams>) -> Result<(), ErrorData> {
    match request.and_then(|r| r.cursor) {
        Some(c) => Err(ErrorData::invalid_params(format!("invalid cursor {c:?}: this list has a single page"), None)),
        None => Ok(()),
    }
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
        "select_list_option" => format!("Escolher a opção [{}] do menu {} na conversa com {to}", arg("row_id"), arg("message_id")),
        _ => return None,
    };
    Some(format!("{what}. Não dá para desfazer. Confirma?"))
}

/// How long a confirmation question stays answerable.
const CONFIRM_TTL: std::time::Duration = std::time::Duration::from_secs(600);

/// The `requestState` of a confirmation: sealed (HMAC-SHA256, a key per process) to the tool and
/// its exact arguments, valid for [`CONFIRM_TTL`] and redeemable once. Without it a client could
/// answer "accept" to a question never asked, or change the message after the user saw it.
///
/// shortcut: not bound to a user (the server has one shared token, no principal); bind the
/// principal in the associated data if per-user auth arrives.
struct Confirms {
    codec: RequestStateCodec,
    redeemed: std::sync::Mutex<std::collections::HashMap<Vec<u8>, std::time::Instant>>,
}

impl Confirms {
    fn new() -> Self {
        let key: [u8; 32] = crate::upload::random().expect("/dev/urandom for the confirmation key");
        Confirms { codec: RequestStateCodec::try_new(key.to_vec()).expect("a 32-byte key"), redeemed: Default::default() }
    }

    /// What the state is bound to: the tool and its arguments, keys sorted (serde_json's map).
    fn bound(name: &str, args: Option<&JsonObject>) -> Vec<u8> {
        format!("whatsapp-mcp/confirm|{name}|{}", serde_json::to_string(&args).unwrap_or_default()).into_bytes()
    }

    fn seal(&self, name: &str, args: Option<&JsonObject>) -> String {
        let nonce: [u8; 16] = crate::upload::random().expect("/dev/urandom for a confirmation nonce");
        let bound = Self::bound(name, args);
        self.codec.seal_with(&nonce, &SealOptions::new().associated_data(&bound).ttl(CONFIRM_TTL))
    }

    /// Whether `state` was sealed for exactly this call, is still valid and was not used before.
    fn redeem(&self, state: &str, name: &str, args: Option<&JsonObject>) -> bool {
        let Ok(nonce) = self.codec.open_with(state, &Self::bound(name, args)) else { return false };
        let now = std::time::Instant::now();
        let mut redeemed = self.redeemed.lock().unwrap_or_else(|e| e.into_inner());
        redeemed.retain(|_, until| *until > now);
        redeemed.insert(nonce, now + CONFIRM_TTL).is_none()
    }
}

static CONFIRMS: LazyLock<Confirms> = LazyLock::new(Confirms::new);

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
    let (name, args) = (request.name.as_ref(), request.arguments.as_ref());
    let message = confirm_message(name, args)?;
    // An answer counts only with the state of the question it answers; anything else asks again.
    let answer = request.input_responses.as_ref().and_then(|r| r.get(CONFIRM));
    let Some(answer) = answer.filter(|_| request.request_state.as_deref().is_some_and(|s| CONFIRMS.redeem(s, name, args))) else {
        let ask = ElicitRequestParams::FormElicitationParams {
            meta: None,
            message,
            requested_schema: ElicitationSchema::new(Default::default()),
        };
        let asks = std::collections::BTreeMap::from([(CONFIRM.to_string(), InputRequest::Elicitation(ElicitRequest::new(ask)))]);
        return Some(InputRequiredResult::new(Some(asks), Some(CONFIRMS.seal(name, args))).into());
    };
    // Anything but a well-formed accept counts as no.
    if serde_json::from_value::<ElicitResult>(answer.clone()).is_ok_and(|r| r.action == ElicitationAction::Accept) {
        return None;
    }
    let body = Status {
        success: false,
        message: "O usuário não confirmou; nada foi enviado nem alterado. Não tente de novo sem ele pedir.".into(),
    };
    Some(CallToolResult::structured(serde_json::to_value(body).ok()?).into())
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
        request: Option<PaginatedRequestParams>,
        context: rmcp::service::RequestContext<rmcp::RoleServer>,
    ) -> Result<ListToolsResult, ErrorData> {
        single_page(request)?;
        // Peers before 2026-07-28 do not know the hints.
        // The screen's buttons send, so read-only mode keeps the tool without it.
        let apps = !self.ctx.read_only && draws_apps(&context);
        let tools = self
            .tool_router
            .list_all()
            .into_iter()
            .map(|t| {
                let t = t.with_icons(ICONS.clone());
                if apps && t.name == "show_list_menu" {
                    t.with_meta(MetaObject(json!({"ui": {"resourceUri": LIST_MENU_UI}}).as_object().unwrap().clone()))
                } else {
                    t
                }
            })
            .collect();
        let mut result = ListToolsResult::with_all_items(tools);
        if modern(&context) {
            // The list with the screen link is this client's own: a shared cache must not hand it to others.
            let scope = if apps { CacheScope::Private } else { CacheScope::Public };
            result = result.with_ttl_ms(STATIC_TTL_MS).with_cache_scope(scope);
        }
        Ok(result)
    }

    async fn call_tool(
        &self,
        request: CallToolRequestParams,
        context: rmcp::service::RequestContext<rmcp::RoleServer>,
    ) -> Result<CallToolResponse, ErrorData> {
        tasks::log_level(&context)?;
        if let Some(early) = self.ctx.confirm_sends.then(|| confirmation(&request, &context)).flatten() {
            return Ok(early);
        }
        self.tool_router.call(rmcp::handler::server::tool::ToolCallContext::new(self, request, context)).await
    }

    /// The skills again, as commands the user picks; fixed at startup (read-only mode).
    async fn list_prompts(
        &self,
        request: Option<PaginatedRequestParams>,
        context: RequestContext<RoleServer>,
    ) -> Result<ListPromptsResult, ErrorData> {
        single_page(request)?;
        let prompts = crate::prompts::list(self.ctx.read_only).into_iter().map(|p| p.with_icons(ICONS.clone())).collect();
        let mut result = ListPromptsResult::with_all_items(prompts);
        if modern(&context) {
            result = result.with_ttl_ms(STATIC_TTL_MS).with_cache_scope(CacheScope::Public);
        }
        Ok(result)
    }

    async fn get_prompt(
        &self,
        request: GetPromptRequestParams,
        _context: RequestContext<RoleServer>,
    ) -> Result<GetPromptResponse, ErrorData> {
        let guide = |name: &str| SKILLS.read(&format!("skill://{name}/SKILL.md")).and_then(|r| r.contents.into_iter().next());
        Ok(crate::prompts::get(&request.name, request.arguments.as_ref(), self.ctx.read_only, guide)?.into())
    }

    /// Prompt arguments as the user types them; a resource ref gets nothing (there are no templates).
    async fn complete(&self, request: CompleteRequestParams, _context: RequestContext<RoleServer>) -> Result<CompleteResult, ErrorData> {
        let Reference::Prompt(prompt) = &request.r#ref else { return Ok(CompleteResult::default()) };
        let store = &self.ctx.store;
        // The allowlist's views keep chats outside it out of the suggestions.
        let chats = |typed: &str| {
            let found = store.list_chats(Some(typed), 20, 0, false, false, false).unwrap_or_default();
            found.into_iter().map(|c| c.name.filter(|n| !n.is_empty()).unwrap_or(c.jid)).collect()
        };
        let values = crate::prompts::complete(&prompt.name, &request.argument.name, &request.argument.value, chats);
        let info = CompletionInfo::new(values).map_err(|e| ErrorData::internal_error(e, None))?;
        Ok(CompleteResult::new(info))
    }

    /// The skills are built into the binary: the same for every caller.
    async fn list_skills(
        &self,
        request: Option<PaginatedRequestParams>,
        _context: RequestContext<RoleServer>,
    ) -> Result<ListSkillsResult, ErrorData> {
        single_page(request)?;
        Ok(SKILLS.list().with_ttl_ms(STATIC_TTL_MS).with_cache_scope(CacheScope::Public))
    }

    async fn get_skill(&self, request: GetSkillRequestParams, _context: RequestContext<RoleServer>) -> Result<GetSkillResult, ErrorData> {
        Ok(SKILLS.get(&request.uri)?.with_ttl_ms(STATIC_TTL_MS).with_cache_scope(CacheScope::Public))
    }

    /// The skill files, the list menu screen and the inbox; each chat is the `whatsapp://chat/{jid}` template.
    async fn list_resources(
        &self,
        request: Option<PaginatedRequestParams>,
        context: RequestContext<RoleServer>,
    ) -> Result<ListResourcesResult, ErrorData> {
        single_page(request)?;
        let mut resources = SKILLS.resources();
        if !self.ctx.read_only {
            resources.push(list_menu_resource());
        }
        resources.push(inbox_resource());
        let mut result = ListResourcesResult::with_all_items(resources);
        if modern(&context) {
            result = result.with_ttl_ms(STATIC_TTL_MS).with_cache_scope(CacheScope::Public);
        }
        Ok(result)
    }

    /// One template: a chat's latest messages, subscribable like the inbox.
    async fn list_resource_templates(
        &self,
        request: Option<PaginatedRequestParams>,
        context: RequestContext<RoleServer>,
    ) -> Result<ListResourceTemplatesResult, ErrorData> {
        single_page(request)?;
        let chat = ResourceTemplate::new(format!("{CHAT_PREFIX}{{jid}}"), "chat")
            .with_description("The latest messages of one WhatsApp chat (its JID, as list_chats gives it). Subscribe to be told when someone sends a new one.")
            .with_mime_type("text/plain");
        let mut result = ListResourceTemplatesResult::with_all_items(vec![chat]);
        if modern(&context) {
            result = result.with_ttl_ms(STATIC_TTL_MS).with_cache_scope(CacheScope::Public);
        }
        Ok(result)
    }

    /// Only message resources are honored: the lists change only with a release, so there is no
    /// list_changed to send. A chat outside the allowlist is dropped from the acknowledgment.
    fn accepted_subscription_filter(&self, requested: &SubscriptionFilter) -> Option<SubscriptionFilter> {
        let uris = requested.resource_subscriptions.iter().flatten().filter(|u| subscribable(&self.ctx.store, u));
        Some(SubscriptionFilter::builder().resource_subscriptions(uris.cloned()).build())
    }

    /// Sends `resources/updated` for the inbox and for the chat each time someone else's message arrives.
    async fn listen(&self, context: rmcp::service::SubscriptionContext) -> Result<(), ErrorData> {
        let uris = context.accepted().resource_subscriptions.clone().unwrap_or_default();
        if uris.is_empty() {
            context.cancelled().await;
            return Ok(());
        }
        let mut incoming = self.ctx.wa.incoming.subscribe();
        loop {
            let chats = tokio::select! {
                () = context.cancelled() => return Ok(()),
                got = incoming.recv() => match got {
                    Ok(jid) => Some(jid),
                    // Messages were missed: every subscribed resource may have changed.
                    Err(tokio::sync::broadcast::error::RecvError::Lagged(_)) => None,
                    Err(tokio::sync::broadcast::error::RecvError::Closed) => return Ok(()),
                },
            };
            for uri in &uris {
                let hit = uri == INBOX || chats.as_deref().is_none_or(|jid| uri.strip_prefix(CHAT_PREFIX) == Some(jid));
                if hit && context.sink().notify_resource_updated(uri.as_str()).await.is_err() {
                    return Ok(()); // the client went away
                }
            }
        }
    }

    async fn read_resource(
        &self,
        request: ReadResourceRequestParams,
        context: RequestContext<RoleServer>,
    ) -> Result<ReadResourceResponse, ErrorData> {
        let ui = (request.uri == LIST_MENU_UI && !self.ctx.read_only).then(|| {
            // Inline script and style only, no network: the default MCP Apps CSP is enough.
            ReadResourceResult::new(vec![ResourceContents::text(LIST_MENU_HTML, LIST_MENU_UI).with_mime_type(UI_MIME)])
        });
        if let Some(result) = self.read_messages(&request.uri)? {
            // Changes with every message and is account data: never cached for anyone else.
            let result = if modern(&context) { result.with_ttl_ms(0).with_cache_scope(CacheScope::Private) } else { result };
            return Ok(result.into());
        }
        let mut result = ui
            .or_else(|| SKILLS.read(&request.uri))
            .ok_or_else(|| ErrorData::resource_not_found(format!("unknown resource: {}", request.uri), None))?;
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

    #[allow(deprecated)] // enable_logging
    fn get_info(&self) -> ServerConfig {
        let capabilities = ServerCapabilities::builder()
            .enable_tools()
            .enable_prompts()
            .enable_completions()
            .enable_logging()
            .enable_resources()
            .enable_resources_subscribe()
            .enable_tasks()
            .enable_skills()
            .build();
        ServerConfig::new(capabilities)
            .with_server_info(Implementation::new("whatsapp-mcp", env!("CARGO_PKG_VERSION")).with_title("WhatsApp").with_icons(ICONS.clone()))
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
        assert_eq!(names(&full).len(), 21);
        assert!(names(&full).contains(&"search_messages".to_string()));
        let hidden: Vec<String> = names(&full).into_iter().filter(|n| !names(&ro).contains(n)).collect();
        assert_eq!(
            hidden,
            [
                "delete_message",
                "edit_message",
                "mark_chat_read",
                "pair",
                "select_list_option",
                "send_audio_message",
                "send_file",
                "send_message",
                "send_reaction"
            ]
        );
    }

    mod pair_tool {
        use super::*;
        use std::time::Duration;

        fn wa() -> (tempfile::TempDir, Arc<Wa>) {
            let (dir, srv) = server(false);
            (dir, Arc::clone(&srv.ctx.wa))
        }

        fn texts(r: &CallToolResult) -> String {
            r.content.iter().filter_map(|c| c.as_text().map(|t| t.text.clone())).collect()
        }

        /// The restart signal is a stored permit: it was sent if it completes at once.
        async fn restart_requested(wa: &Wa) -> bool {
            tokio::time::timeout(Duration::from_millis(50), wa.restart.notified()).await.is_ok()
        }

        #[tokio::test]
        async fn a_qr_code_on_offer_comes_back_as_a_png() {
            let (_d, wa) = wa();
            wa.set_pairing_for_test(Some(("2@abc,def,ghi,9", Duration::from_secs(20))), false, false);
            let r = pair(&wa, None, Duration::from_millis(100)).await.unwrap();
            assert!(texts(&r).contains("Linked devices"), "{}", texts(&r));
            let img = r.content.iter().find_map(|c| c.as_image()).expect("an image block");
            assert_eq!(img.mime_type, "image/png");
            let png = base64::engine::general_purpose::STANDARD.decode(&img.data).unwrap();
            assert_eq!(&png[..8], b"\x89PNG\r\n\x1a\n");
            assert!(!restart_requested(&wa).await, "nothing to restart while a code is on offer");
        }

        #[tokio::test]
        async fn a_code_about_to_expire_is_not_handed_out() {
            let (_d, wa) = wa();
            wa.set_pairing_for_test(Some(("2@abc,def,ghi,9", Duration::from_secs(2))), false, false);
            assert!(pair(&wa, None, Duration::from_millis(100)).await.is_err());
        }

        #[tokio::test]
        async fn a_logged_out_session_is_set_aside_and_restarted_once() {
            let (_d, wa) = wa();
            wa.set_pairing_for_test(None, true, true);
            // No supervisor here to start a client: the call times out after asking.
            let (a, b) = tokio::join!(pair(&wa, None, Duration::from_millis(100)), pair(&wa, None, Duration::from_millis(100)));
            assert!(a.is_err() && b.is_err());
            assert!(restart_requested(&wa).await);
            assert!(!restart_requested(&wa).await, "two callers, one restart");
            assert!(wa.take_archive_request(), "the dead session is archived");
        }

        #[tokio::test]
        async fn a_client_stopped_without_logout_restarts_and_keeps_its_session() {
            let (_d, wa) = wa();
            wa.set_pairing_for_test(None, false, true);
            assert!(pair(&wa, None, Duration::from_millis(100)).await.is_err());
            assert!(restart_requested(&wa).await);
            assert!(!wa.take_archive_request());
        }

        #[tokio::test]
        async fn expired_codes_get_a_new_connection_without_archiving() {
            let (_d, wa) = wa();
            wa.set_pairing_for_test(Some(("2@old,9", Duration::ZERO)), false, false);
            assert!(pair(&wa, None, Duration::from_millis(100)).await.is_err());
            assert!(restart_requested(&wa).await);
            assert!(!wa.take_archive_request(), "an unpaired session is kept");
        }

        #[tokio::test]
        async fn a_client_still_connecting_is_never_restarted() {
            let (_d, wa) = wa();
            let Err(Fail::Tool(msg)) = pair(&wa, None, Duration::from_millis(100)).await else { panic!("should time out") };
            assert!(msg.contains("still connecting"), "{msg}");
            assert!(!restart_requested(&wa).await);
        }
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

    const CONFIRMED: [&str; 6] =
        ["send_message", "send_file", "send_audio_message", "edit_message", "delete_message", "select_list_option"];

    /// The server as main serves it, on a free port, with a real rmcp client on the other end.
    mod end_to_end {
        use std::sync::atomic::{AtomicUsize, Ordering};

        use rmcp::service::{ClientLifecycleMode, ClientServiceExt, RequestContext, RunningService};
        use rmcp::transport::StreamableHttpClientTransport;
        use rmcp::transport::streamable_http_server::{StreamableHttpService, session::local::LocalSessionManager};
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
            /// Declares MCP Apps (draws `ui://` screens).
            apps: bool,
        }

        impl rmcp::ClientHandler for User {
            fn get_info(&self) -> ClientConfig {
                // What the gateway forwards: the form mode, spelled out.
                let mut caps = if self.answer.is_some() { json!({"elicitation": {"form": {}}}) } else { json!({}) };
                if self.tasks {
                    caps["extensions"]["io.modelcontextprotocol/tasks"] = json!({});
                }
                if self.apps {
                    caps["extensions"][UI_EXTENSION] = json!({"mimeTypes": [UI_MIME]});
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
            User { answer, asked: Arc::new(AtomicUsize::new(0)), seen: Default::default(), tasks: false, apps: false }
        }

        async fn serve() -> (tempfile::TempDir, String) {
            serve_with(true).await
        }

        async fn serve_with(confirm_sends: bool) -> (tempfile::TempDir, String) {
            let (dir, srv) = server_with(false, confirm_sends);
            let service = StreamableHttpService::new(
                move || Ok(srv.clone()),
                LocalSessionManager::default().into(),
                http_config("https://app.example.com, http://localhost:*"),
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
                let client = user.clone().serve_with_lifecycle(transport, lifecycle).await.unwrap();
                // As real clients do: the tool list tells the client which arguments go in Mcp-Param-* headers.
                client.list_tools(None).await.unwrap();
                client
            } else {
                user.clone().serve(transport).await.unwrap()
            }
        }

        async fn call(client: &RunningService<RoleClient, User>, name: &'static str, args: Value) -> (bool, String) {
            let r = client.call_tool(CallToolRequestParams::new(name).with_arguments(args.as_object().unwrap().clone())).await.unwrap();
            let body = r.content.iter().filter_map(|c| c.as_text().map(|t| t.text.clone())).collect();
            (r.is_error == Some(true), body)
        }

        #[tokio::test]
        async fn a_client_that_draws_apps_gets_the_menu_screen_and_others_only_the_tool() {
            let (_dir, url) = serve().await;
            for (apps, modern) in [(true, true), (true, false), (false, true)] {
                let client = connect(&url, &User { apps, ..user(None) }, modern).await;
                let tools = client.list_tools(None).await.unwrap().tools;
                let linked: Vec<_> = tools.iter().filter(|t| t.meta.is_some()).map(|t| (t.name.to_string(), t.meta.clone())).collect();
                if apps {
                    let meta = MetaObject(json!({"ui": {"resourceUri": LIST_MENU_UI}}).as_object().unwrap().clone());
                    assert_eq!(linked, [("show_list_menu".to_string(), Some(meta))], "modern: {modern}");
                    if modern {
                        let list = client.list_tools(None).await.unwrap();
                        assert_eq!(list.cache_scope, Some(CacheScope::Private));
                    }
                } else {
                    assert!(linked.is_empty());
                }
                let listed = client.list_resources(None).await.unwrap().resources;
                let ui = listed.iter().find(|r| r.uri == LIST_MENU_UI).expect("the screen is listed");
                assert_eq!(ui.mime_type.as_deref(), Some(UI_MIME));
                let read = client.read_resource(ReadResourceRequestParams::new(LIST_MENU_UI)).await.unwrap();
                let ResourceContents::TextResourceContents { text, mime_type, .. } = &read.contents[0] else { panic!() };
                assert_eq!(mime_type.as_deref(), Some(UI_MIME));
                assert!(text.starts_with("<!DOCTYPE html>") && text.contains("\"select_list_option\""));
                assert!(text.contains("\"2026-01-26\""), "speaks the MCP Apps version");
                client.cancel().await.unwrap();
            }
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
                ("select_list_option", json!({"recipient": to, "message_id": "M3", "row_id": "r1"}), "opção [r1] do menu M3"),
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
        async fn a_token_shuts_out_every_request_without_it() {
            let app = || axum::Router::new().route("/mcp", axum::routing::post(|| async { "ok" }));
            let serve = |app: axum::Router| async move {
                let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
                let url = format!("http://{}/mcp", listener.local_addr().unwrap());
                tokio::spawn(axum::serve(listener, app).into_future());
                url
            };
            let token = "t".repeat(MIN_TOKEN_LEN);
            let url = serve(require_bearer(app(), Some(token.clone()))).await;
            let post = |auth: Option<String>| {
                let mut req = reqwest::Client::new().post(&url);
                if let Some(a) = auth {
                    req = req.header("Authorization", a);
                }
                req.send()
            };
            let challenge = |r: &reqwest::Response| r.headers()["www-authenticate"].to_str().unwrap().to_string();
            let none = post(None).await.unwrap();
            assert_eq!((none.status().as_u16(), challenge(&none)), (401, r#"Bearer realm="whatsapp-mcp""#.to_string()));
            for wrong in [format!("Bearer {token}x"), format!("Bearer {}", "u".repeat(MIN_TOKEN_LEN)), token.clone(), String::new()] {
                let r = post(Some(wrong.clone())).await.unwrap();
                assert_eq!(r.status().as_u16(), 401, "{wrong}");
                assert!(challenge(&r).contains(r#"error="invalid_token""#), "{wrong}");
            }
            assert_eq!(post(Some(format!("Bearer {token}"))).await.unwrap().status().as_u16(), 200);
            // Without a token the endpoint stays open.
            let open = serve(require_bearer(app(), None)).await;
            assert_eq!(reqwest::Client::new().post(&open).send().await.unwrap().status().as_u16(), 200);
        }

        #[tokio::test]
        async fn a_confirmation_counts_once_and_only_for_the_call_the_user_saw() {
            let (_dir, url) = serve().await;
            // A client that can ask its user; call_tool_once leaves the answering to the test.
            let client = connect(&url, &user(Some(ElicitationAction::Accept)), true).await;
            let args = |text: &str| json!({"recipient": "5511900000001", "message": text}).as_object().unwrap().clone();
            let accept = std::collections::BTreeMap::from([(CONFIRM.to_string(), json!({"action": "accept"}))]);
            let send = |text: &str, state: Option<String>, answer: bool| {
                let mut p = CallToolRequestParams::new("send_message").with_arguments(args(text));
                if answer {
                    p.input_responses = Some(accept.clone());
                }
                p.request_state = state;
                let client = &client;
                async move { client.call_tool_once(p).await.unwrap() }
            };
            let asked = |r: &CallToolResponse| matches!(r, CallToolResponse::InputRequired(_));
            // An accept the server never asked for is a new question, not a send.
            assert!(asked(&send("oi", None, true).await));
            let CallToolResponse::InputRequired(q) = send("oi", None, false).await else { panic!("no question") };
            let state = q.request_state.expect("a sealed state");
            // Changed after the user saw it, or forged: asked again.
            assert!(asked(&send("tchau", Some(state.clone()), true).await));
            assert!(asked(&send("oi", Some(format!("{state}x")), true).await));
            // The call the user saw goes out (here it reaches the missing WhatsApp client), once.
            let CallToolResponse::Complete(r) = send("oi", Some(state.clone()), true).await else { panic!("not sent") };
            assert!(r.content[0].as_text().unwrap().text.contains(REACHED), "{r:?}");
            assert!(asked(&send("oi", Some(state), true).await));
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
        async fn a_new_message_updates_the_inbox_and_its_chat_for_listeners() {
            let (_dir, srv) = server_with(false, true);
            let ctx = Arc::clone(&srv.ctx);
            let service = StreamableHttpService::new(move || Ok(srv.clone()), LocalSessionManager::default().into(), http_config(""));
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let url = format!("http://{}/mcp", listener.local_addr().unwrap());
            tokio::spawn(axum::serve(listener, axum::Router::new().nest_service("/mcp", service)).into_future());
            let client = connect(&url, &user(None), true).await;
            assert!(client.list_resources(None).await.unwrap().resources.iter().any(|r| r.uri == INBOX));

            let (ana, bia) = ("5511900000001@s.whatsapp.net", "5511900000002@s.whatsapp.net");
            let (ana_uri, bia_uri) = (format!("{CHAT_PREFIX}{ana}"), format!("{CHAT_PREFIX}{bia}"));
            let now = chrono::Utc::now();
            ctx.store.store_chat(ana, "Ana", now).unwrap();
            ctx.store.store_message("A", ana, "5511900000001", "oi, tudo bem?", now, false, &Default::default()).unwrap();

            let asked = [INBOX.to_string(), ana_uri.clone(), bia_uri.clone(), "file:///etc/passwd".into(), CHAT_PREFIX.into()];
            let asked = SubscriptionFilter::builder().resource_subscriptions(asked).tools_list_changed().build();
            let mut sub = tokio::time::timeout(std::time::Duration::from_secs(5), client.listen(asked)).await.expect("no ack").unwrap();
            let honored = [INBOX.to_string(), ana_uri.clone(), bia_uri.clone()];
            assert_eq!(sub.acknowledged(), &SubscriptionFilter::builder().resource_subscriptions(honored).build());

            let mut next = async || {
                let n = tokio::time::timeout(std::time::Duration::from_secs(5), sub.next()).await.expect("no update").unwrap().unwrap();
                let ServerNotification::ResourceUpdatedNotification(n) = n else { panic!("{n:?}") };
                n.params.uri
            };
            ctx.wa.incoming.send(ana.into()).unwrap();
            assert_eq!([next().await, next().await], [INBOX.to_string(), ana_uri.clone()]);
            ctx.wa.incoming.send(bia.into()).unwrap();
            assert_eq!([next().await, next().await], [INBOX.to_string(), bia_uri]);

            let read = client.read_resource(ReadResourceRequestParams::new(&ana_uri)).await.unwrap();
            let ResourceContents::TextResourceContents { text, .. } = &read.contents[0] else { panic!() };
            assert!(text.contains("oi, tudo bem?"), "{text}");
            assert_eq!((read.ttl_ms, read.cache_scope), (Some(0), Some(CacheScope::Private)));
            let read = client.read_resource(ReadResourceRequestParams::new(INBOX)).await.unwrap();
            let ResourceContents::TextResourceContents { text, .. } = &read.contents[0] else { panic!() };
            assert!(text.contains("oi, tudo bem?"), "{text}");
            assert!(client.read_resource(ReadResourceRequestParams::new(CHAT_PREFIX)).await.is_err());
        }

        #[test]
        fn only_allowed_chats_are_subscribable() {
            let (_dir, srv) = server(false);
            srv.ctx.store.restrict(&["1@s.whatsapp.net".into()]).unwrap();
            let ok = |u: &str| subscribable(&srv.ctx.store, u);
            assert!(ok(INBOX) && ok("whatsapp://chat/1@s.whatsapp.net"));
            assert!(!ok("whatsapp://chat/2@s.whatsapp.net") && !ok(CHAT_PREFIX) && !ok("skill://x"));
        }

        async fn listed_next_cursor_is_none(client: &RunningService<RoleClient, User>) -> bool {
            client.list_tools(None).await.unwrap().next_cursor.is_none() && client.list_resources(None).await.unwrap().next_cursor.is_none()
        }

        #[tokio::test]
        async fn log_messages_go_only_to_a_request_that_asks_for_them() {
            let (_dir, url) = serve().await;
            let chat = "5511900000001@s.whatsapp.net";
            let call = |level: Option<&'static str>| {
                let mut meta = json!({
                    "io.modelcontextprotocol/protocolVersion": "2026-07-28",
                    "io.modelcontextprotocol/clientCapabilities": {},
                });
                if let Some(l) = level {
                    meta["io.modelcontextprotocol/logLevel"] = json!(l);
                }
                let params = json!({"name": "download_media", "arguments": {"message_id": "M1", "chat_jid": chat}, "_meta": meta});
                let req = reqwest::Client::new()
                    .post(&url)
                    .header("Accept", "application/json, text/event-stream")
                    .header("MCP-Protocol-Version", "2026-07-28")
                    .header("Mcp-Method", "tools/call")
                    .header("Mcp-Name", "download_media")
                    .header("Mcp-Param-Chat", chat)
                    .json(&json!({"jsonrpc": "2.0", "id": 3, "method": "tools/call", "params": params}));
                async move { req.send().await.unwrap().text().await.unwrap() }
            };
            // The download fails here (no WhatsApp), which is a warning.
            let asked = call(Some("debug")).await;
            assert!(asked.contains("notifications/message") && asked.contains("download of M1 failed"), "{asked}");
            assert!(asked.contains(r#""level":"debug""#) && asked.contains(r#""level":"warning""#), "{asked}");
            let errors_only = call(Some("error")).await;
            assert!(!errors_only.contains("notifications/message") && errors_only.contains("Failed to download media"), "{errors_only}");
            let not_asked = call(None).await;
            assert!(!not_asked.contains("notifications/message") && not_asked.contains("Failed to download media"), "{not_asked}");
            assert!(call(Some("loud")).await.contains("-32602"));
        }

        #[tokio::test]
        async fn templates_are_one_cacheable_chat_and_listen_honors_no_list_change() {
            let (_dir, url) = serve().await;
            let client = connect(&url, &user(None), true).await;
            let t = client.list_resource_templates(None).await.unwrap();
            let uris: Vec<&str> = t.resource_templates.iter().map(|t| t.uri_template.as_str()).collect();
            assert!(uris == ["whatsapp://chat/{jid}"] && t.next_cursor.is_none(), "{uris:?}");
            assert_eq!((t.ttl_ms, t.cache_scope), (Some(STATIC_TTL_MS), Some(CacheScope::Public)));
            let asked = SubscriptionFilter::builder().tools_list_changed().resources_list_changed().build();
            let sub = tokio::time::timeout(std::time::Duration::from_secs(5), client.listen(asked)).await.expect("no ack").unwrap();
            assert_eq!(sub.acknowledged(), &SubscriptionFilter::new());
            let prompts = client.list_prompts(None).await.unwrap();
            assert_eq!((prompts.ttl_ms, prompts.cache_scope), (Some(STATIC_TTL_MS), Some(CacheScope::Public)));
            assert_eq!(prompts.prompts.iter().map(|p| p.name.as_str()).collect::<Vec<_>>(), ["catch-up", "read-chats", "reply-with-care"]);
            let args = json!({"conversa": "Ana"}).as_object().unwrap().clone();
            let got = client.get_prompt(GetPromptRequestParams::new("read-chats").with_arguments(args)).await.unwrap();
            let got = serde_json::to_value(got).unwrap();
            assert!(got["messages"][0]["content"]["text"].as_str().unwrap().contains("com Ana"), "{got}");
            assert!(got["messages"][1]["content"]["resource"]["text"].as_str().unwrap().starts_with("---\nname: read-chats"), "{got}");
            assert!(client.get_prompt(GetPromptRequestParams::new("read-chats")).await.is_err());
            let suggest = |prompt: &str, arg: &str, typed: &str| {
                let p = CompleteRequestParams::new(Reference::for_prompt(prompt), ArgumentInfo::new(arg, typed));
                let client = &client;
                async move { client.complete(p).await.unwrap().completion.values }
            };
            assert_eq!(suggest("catch-up", "periodo", "ont").await, ["ontem"]);
            assert!(suggest("catch-up", "periodo", "amanhã").await.is_empty());
            // An empty history suggests no chat.
            assert!(suggest("read-chats", "conversa", "Ana").await.is_empty());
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
            let listed: Vec<&str> = listed.resources.iter().map(|r| r.uri.as_str()).filter(|u| u.starts_with("skill://")).collect();
            assert_eq!(listed, skills.skills.iter().map(|s| s.uri.as_str()).collect::<Vec<_>>());
            assert!(client.get_skill(GetSkillRequestParams::new("skill://nothing/SKILL.md")).await.is_err());
            // One page each, so no nextCursor, and a cursor this server never issued is refused.
            assert!(skills.next_cursor.is_none() && listed_next_cursor_is_none(&client).await);
            for cursor in ["", "abc"] {
                let page = || Some(PaginatedRequestParams::default().with_cursor(Some(cursor.to_string())));
                for e in [
                    client.list_tools(page()).await.unwrap_err().to_string(),
                    client.list_resources(page()).await.unwrap_err().to_string(),
                    client.list_skills(page()).await.unwrap_err().to_string(),
                ] {
                    assert!(e.contains("-32602") || e.contains("invalid cursor"), "{cursor:?}: {e}");
                }
            }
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
                assert_eq!(t.icons.as_deref(), Some(ICONS.as_slice()), "{}", t.name);
                assert!(t.title.as_deref().is_some_and(|x| !x.is_empty()), "{} has no title", t.name);
            }
            // server/discover by hand: the client keeps only the negotiated version.
            let meta = json!({
                "io.modelcontextprotocol/protocolVersion": "2026-07-28",
                "io.modelcontextprotocol/clientInfo": {"name": "teste", "version": "1"},
                "io.modelcontextprotocol/clientCapabilities": {},
            });
            let discover = |origin: Option<&str>| {
                let mut req = reqwest::Client::new()
                    .post(&url)
                    .header("Accept", "application/json, text/event-stream")
                    .header("MCP-Protocol-Version", "2026-07-28")
                    .header("Mcp-Method", "server/discover")
                    .json(&json!({"jsonrpc": "2.0", "id": 1, "method": "server/discover", "params": {"_meta": meta}}));
                if let Some(o) = origin {
                    req = req.header("Origin", o);
                }
                req.send()
            };
            // A browser page from anywhere else is refused; the listed origins pass.
            for (origin, status) in [
                (Some("https://evil.example"), 403),
                (Some("null"), 403),
                (Some("https://app.example.com"), 200),
                (Some("http://localhost:5173"), 200),
            ] {
                assert_eq!(discover(origin).await.unwrap().status().as_u16(), status, "{origin:?}");
            }
            let body = discover(None).await.unwrap().text().await.unwrap();
            // Every tool aimed at one chat mirrors it into Mcp-Param-Chat, and a header that disagrees is refused.
            let mut chat_tools: Vec<&str> = tools
                .tools
                .iter()
                .filter(|t| {
                    t.input_schema["properties"].as_object().unwrap().values().any(|p| p.get("x-mcp-header") == Some(&json!("Chat")))
                })
                .map(|t| t.name.as_ref())
                .collect();
            chat_tools.sort();
            assert_eq!(
                chat_tools,
                [
                    "delete_message",
                    "download_media",
                    "edit_message",
                    "get_chat",
                    "mark_chat_read",
                    "select_list_option",
                    "send_audio_message",
                    "send_file",
                    "send_message",
                    "send_reaction",
                    "show_list_menu"
                ]
            );
            let get_chat = |header: &'static str| {
                let meta = json!({
                    "io.modelcontextprotocol/protocolVersion": "2026-07-28",
                    "io.modelcontextprotocol/clientCapabilities": {},
                });
                let args = json!({"name": "get_chat", "arguments": {"chat_jid": "5511900000001@s.whatsapp.net"}, "_meta": meta});
                reqwest::Client::new()
                    .post(&url)
                    .header("Accept", "application/json, text/event-stream")
                    .header("MCP-Protocol-Version", "2026-07-28")
                    .header("Mcp-Method", "tools/call")
                    .header("Mcp-Name", "get_chat")
                    .header("Mcp-Param-Chat", header)
                    .json(&json!({"jsonrpc": "2.0", "id": 2, "method": "tools/call", "params": args}))
                    .send()
            };
            let wrong = get_chat("5511900000002@s.whatsapp.net").await.unwrap();
            assert_eq!(wrong.status().as_u16(), 400);
            assert!(wrong.text().await.unwrap().contains("-32020"));
            assert_eq!(get_chat("5511900000001@s.whatsapp.net").await.unwrap().status().as_u16(), 200);
            let data = body.lines().find_map(|l| l.strip_prefix("data:")).map_or(body.as_str(), str::trim);
            let r: Value = serde_json::from_str(data).unwrap_or_else(|e| panic!("{e}: {body}"));
            let r = &r["result"];
            assert!(!r.is_null(), "{body}");
            assert_eq!((r["ttlMs"].as_u64(), r["cacheScope"].as_str()), (Some(STATIC_TTL_MS), Some("public")), "{r}");
            assert!(r["supportedVersions"].as_array().unwrap().contains(&json!("2026-07-28")), "{r}");
            let info = &r["_meta"]["io.modelcontextprotocol/serverInfo"];
            assert_eq!((info["name"].as_str(), info["title"].as_str()), (Some("whatsapp-mcp"), Some("WhatsApp")), "{r}");
            assert!(info["icons"][0]["src"].as_str().is_some_and(|s| s.starts_with("data:image/png;base64,iVBOR")), "{r}");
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

    /// Enough JSON Schema for the schemas schemars writes: type (one or a list), properties,
    /// required, items and local $ref. Returns where `v` breaks `schema`.
    use serde_json::Value;

    fn violation(root: &Value, schema: &Value, v: &Value, at: &str) -> Option<String> {
        if let Some(r) = schema["$ref"].as_str() {
            let target = r.strip_prefix("#/").unwrap().split('/').fold(root, |s, k| &s[k]);
            return violation(root, target, v, at);
        }
        let kind = match v {
            Value::Null => "null",
            Value::Bool(_) => "boolean",
            Value::Number(n) if n.is_u64() || n.is_i64() => "integer",
            Value::Number(_) => "number",
            Value::String(_) => "string",
            Value::Array(_) => "array",
            Value::Object(_) => "object",
        };
        let allowed: Vec<&str> = match &schema["type"] {
            Value::String(t) => vec![t.as_str()],
            Value::Array(ts) => ts.iter().filter_map(Value::as_str).collect(),
            _ => vec![kind],
        };
        if !allowed.iter().any(|t| *t == kind || (*t == "number" && kind == "integer")) {
            return Some(format!("{at}: {kind}, expected {allowed:?}"));
        }
        if let Value::Object(o) = v {
            let props = schema["properties"].as_object().cloned().unwrap_or_default();
            for k in schema["required"].as_array().into_iter().flatten().filter_map(Value::as_str) {
                if !o.contains_key(k) {
                    return Some(format!("{at}: missing {k}"));
                }
            }
            for (k, x) in o {
                let Some(p) = props.get(k) else { return Some(format!("{at}: {k} is not in the schema")) };
                if let Some(e) = violation(root, p, x, &format!("{at}.{k}")) {
                    return Some(e);
                }
            }
        }
        if let Value::Array(items) = v {
            for (i, x) in items.iter().enumerate() {
                if let Some(e) = violation(root, &schema["items"], x, &format!("{at}[{i}]")) {
                    return Some(e);
                }
            }
        }
        None
    }

    #[tokio::test]
    async fn structured_results_match_their_output_schema_and_their_text() {
        let (_d, srv) = server(false);
        let t = chrono::Utc::now();
        srv.ctx.store.store_chat("55@s.whatsapp.net", "Ana", t).unwrap();
        srv.ctx.store.store_message("A", "55@s.whatsapp.net", "55", "oi", t, false, &Default::default()).unwrap();
        let menu = "Escolha:\n- Atendente [r1]\n- Exames: agendar [r2]";
        srv.ctx.store.store_message("M", "55@s.whatsapp.net", "55", menu, t, false, &Default::default()).unwrap();
        fn args<T: serde::de::DeserializeOwned>(v: Value) -> T {
            serde_json::from_value(v).unwrap()
        }
        let results: Vec<(&str, R)> = vec![
            ("search_contacts", srv.search_contacts(Parameters(args(json!({"query": "Ana"})))).await),
            ("list_chats", srv.list_chats(Parameters(args(json!({})))).await),
            ("get_chat", srv.get_chat(Parameters(args(json!({"chat_jid": "55@s.whatsapp.net"})))).await),
            ("get_contact_chats", srv.get_contact_chats(Parameters(args(json!({"jid": "55@s.whatsapp.net"})))).await),
            ("get_message_context", srv.get_message_context(Parameters(args(json!({"message_id": "A"})))).await),
            ("show_list_menu", srv.show_list_menu(Parameters(args(json!({"recipient": "55@s.whatsapp.net", "message_id": "M"})))).await),
            (
                "send_file",
                srv.send_file(Parameters(args(json!({"recipient": "5511900000001", "filename": "a.pdf", "return_upload_url": true}))))
                    .await,
            ),
            ("send_message", status(Ok::<_, Fail>("Message sent".to_string()))),
        ];
        let mut with_schema: Vec<String> =
            srv.tool_router.list_all().into_iter().filter(|t| t.output_schema.is_some()).map(|t| t.name.to_string()).collect();
        with_schema.sort();
        assert_eq!(with_schema.len(), 16, "{with_schema:?}");
        for (name, r) in results {
            let CallToolResponse::Complete(r) = r.unwrap_or_else(Fail::into_result).into_call_tool_result().unwrap() else { panic!() };
            assert_ne!(r.is_error, Some(true), "{name}: {:?}", r.content);
            let structured = r.structured_content.clone().unwrap_or_else(|| panic!("{name}: no structuredContent"));
            let schema = Value::Object(srv.tool_router.get(name).unwrap().output_schema.as_deref().unwrap().clone());
            assert_eq!(schema["type"], "object", "{name}: every protocol version takes an object");
            assert_eq!(violation(&schema, &schema, &structured, name), None, "{structured}");
            // The text block is the same data, as clients without structuredContent read it.
            let text: Value = serde_json::from_str(&r.content[0].as_text().unwrap().text).unwrap();
            let inner = structured.as_object().filter(|o| o.len() == 1 && text.is_array()).and_then(|o| o.values().next().cloned());
            assert_eq!(inner.unwrap_or(structured), text, "{name}");
        }
        assert!(
            violation(&json!({"type": "object", "properties": {}}), &json!({"type": "object", "properties": {}}), &json!({"x": 1}), "t")
                .is_some()
        );
    }

    #[test]
    fn media_goes_as_image_audio_file_or_link() {
        let kind = |mime: &str| serde_json::to_value(file_block("AAAA", mime, "/m/a b.x")).unwrap()["type"].clone();
        assert_eq!(kind("image/png"), "image");
        assert_eq!(kind("audio/ogg"), "audio");
        assert_eq!(kind("audio/mpeg"), "audio");
        assert_eq!(kind("image/heic"), "resource");
        assert_eq!(kind("video/mp4"), "resource");
        let link = serde_json::to_value(file_link("/m/a b.mp4", "video/mp4", 9)).unwrap();
        assert_eq!(link["type"], "resource_link");
        assert_eq!((link["uri"].as_str(), link["name"].as_str()), (Some("file:///m/a%20b.mp4"), Some("a b.mp4")));
        assert_eq!((link["mimeType"].as_str(), link["size"].as_u64()), (Some("video/mp4"), Some(9)));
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
