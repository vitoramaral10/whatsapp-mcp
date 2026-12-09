//! MCP prompts: the three skills as commands the user picks (a slash command in Claude Code),
//! each a short request in the user's words with the skill's guide embedded after it.

use rmcp::ErrorData;
use rmcp::model::{ContentBlock, GetPromptResult, JsonObject, Prompt, PromptArgument, PromptMessage, ResourceContents, Role};

/// The prompts, without the one that sends in read-only mode.
pub fn list(read_only: bool) -> Vec<Prompt> {
    let arg =
        |name: &str, description: &str, required: bool| PromptArgument::new(name).with_description(description).with_required(required);
    let mut prompts = vec![
        Prompt::new(
            "catch-up",
            Some("Summarize what happened on WhatsApp in a period and what is waiting for an answer, without marking anything as read."),
            Some(vec![arg("periodo", "Desde quando: hoje, ontem, esta semana ou uma data (padrão: hoje)", false)]),
        )
        .with_title("Resumo do WhatsApp"),
        Prompt::new(
            "read-chats",
            Some("Find a WhatsApp chat and read it, without sending anything."),
            Some(vec![
                arg("conversa", "Com quem: nome, número com DDI ou nome do grupo", true),
                arg("assunto", "O que procurar na conversa (padrão: as mensagens recentes)", false),
            ]),
        )
        .with_title("Ler conversa"),
    ];
    if !read_only {
        prompts.push(
            Prompt::new(
                "reply-with-care",
                Some("Draft a WhatsApp reply and send it only after the user approves the text."),
                Some(vec![
                    arg("conversa", "Para quem: nome, número com DDI ou nome do grupo", true),
                    arg("pedido", "O que responder", true),
                ]),
            )
            .with_title("Responder no WhatsApp"),
        );
    }
    prompts
}

/// The request for `name`, followed by the skill guide `guide` returns for that name.
pub fn get(
    name: &str,
    args: Option<&JsonObject>,
    read_only: bool,
    guide: impl Fn(&str) -> Option<ResourceContents>,
) -> Result<GetPromptResult, ErrorData> {
    let prompt = list(read_only)
        .into_iter()
        .find(|p| p.name == name)
        .ok_or_else(|| ErrorData::invalid_params(format!("unknown prompt: {name}"), None))?;
    let arg = |k: &str| args.and_then(|a| a.get(k)).and_then(|v| v.as_str()).map(str::trim).filter(|v| !v.is_empty());
    for a in prompt.arguments.iter().flatten().filter(|a| a.required == Some(true)) {
        if arg(&a.name).is_none() {
            return Err(ErrorData::invalid_params(format!("prompt {name} needs the argument {}", a.name), None));
        }
    }
    let text = match name {
        "catch-up" => format!(
            "Resuma o que aconteceu no meu WhatsApp desde {}: o que importa e o que está esperando resposta minha. \
             Só leia: não envie nada nem marque nada como lido.",
            arg("periodo").unwrap_or("hoje")
        ),
        "read-chats" => format!(
            "Encontre a conversa com {} no WhatsApp e leia {}. Só leia: não envie nada.",
            arg("conversa").unwrap_or_default(),
            arg("assunto").map_or("as mensagens recentes".to_string(), |s| format!("o que falamos sobre {s}"))
        ),
        _ => format!(
            "Responda a {} no WhatsApp: {}. Escreva o texto, me mostre e espere meu ok antes de enviar.",
            arg("conversa").unwrap_or_default(),
            arg("pedido").unwrap_or_default()
        ),
    };
    let mut messages = vec![PromptMessage::new_text(Role::User, text)];
    if let Some(g) = guide(name) {
        messages.push(PromptMessage::new(Role::User, ContentBlock::resource(g)));
    }
    Ok(GetPromptResult::new(messages).with_description(prompt.description.unwrap_or_default()))
}

/// Periods `catch-up` understands without a date.
const PERIODS: [&str; 4] = ["hoje", "ontem", "esta semana", "este mês"];

/// Suggestions for a prompt argument as the user types it (`completion/complete`): chat names for
/// `conversa`, the usual periods for `periodo`, nothing for free text. `chats` finds the chats
/// whose name or JID contains the typed text, most recently active first, within the allowlist.
pub fn complete(prompt: &str, argument: &str, typed: &str, chats: impl Fn(&str) -> Vec<String>) -> Vec<String> {
    if !list(false).iter().any(|p| p.name == prompt) {
        return Vec::new();
    }
    let typed = typed.trim();
    let mut values = match argument {
        "conversa" => chats(typed),
        "periodo" => PERIODS.iter().filter(|p| p.starts_with(&typed.to_lowercase())).map(|p| p.to_string()).collect(),
        _ => Vec::new(),
    };
    let mut seen = std::collections::HashSet::new();
    values.retain(|v| !v.is_empty() && seen.insert(v.clone()));
    values.truncate(rmcp::model::CompletionInfo::MAX_VALUES);
    values
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn args(v: serde_json::Value) -> JsonObject {
        v.as_object().unwrap().clone()
    }

    #[test]
    fn completion_suggests_chats_and_periods_only() {
        let chats = |typed: &str| vec![format!("{typed} Silva"), "Ana Silva".to_string(), String::new()];
        assert_eq!(complete("read-chats", "conversa", " Ana ", chats), ["Ana Silva"]);
        assert_eq!(complete("catch-up", "periodo", "Es", chats), ["esta semana", "este mês"]);
        assert_eq!(complete("catch-up", "periodo", "", chats).len(), 4);
        assert!(complete("reply-with-care", "pedido", "o", chats).is_empty());
        assert!(complete("nope", "conversa", "Ana", chats).is_empty());
        let many = |_: &str| (0..300).map(|i| i.to_string()).collect();
        assert_eq!(complete("read-chats", "conversa", "", many).len(), 100);
    }

    #[test]
    fn read_only_drops_only_the_prompt_that_sends() {
        let names = |ro| list(ro).into_iter().map(|p| p.name).collect::<Vec<_>>();
        assert_eq!(names(false), ["catch-up", "read-chats", "reply-with-care"]);
        assert_eq!(names(true), ["catch-up", "read-chats"]);
        assert!(get("reply-with-care", Some(&args(json!({"conversa": "Ana", "pedido": "oi"}))), true, |_| None).is_err());
    }

    #[test]
    fn arguments_fill_the_request_and_the_guide_follows() {
        let guide = |n: &str| Some(ResourceContents::text("guia", format!("skill://{n}/SKILL.md")));
        let r = get("read-chats", Some(&args(json!({"conversa": "Ana", "assunto": "a viagem"}))), false, guide).unwrap();
        let v = serde_json::to_value(&r.messages).unwrap();
        assert!(
            v[0]["content"]["text"].as_str().unwrap().contains("com Ana") && v[0]["content"]["text"].as_str().unwrap().contains("a viagem")
        );
        assert_eq!(v[1]["content"]["resource"]["uri"], "skill://read-chats/SKILL.md");
        let today = get("catch-up", None, false, |_| None).unwrap();
        assert_eq!(today.messages.len(), 1);
        assert!(serde_json::to_string(&today.messages).unwrap().contains("desde hoje"));
    }

    #[test]
    fn a_missing_required_argument_or_an_unknown_prompt_is_invalid_params() {
        for (name, a) in [
            ("read-chats", json!({})),
            ("read-chats", json!({"conversa": "  "})),
            ("reply-with-care", json!({"conversa": "Ana"})),
            ("x", json!({})),
        ] {
            let e = get(name, Some(&args(a)), false, |_| None).unwrap_err();
            assert_eq!(e.code, rmcp::model::ErrorCode::INVALID_PARAMS, "{name}");
        }
    }
}
