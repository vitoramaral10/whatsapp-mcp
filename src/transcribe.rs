//! Voice-note transcription through a whisper.cpp server (`/inference`) or, with a
//! model name, an OpenAI-compatible `/v1/audio/transcriptions` (Mistral's Voxtral).
//!
//! One run can take longer than an MCP client's per-call timeout, so it runs in
//! the background and the text is saved as the text of the message, where the
//! searches find it. A call waits `wait` and otherwise reports the job as
//! pending; a later call reads the saved text.

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use anyhow::{Context, Result, anyhow};
use tokio::sync::{Semaphore, watch};

use crate::store::Store;

#[derive(Clone, Debug, PartialEq)]
pub enum Outcome {
    Text(String),
    Pending,
    Error(String),
    /// The whisper server could not be reached: says nothing about the audio
    /// itself. A timeout is an Error: a note that always times out must not
    /// hold up the queue forever.
    Unreachable(String),
}

type Job = watch::Receiver<Option<Outcome>>;

pub struct Transcriber {
    url: String,
    /// Set: the OpenAI-compatible endpoint with this model; unset: whisper.cpp's /inference.
    model: Option<String>,
    store: Arc<Store>,
    wait: Duration,
    http: reqwest::Client,
    jobs: Mutex<HashMap<PathBuf, Job>>,
    // whisper-server runs one request at a time anyway.
    slot: Arc<Semaphore>,
}

impl Transcriber {
    pub fn new(url: String, model: Option<String>, store: Arc<Store>, wait: Duration, timeout: Duration) -> Arc<Self> {
        let http = reqwest::Client::builder().timeout(timeout).build().expect("http client");
        Arc::new(Self { url, model, store, wait, http, jobs: Mutex::new(HashMap::new()), slot: Arc::new(Semaphore::new(1)) })
    }

    /// The transcript of voice note `id` of `chat_jid`, stored at `file`.
    pub async fn transcription(self: &Arc<Self>, id: &str, chat_jid: &str, file: &Path) -> Outcome {
        if let Some(text) = self.store.transcription(id, chat_jid) {
            return Outcome::Text(text);
        }
        // Earlier versions cached the text next to the file.
        let legacy = legacy_cache(file);
        if let Ok(text) = tokio::fs::read_to_string(&legacy).await {
            if self.store.set_transcription(id, chat_jid, &text).is_ok() {
                let _ = tokio::fs::remove_file(&legacy).await;
            }
            return Outcome::Text(text);
        }
        let mut rx = {
            let mut jobs = self.jobs.lock().unwrap_or_else(|e| e.into_inner());
            jobs.entry(file.to_path_buf()).or_insert_with(|| self.spawn(id.to_string(), chat_jid.to_string(), file.to_path_buf())).clone()
        };
        let done = tokio::time::timeout(self.wait, rx.wait_for(|r| r.is_some())).await;
        match done {
            Ok(Ok(outcome)) => outcome.clone().expect("checked by wait_for"),
            Ok(Err(_)) => Outcome::Error("transcription task ended without a result".into()),
            Err(_) => Outcome::Pending,
        }
    }

    fn spawn(self: &Arc<Self>, id: String, chat_jid: String, file: PathBuf) -> Job {
        let (tx, rx) = watch::channel(None);
        let this = Arc::clone(self);
        tokio::spawn(async move {
            let result = this.run(&file).await.and_then(|text| {
                this.store.set_transcription(&id, &chat_jid, &text)?;
                Ok(text)
            });
            let outcome = match result {
                Ok(text) => Outcome::Text(text),
                Err(e) if unreachable(&e) => Outcome::Unreachable(format!("{e:#}")),
                Err(e) => Outcome::Error(format!("{e:#}")),
            };
            // Errors are not cached, so the next call retries.
            this.jobs.lock().unwrap_or_else(|e| e.into_inner()).remove(&file);
            let _ = tx.send(Some(outcome));
        });
        rx
    }

    async fn run(&self, file: &Path) -> Result<String> {
        let _slot = self.slot.acquire().await?;
        let data = tokio::fs::read(file).await.with_context(|| format!("read {}", file.display()))?;
        let ext = file.extension().and_then(|e| e.to_str()).map(str::to_owned);
        let wav = tokio::task::spawn_blocking(move || crate::audio::whisper_wav(&data, ext.as_deref()))
            .await?
            .context("failed to convert audio to wav")?;
        let form = reqwest::multipart::Form::new()
            .part("file", reqwest::multipart::Part::bytes(wav).file_name("audio.wav").mime_str("audio/wav")?);
        // Both answer {"text": ...}.
        let (path, form) = match &self.model {
            Some(model) => ("v1/audio/transcriptions", form.text("model", model.clone())),
            None => ("inference", form.text("response_format", "json")),
        };
        let resp = self
            .http
            .post(format!("{}/{path}", self.url.trim_end_matches('/')))
            .multipart(form)
            .send()
            .await
            .context("transcription failed")?
            .error_for_status()
            .context("transcription failed")?;
        let body: serde_json::Value = resp.json().await.context("transcription failed")?;
        Ok(body["text"].as_str().ok_or_else(|| anyhow!("transcription failed: no text in reply"))?.trim().to_string())
    }
}

/// A connect failure talking to whisper.
fn unreachable(e: &anyhow::Error) -> bool {
    e.downcast_ref::<reqwest::Error>().is_some_and(reqwest::Error::is_connect)
}

fn legacy_cache(file: &Path) -> PathBuf {
    let mut p = file.as_os_str().to_owned();
    p.push(".txt");
    PathBuf::from(p)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::store::Media;
    use chrono::Utc;

    fn setup(dir: &Path, wait: Duration) -> (Arc<Store>, Arc<Transcriber>, PathBuf) {
        let store = Arc::new(Store::open(&dir.join("messages.db")).unwrap());
        store.store_chat("55@s.whatsapp.net", "Ana", Utc::now()).unwrap();
        store
            .store_message("V", "55@s.whatsapp.net", "55", "", Utc::now(), false, &Media { kind: "audio".into(), ..Default::default() })
            .unwrap();
        let t = Transcriber::new("http://127.0.0.1:9".into(), None, Arc::clone(&store), wait, Duration::from_secs(1));
        (store, t, dir.join("a.ogg"))
    }

    #[tokio::test]
    async fn a_file_cache_of_an_earlier_version_moves_into_the_history() {
        let dir = tempfile::tempdir().unwrap();
        let (store, t, f) = setup(dir.path(), Duration::from_millis(50));
        std::fs::write(&f, b"x").unwrap();
        std::fs::write(dir.path().join("a.ogg.txt"), "olá").unwrap();
        assert_eq!(t.transcription("V", "55@s.whatsapp.net", &f).await, Outcome::Text("olá".into()));
        assert!(!dir.path().join("a.ogg.txt").exists());
        assert_eq!(store.transcription("V", "55@s.whatsapp.net").as_deref(), Some("olá"));
        assert_eq!(t.transcription("V", "55@s.whatsapp.net", &f).await, Outcome::Text("olá".into()));
    }

    #[tokio::test]
    async fn bad_audio_reports_an_error_and_is_retried() {
        let dir = tempfile::tempdir().unwrap();
        let (store, t, f) = setup(dir.path(), Duration::from_secs(5));
        std::fs::write(&f, b"not audio").unwrap();
        assert!(matches!(t.transcription("V", "55@s.whatsapp.net", &f).await, Outcome::Error(e) if e.contains("convert")));
        tokio::task::yield_now().await;
        assert!(t.jobs.lock().unwrap().is_empty());
        assert_eq!(store.transcription("V", "55@s.whatsapp.net"), None);
    }

    #[tokio::test]
    async fn a_whisper_server_that_is_down_is_unreachable_not_an_error() {
        let dir = tempfile::tempdir().unwrap();
        let (_, t, _) = setup(dir.path(), Duration::from_secs(5));
        let f = dir.path().join("a.wav");
        std::fs::write(&f, crate::audio::to_wav(&crate::audio::Pcm { rate: 16_000, samples: vec![0.0; 1600] })).unwrap();
        // Nothing listens on the discard port.
        assert!(matches!(t.transcription("V", "55@s.whatsapp.net", &f).await, Outcome::Unreachable(_)));
    }

    #[tokio::test]
    async fn a_model_name_uses_the_openai_endpoint_and_sends_the_model() {
        use axum::{Router, body::Bytes, routing::post};
        let dir = tempfile::tempdir().unwrap();
        let store = Arc::new(Store::open(&dir.path().join("messages.db")).unwrap());
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let app = Router::new().route(
            "/v1/audio/transcriptions",
            post(|body: Bytes| async move {
                let body = String::from_utf8_lossy(&body);
                let ok = body.contains("name=\"model\"") && body.contains("voxtral-mini-latest") && body.contains("name=\"file\"");
                axum::Json(serde_json::json!({ "text": if ok { " oi, tudo bem? " } else { "wrong request" } }))
            }),
        );
        tokio::spawn(async move { axum::serve(listener, app).await });
        let t = Transcriber::new(url, Some("voxtral-mini-latest".into()), store, Duration::from_secs(5), Duration::from_secs(5));
        let f = dir.path().join("a.wav");
        std::fs::write(&f, crate::audio::to_wav(&crate::audio::Pcm { rate: 16_000, samples: vec![0.0; 1600] })).unwrap();
        assert_eq!(t.transcription("V", "55@s.whatsapp.net", &f).await, Outcome::Text("oi, tudo bem?".into()));
    }

    #[tokio::test]
    async fn a_whisper_server_that_never_answers_fails_the_note() {
        let dir = tempfile::tempdir().unwrap();
        let store = Arc::new(Store::open(&dir.path().join("messages.db")).unwrap());
        // Accepts the connection (the kernel does) but never replies.
        let silent = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let url = format!("http://{}", silent.local_addr().unwrap());
        let t = Transcriber::new(url, None, store, Duration::from_secs(5), Duration::from_millis(300));
        let f = dir.path().join("a.wav");
        std::fs::write(&f, crate::audio::to_wav(&crate::audio::Pcm { rate: 16_000, samples: vec![0.0; 1600] })).unwrap();
        assert!(matches!(t.transcription("V", "55@s.whatsapp.net", &f).await, Outcome::Error(_)));
    }
}
