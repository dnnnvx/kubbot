//! Client for kubsage (github.com/dnnnvx/kubsage), which explains a problem or answers a docs
//! question. The answer is NDJSON: one JSON event per line, sent as soon as it happens, so the
//! reply in Matrix can show progress while the model works.

use std::collections::VecDeque;
use std::fmt::Display;
use std::pin::Pin;
use std::time::Duration;

use futures_util::stream::BoxStream;
use futures_util::{Stream, StreamExt, stream};
use reqwest::StatusCode;
use reqwest::header::CONTENT_TYPE;
use serde::{Deserialize, Serialize};
use tracing::warn;

/// kubsage queues eight requests of up to 3 minutes each, so the last in line can wait ~27 min
/// with nothing after `queued`. Past this, give up rather than keep the reply open forever.
const TIMEOUT: Duration = Duration::from_secs(30 * 60);
/// Answers are a few KB. A longer line means a broken server: stop instead of buffering it.
const MAX_LINE: usize = 64 * 1024;

/// What kubsage can diagnose from kubbot's alerts, field for field its `/diagnose` body (kubsage's
/// `flux-kustomization` is left out: Flux posts those failures itself): a typed value here turns a
/// wrong field into a compile error rather than a `400` at runtime. Also read back from the
/// alert event that carries it (`commands::debug`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "kebab-case")]
pub enum Problem {
    Container {
        namespace: String,
        pod: String,
        container: String,
        reason: String,
    },
    /// A failed row of a namespaced Kyverno PolicyReport.
    PolicyReport {
        namespace: String,
        policy: String,
        rule: String,
        /// Kind and name, e.g. `ReplicaSet piraeus/linstor-54997`.
        resource: String,
        message: String,
    },
    CiliumPolicy {
        /// `None` for a clusterwide policy.
        #[serde(skip_serializing_if = "Option::is_none")]
        namespace: Option<String>,
        name: String,
        message: String,
    },
}

/// One line of kubsage's answer. A stream from [`Kubsage`] ends with exactly one final event
/// (`Done` or `Failed`).
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(tag = "event", rename_all = "lowercase")]
pub enum Event {
    Queued { position: u32 },
    Step { step: String },
    Done { text: String },
    Failed { reason: Failure },
}

/// Why there is no answer. The first two come from kubsage itself (its reasons are fixed words,
/// so an unknown one fails to parse and becomes `Garbled`); the rest are detected here.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Failure {
    /// kubsage's 3-minute deadline passed.
    Timeout,
    /// kubsage couldn't reach the cluster API, llama-server or its docs.
    Unavailable,
    /// kubsage's queue is full (503).
    #[serde(skip)]
    Busy,
    /// kubsage refused the request (any other error status): a bug on this side.
    #[serde(skip)]
    Rejected,
    /// No connection to kubsage.
    #[serde(skip)]
    Unreachable,
    /// The answer stopped before its final event, e.g. kubsage restarted.
    #[serde(skip)]
    CutOff,
    /// A line that isn't an event, or one longer than any real answer.
    #[serde(skip)]
    Garbled,
}

impl Event {
    /// `Done` or `Failed`: nothing comes after it.
    pub fn is_final(&self) -> bool {
        matches!(self, Self::Done { .. } | Self::Failed { .. })
    }
}

impl From<Failure> for Event {
    fn from(reason: Failure) -> Self {
        Self::Failed { reason }
    }
}

#[derive(Clone)]
pub struct Kubsage {
    http: reqwest::Client,
    url: String,
}

impl Kubsage {
    /// Fails only if the HTTP client can't be built (no TLS backend), which is a startup bug.
    pub fn new(url: &str) -> anyhow::Result<Self> {
        let http = reqwest::Client::builder()
            .connect_timeout(Duration::from_secs(5))
            .timeout(TIMEOUT)
            .build()?;
        Ok(Self {
            http,
            url: url.trim_end_matches('/').to_owned(),
        })
    }

    pub fn ask(&self, question: &str) -> BoxStream<'static, Event> {
        #[derive(Serialize)]
        struct Ask<'a> {
            question: &'a str,
        }
        self.post("/ask", &Ask { question })
    }

    pub fn diagnose(&self, problem: &Problem) -> BoxStream<'static, Event> {
        self.post("/diagnose", problem)
    }

    /// Always yields exactly one final event, whatever goes wrong, so the caller never has to
    /// tell "still working" from "silently gave up". Boxed and 'static: the body is serialized
    /// up front, so the stream borrows nothing and can be moved into a spawned task.
    fn post(&self, path: &str, body: &impl Serialize) -> BoxStream<'static, Event> {
        let request = serde_json::to_vec(body).map(|body| {
            self.http
                .post(format!("{}{path}", self.url))
                .header(CONTENT_TYPE, "application/json")
                .body(body)
        });
        stream::once(async move {
            let only = |reason: Failure| stream::iter([Event::from(reason)]).left_stream();
            let request = match request {
                Ok(request) => request,
                Err(err) => {
                    warn!("encoding the kubsage request failed: {err:#}");
                    return only(Failure::Rejected);
                }
            };
            match request.send().await {
                Err(err) => {
                    warn!("kubsage unreachable: {err:#}");
                    only(Failure::Unreachable)
                }
                Ok(response) if response.status() == StatusCode::SERVICE_UNAVAILABLE => {
                    only(Failure::Busy)
                }
                Ok(response) if !response.status().is_success() => {
                    warn!(status = %response.status(), "kubsage rejected the request");
                    only(Failure::Rejected)
                }
                Ok(response) => events(response.bytes_stream()).right_stream(),
            }
        })
        .flatten()
        .boxed()
    }
}

/// Where [`events`] is between two items of the stream it yields.
struct Reader<S> {
    body: Pin<Box<S>>,
    /// Bytes after the last newline: the start of a line whose end hasn't arrived yet.
    partial: Vec<u8>,
    /// Parsed events not yielded yet (one chunk can hold several lines).
    ready: VecDeque<Event>,
    /// A final event went out: end the stream, whatever else the body holds.
    finished: bool,
}

/// Splits the body into lines and parses each one; stops after the first final event, and adds
/// `CutOff` if the body ends (or breaks) before one arrives.
fn events<S, B, E>(body: S) -> impl Stream<Item = Event> + Send + 'static
where
    S: Stream<Item = Result<B, E>> + Send + 'static,
    B: AsRef<[u8]>,
    E: Display,
{
    let reader = Reader {
        body: Box::pin(body),
        partial: Vec::new(),
        ready: VecDeque::new(),
        finished: false,
    };
    stream::unfold(reader, |mut reader| async move {
        loop {
            if reader.finished {
                return None;
            }
            if let Some(event) = reader.ready.pop_front() {
                reader.finished = event.is_final();
                return Some((event, reader));
            }
            match reader.body.next().await {
                Some(Ok(chunk)) => reader.push(chunk.as_ref()),
                Some(Err(err)) => {
                    warn!("kubsage stream broke: {err}");
                    reader.ready.push_back(Failure::CutOff.into());
                }
                None => reader.ready.push_back(Failure::CutOff.into()),
            }
        }
    })
}

impl<S> Reader<S> {
    /// Appends a chunk and queues an event for every line it completes.
    fn push(&mut self, chunk: &[u8]) {
        self.partial.extend_from_slice(chunk);
        while let Some(end) = self.partial.iter().position(|&byte| byte == b'\n') {
            let line: Vec<u8> = self.partial.drain(..=end).collect();
            self.ready.extend(parse(&line));
        }
        if self.partial.len() > MAX_LINE {
            self.ready.push_back(Failure::Garbled.into());
        }
    }
}

/// `None` for a blank line, `Garbled` for anything that isn't an event.
fn parse(line: &[u8]) -> Option<Event> {
    let line = line.trim_ascii();
    if line.is_empty() {
        return None;
    }
    let event = serde_json::from_slice(line).unwrap_or_else(|err| {
        warn!("unexpected line from kubsage: {err}");
        Failure::Garbled.into()
    });
    Some(event)
}

#[cfg(test)]
mod tests {
    use super::*;

    async fn collect(chunks: &[&'static str]) -> Vec<Event> {
        let chunks: Vec<_> = chunks
            .iter()
            .map(|chunk| Ok::<_, String>(chunk.as_bytes()))
            .collect();
        events(stream::iter(chunks)).collect().await
    }

    fn step(step: &str) -> Event {
        Event::Step {
            step: step.to_owned(),
        }
    }

    fn done(text: &str) -> Event {
        Event::Done {
            text: text.to_owned(),
        }
    }

    #[tokio::test]
    async fn joins_lines_split_across_chunks() {
        let events = collect(&[
            "{\"event\":\"queued\",\"position\":1}\n{\"event\":\"st",
            "ep\",\"step\":\"asking the model\"}\n\n",
            "{\"event\":\"done\",\"text\":\"OOMKilled [1]\"}\n",
        ])
        .await;
        assert_eq!(
            events,
            [
                Event::Queued { position: 1 },
                step("asking the model"),
                done("OOMKilled [1]"),
            ]
        );
    }

    #[tokio::test]
    async fn passes_on_kubsage_failures() {
        let events = collect(&["{\"event\":\"failed\",\"reason\":\"timeout\"}\n"]).await;
        assert_eq!(events, [Failure::Timeout.into()]);
    }

    #[tokio::test]
    async fn an_unknown_failure_reason_is_garbled() {
        let events = collect(&["{\"event\":\"failed\",\"reason\":\"busy\"}\n"]).await;
        assert_eq!(events, [Failure::Garbled.into()]);
    }

    #[tokio::test]
    async fn ends_with_cut_off_when_no_final_event_arrives() {
        let events = collect(&[
            "{\"event\":\"queued\",\"position\":2}\n",
            "{\"event\":\"done\"",
        ])
        .await;
        assert_eq!(
            events,
            [Event::Queued { position: 2 }, Failure::CutOff.into()]
        );
    }

    #[tokio::test]
    async fn a_broken_body_is_cut_off() {
        let body = stream::iter([
            Ok(b"{\"event\":\"queued\",\"position\":1}\n".as_slice()),
            Err("reset"),
        ]);
        let events: Vec<_> = events(body).collect().await;
        assert_eq!(
            events,
            [Event::Queued { position: 1 }, Failure::CutOff.into()]
        );
    }

    #[tokio::test]
    async fn stops_at_a_garbled_line() {
        let events = collect(&["<html>oops</html>\n{\"event\":\"done\",\"text\":\"x\"}\n"]).await;
        assert_eq!(events, [Failure::Garbled.into()]);
    }

    #[tokio::test]
    async fn stops_at_an_overlong_line() {
        let long: &'static str = Box::leak("a".repeat(MAX_LINE + 1).into_boxed_str());
        let events = collect(&[long, "\n"]).await;
        assert_eq!(events, [Failure::Garbled.into()]);
    }

    #[tokio::test]
    async fn ignores_anything_after_the_final_event() {
        let events = collect(&[
            "{\"event\":\"done\",\"text\":\"a\"}\n{\"event\":\"done\",\"text\":\"b\"}\n",
        ])
        .await;
        assert_eq!(events, [done("a")]);
    }

    #[test]
    fn serializes_problems_as_kubsage_expects() {
        let clusterwide = Problem::CiliumPolicy {
            namespace: None,
            name: "default-deny".to_owned(),
            message: "no rules".to_owned(),
        };
        assert_eq!(
            serde_json::to_value(&clusterwide).expect("a problem always serializes"),
            serde_json::json!({ "kind": "cilium-policy", "name": "default-deny", "message": "no rules" })
        );
    }

    /// A server answering every request with `status` and `body`.
    async fn server(status: StatusCode, body: &'static str) -> Kubsage {
        let app = axum::Router::new().fallback(move || async move { (status, body) });
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("loopback has a free ephemeral port");
        let addr = listener
            .local_addr()
            .expect("a bound socket has an address");
        tokio::spawn(async move { axum::serve(listener, app).await });
        Kubsage::new(&format!("http://{addr}/")).expect("the default client builds")
    }

    #[tokio::test]
    async fn streams_an_answer_over_http() {
        let kubsage = server(StatusCode::OK, "{\"event\":\"done\",\"text\":\"fine\"}\n").await;
        let events: Vec<_> = kubsage.ask("why?").collect().await;
        assert_eq!(events, [done("fine")]);
    }

    #[tokio::test]
    async fn a_full_queue_is_busy() {
        let kubsage = server(StatusCode::SERVICE_UNAVAILABLE, "{\"error\":\"busy\"}").await;
        let events: Vec<_> = kubsage.ask("why?").collect().await;
        assert_eq!(events, [Failure::Busy.into()]);
    }

    #[tokio::test]
    async fn other_error_statuses_are_rejected() {
        let kubsage = server(StatusCode::BAD_REQUEST, "").await;
        let events: Vec<_> = kubsage.ask("").collect().await;
        assert_eq!(events, [Failure::Rejected.into()]);
    }

    #[tokio::test]
    async fn a_closed_port_is_unreachable() {
        let listener =
            std::net::TcpListener::bind("127.0.0.1:0").expect("loopback has a free ephemeral port");
        let addr = listener
            .local_addr()
            .expect("a bound socket has an address");
        drop(listener);
        let kubsage = Kubsage::new(&format!("http://{addr}")).expect("the default client builds");
        let events: Vec<_> = kubsage.ask("why?").collect().await;
        assert_eq!(events, [Failure::Unreachable.into()]);
    }
}
