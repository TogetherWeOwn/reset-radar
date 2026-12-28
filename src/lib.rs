//! Reset Radar. The adapters discard source prose before anything crosses into D1.
mod feed;
mod runtime;
mod store;
mod webhook;

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use time::OffsetDateTime;
use worker::Url;

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
enum Source {
    Codex,
    Tracker,
    Claude,
    Musecode,
    Index,
}

impl Source {
    const ALL: [Self; 5] = [
        Self::Codex,
        Self::Tracker,
        Self::Claude,
        Self::Musecode,
        Self::Index,
    ];

    fn url(self) -> &'static str {
        match self {
            Self::Codex => "https://codex-reset.com/api/feed",
            Self::Tracker => "https://reset-tracker.com/feed.xml",
            Self::Claude => "https://www.clauderesets.com/feed.xml",
            Self::Musecode => "https://musecode-resets.com/rss/resets.xml",
            Self::Index => "https://theresetcompany.ai/api/v1/resets.json",
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
enum Provider {
    Codex,
    Claude,
    Antigravity,
    Musecode,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
enum Kind {
    Reset,
    BonusUsage,
    LimitChange,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
enum Status {
    Predicted,
    Announced,
    Confirmed,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
enum Scope {
    All,
    Weekly,
    Session,
    Free,
    Pro,
    Plus,
    Team,
    Max,
    Enterprise,
    Api,
    Paid,
}

#[derive(Debug, Serialize, Deserialize)]
struct Event {
    id: String,
    provider: Provider,
    scope: Scope,
    kind: Kind,
    status: Status,
    #[serde(with = "time::serde::rfc3339")]
    observed_at: OffsetDateTime,
    #[serde(with = "time::serde::rfc3339")]
    effective_at: OffsetDateTime,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    evidence_urls: Vec<String>,
}

impl Event {
    fn topic(&self) -> String {
        serde_json::json!([self.provider, self.scope, self.kind, self.status]).to_string()
    }

    fn normalize(&mut self, source: Source) {
        let identity = serde_json::json!([source, self.id, self.topic()]);
        self.id = hex::encode(Sha256::digest(identity.to_string()));
        self.evidence_urls
            .retain(|url| url.len() <= 2048 && https(url));
        if self.evidence_urls.is_empty() {
            self.evidence_urls.push(source.url().to_owned());
        }
    }
}

fn https(value: &str) -> bool {
    Url::parse(value).is_ok_and(|url| {
        url.scheme() == "https"
            && url.has_host()
            && url.username().is_empty()
            && url.password().is_none()
    })
}
