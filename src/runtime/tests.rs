use super::*;
use futures::executor::block_on;
use hmac::{Hmac, Mac};
use serde::{Serialize, de::DeserializeOwned};
use serde_json::Value;
use sha2::Sha256;
use std::{
    cell::RefCell,
    io::{BufRead, BufReader, Write},
    process::{Child, ChildStdout, Command, Stdio},
};

mod index_alert_review;
mod index_comparison;

const NOW: i64 = 1798459500;
const CODEX: &str = include_str!("../../tests/fixtures/codex.json");
const TRACKER: &str = include_str!("../../tests/fixtures/tracker.xml");
const CLAUDE: &str = include_str!("../../tests/fixtures/claude.xml");
const MUSE: &str = include_str!("../../tests/fixtures/musecode.xml");
const INDEX: &str = include_str!("../../tests/fixtures/index.json");
const QUIET: &str = r#"{"signal":null,"events":[],"radar_context":[]}"#;
const EMPTY_RSS: &str = "<rss><channel/></rss>";
const KEY: &str = "local-test-key";
const URL: &str = "https://receiver.example/events";

struct Sqlite(RefCell<Child>, RefCell<BufReader<ChildStdout>>);

impl Sqlite {
    fn new() -> Self {
        Self::open(false)
    }

    fn open(before_index_alerts: bool) -> Self {
        let mut command = Command::new("python3");
        command.args(["-IS", "tests/sqlite.py"]);
        if before_index_alerts {
            command.arg("--before-index-alerts");
        }
        let mut child = command
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .spawn()
            .unwrap();
        let reader = BufReader::new(child.stdout.take().unwrap());
        Self(RefCell::new(child), RefCell::new(reader))
    }

    fn query<T: DeserializeOwned>(&self, statements: impl Serialize) -> Result<Vec<T>> {
        writeln!(
            self.0.borrow_mut().stdin.as_mut().unwrap(),
            "{}",
            json!(statements)
        )?;
        let mut line = String::new();
        self.1.borrow_mut().read_line(&mut line)?;
        Ok(serde_json::from_str(&line)?)
    }
    fn outbox(&self) -> Vec<Value> {
        self.query(json!([{
            "sql": "SELECT event_id, outcome FROM outbox ORDER BY event_id",
            "args": []
        }]))
        .unwrap()
    }
}

impl Drop for Sqlite {
    fn drop(&mut self) {
        let child = self.0.get_mut();
        child.stdin.take();
        let status = child.wait().unwrap();
        assert!(std::thread::panicking() || status.success());
    }
}

impl Database for Sqlite {
    async fn batch<T: DeserializeOwned>(&self, statements: &[store::Statement]) -> Result<Vec<T>> {
        self.query(statements)
    }
}

struct Sent {
    id: String,
    body: String,
    timestamp: String,
    signature: String,
}

struct Fixtures<'a> {
    codex: &'a str,
    tracker: &'a str,
    claude: &'a str,
    musecode: &'a str,
    index: &'a str,
    index_tags: RefCell<Vec<Option<String>>>,
    response: u16,
    posts: RefCell<Vec<Sent>>,
}

impl Default for Fixtures<'_> {
    fn default() -> Self {
        Self {
            codex: QUIET,
            tracker: EMPTY_RSS,
            claude: EMPTY_RSS,
            musecode: EMPTY_RSS,
            index: INDEX,
            index_tags: RefCell::default(),
            response: 204,
            posts: RefCell::default(),
        }
    }
}

impl Http for Fixtures<'_> {
    async fn send(&self, request: Outbound<'_>) -> Result<Reply> {
        // Give a second scheduler a turn while the first waits for the network.
        let mut pending = true;
        std::future::poll_fn(|cx| {
            if std::mem::take(&mut pending) {
                cx.waker().wake_by_ref();
                std::task::Poll::Pending
            } else {
                std::task::Poll::Ready(())
            }
        })
        .await;
        let (status, body) = match request {
            Outbound::Feed(source, etag) => {
                let body = match source {
                    Source::Codex => self.codex,
                    Source::Tracker => self.tracker,
                    Source::Claude => self.claude,
                    Source::Musecode => self.musecode,
                    Source::Index => {
                        self.index_tags.borrow_mut().push(etag.map(str::to_owned));
                        self.index
                    }
                };
                match body {
                    "outage" => return Err("timeout".into()),
                    "limit" => (429, ""),
                    "unchanged" => (304, ""),
                    _ => (200, body),
                }
            }
            Outbound::Post(url, signed) => {
                assert_eq!(url, URL);
                self.posts.borrow_mut().push(Sent {
                    id: signed.id.into(),
                    body: signed.body.into(),
                    timestamp: signed.timestamp,
                    signature: signed.signature,
                });
                (self.response, "")
            }
        };
        Ok(Reply {
            status,
            etag: (status == 200).then(|| r#""v1""#.into()),
            body: body.into(),
            retry_after: (status == 429).then(|| "900".into()),
        })
    }
}

fn tick(db: &Sqlite, feeds: &Fixtures<'_>, now: i64) {
    let hook = Webhook::new(URL.into(), KEY.into()).unwrap();
    block_on(run(db, feeds, now, Some(&hook))).unwrap();
}

fn get(db: &Sqlite, path: &str, now: i64) -> (u16, Value) {
    let url = Url::parse(&format!("https://example.test{path}")).unwrap();
    block_on(api(db, &url, now)).unwrap()
}

#[test]
fn december_28_null_signal_and_button_produce_one_signed_alert() {
    let db = Sqlite::new();
    let mut body: Value = serde_json::from_str(CODEX).unwrap();
    body["events"] = json!([]);
    let context = body.to_string();
    let mut feeds = Fixtures {
        codex: &context,
        ..Default::default()
    };
    tick(&db, &feeds, NOW - 600);
    tick(&db, &feeds, NOW - 300);
    assert_eq!(get(&db, "/v1/events", NOW).1["events"], json!([]));
    assert!(feeds.posts.borrow().is_empty());
    feeds.codex = CODEX;
    tick(&db, &feeds, NOW);
    tick(&db, &feeds, NOW + 300);
    let events = get(&db, "/v1/events", NOW).1["events"].clone();
    assert_eq!(events.as_array().unwrap().len(), 1);
    let e = &events[0];
    assert_eq!(e["effective_at"], "2026-12-28T12:00:00Z");
    assert_eq!(e["observed_at"], "2026-12-28T12:05:00Z");
    assert_eq!(e["status"], "confirmed");
    assert_eq!(e["evidence_urls"].as_array().unwrap().len(), 2);
    assert!(
        e["evidence_urls"]
            .to_string()
            .contains("2137338978378641753")
    );
    let posts = feeds.posts.borrow();
    assert_eq!(posts.len(), 1);
    let post = &posts[0];
    assert_eq!(post.id, e["id"]);
    assert_eq!(post.timestamp, NOW.to_string());
    assert_eq!(
        serde_json::from_str::<Value>(&post.body).unwrap(),
        json!({
            "id":post.id,"kind":"reset","status":"confirmed","provider":"codex","scope":"weekly",
            "observed_at":"2026-12-28T12:05:00Z","effective_at":"2026-12-28T12:00:00Z"
        })
    );
    let sig = hex::decode(post.signature.strip_prefix("sha256=").unwrap()).unwrap();
    let verify = |body: &str| {
        let mut mac = Hmac::<Sha256>::new_from_slice(KEY.as_bytes()).unwrap();
        mac.update(format!("{}.{body}", post.timestamp).as_bytes());
        mac.verify_slice(&sig).is_ok()
    };
    assert!(verify(&post.body));
    assert!(!verify("{}"));
}

#[test]
fn outages_keep_last_good_data_and_first_success_is_per_source() {
    let db = Sqlite::new();
    let mut feeds = Fixtures {
        codex: CODEX,
        tracker: "outage",
        claude: CLAUDE,
        musecode: "<html/>",
        ..Default::default()
    };
    tick(&db, &feeds, NOW);
    let (status, health) = get(&db, "/health", NOW);
    assert_eq!(status, 503);
    assert_eq!(health["sources"].as_array().unwrap().len(), 5);
    let mut snapshot = get(&db, "/v1/current", NOW).1;
    assert_eq!(snapshot["events"].as_array().unwrap().len(), 2);
    feeds.codex = "limit";
    feeds.tracker = TRACKER;
    feeds.musecode = MUSE;
    tick(&db, &feeds, NOW + 300);
    assert!(feeds.posts.borrow().is_empty());
    snapshot = get(&db, "/v1/current", NOW + 300).1;
    let sources = snapshot["sources"].as_array().unwrap();
    let codex = sources.iter().find(|s| s["name"] == "codex").unwrap();
    assert_eq!(codex["succeeded_at"], NOW);
    assert_eq!(codex["stale"], true);
    assert_eq!(codex["next_poll"], NOW + 1200);
    let events = snapshot["events"].as_array().unwrap();
    assert_eq!(events.len(), 4);
    let event = |provider: &str| events.iter().find(|e| e["provider"] == provider).unwrap();
    assert_eq!(event("codex")["evidence_urls"].as_array().unwrap().len(), 3);
    assert_eq!(event("claude")["kind"], "bonus_usage");
    assert_eq!(event("claude")["status"], "announced");
    assert_eq!(event("antigravity")["kind"], "reset");
    assert_eq!(event("musecode")["kind"], "limit_change");
    assert!(!snapshot.to_string().contains("untrusted"));
    feeds.codex = QUIET;
    tick(&db, &feeds, NOW + 600);
    assert_eq!(get(&db, "/health", NOW + 600).0, 503);
    tick(&db, &feeds, NOW + 1200);
    assert_eq!(get(&db, "/health", NOW + 1200).0, 200);
    assert_eq!(get(&db, "/health", NOW + 2100).0, 503);
    assert!(feeds.posts.borrow().is_empty());
}

#[test]
fn prediction_announcement_and_confirmation_survive_pagination_and_replays() {
    let db = Sqlite::new();
    let mut feeds = Fixtures::default();
    tick(&db, &feeds, NOW - 300);
    let predicted = CODEX.replace("\"reset\"", "\"prediction\"");
    let announced = CODEX.replace("\"reset\"", "\"announcement\"");
    feeds.codex = &predicted;
    tick(&db, &feeds, NOW);
    assert!(feeds.posts.borrow().is_empty());
    feeds.codex = &announced;
    tick(&db, &feeds, NOW + 300);
    feeds.codex = CODEX;
    tick(&db, &feeds, NOW + 600);
    feeds.tracker = TRACKER;
    tick(&db, &feeds, NOW + 900);
    let posts = feeds.posts.borrow();
    assert_eq!(posts.len(), 3);
    assert_ne!(posts[0].id, posts[1].id);
    let page = get(&db, "/v1/events?limit=2", NOW + 900).1;
    assert_eq!(page["events"][0]["provider"], "antigravity");
    assert_eq!(page["events"][1]["status"], "confirmed");
    assert_eq!(page["events"][1]["id"], posts[1].id);
    let next = format!(
        "/v1/events?cursor={}",
        page["next_cursor"].as_str().unwrap()
    );
    let history = get(&db, &next, NOW + 900).1;
    assert_eq!(history["events"][0]["status"], "announced");
    assert_eq!(history["events"][1]["status"], "predicted");
    assert!(history["next_cursor"].is_null());
    for bad in [
        "?cursor=-1",
        "?cursor=abc",
        "?limit=0",
        "?limit=101",
        "?url=https://example.com",
    ] {
        assert_eq!(get(&db, &format!("/v1/events{bad}"), NOW).0, 400);
    }
    assert_eq!(get(&db, "/subscribe", NOW).0, 404);
}

#[test]
fn concurrent_runs_and_crashed_senders_converge() {
    let db = Sqlite::new();
    let mut feeds = Fixtures::default();
    tick(&db, &feeds, NOW - 300);
    feeds.codex = CODEX;
    feeds.tracker = TRACKER;
    let hook = Webhook::new(URL.into(), KEY.into()).unwrap();
    block_on(async {
        let (a, b) = futures::join!(
            run(&db, &feeds, NOW, Some(&hook)),
            run(&db, &feeds, NOW, Some(&hook))
        );
        a.unwrap();
        b.unwrap();
        assert_eq!(feeds.posts.borrow().len(), 2);
        assert!(
            store::start_poll(&db, Source::Claude, NOW + 300)
                .await
                .unwrap()
                .is_some()
        );
        let observed = OffsetDateTime::from_unix_timestamp(NOW + 300).unwrap();
        let events = feed::parse(Source::Claude, CLAUDE, observed).unwrap();
        store::save(&db, Source::Claude, NOW + 300, events, None, true)
            .await
            .unwrap();
        let first = store::claim(&db, NOW + 300).await.unwrap().pop().unwrap();
        assert!(store::claim(&db, NOW + 301).await.unwrap().is_empty());
        let second = store::claim(&db, NOW + 421).await.unwrap().pop().unwrap();
        assert_eq!(first.event_id, second.event_id);
        store::finish(&db, &first, store::Outcome::Delivered)
            .await
            .unwrap();
        store::finish(&db, &second, store::Outcome::RetryAt(NOW + 800))
            .await
            .unwrap();
        assert_eq!(
            store::claim(&db, NOW + 801).await.unwrap()[0].event_id,
            second.event_id
        );
    });
}

#[test]
fn delivery_retries_keep_the_key_and_body_and_respect_retry_after() {
    let db = Sqlite::new();
    let mut feeds = Fixtures::default();
    tick(&db, &feeds, NOW - 300);
    feeds.codex = CODEX;
    feeds.response = 429;
    tick(&db, &feeds, NOW);
    feeds.codex = "outage";
    tick(&db, &feeds, NOW + 300);
    assert_eq!(feeds.posts.borrow().len(), 1);
    feeds.response = 503;
    tick(&db, &feeds, NOW + 900);
    tick(&db, &feeds, NOW + 1200);
    assert_eq!(feeds.posts.borrow().len(), 2);
    feeds.response = 204;
    tick(&db, &feeds, NOW + 1500);
    tick(&db, &feeds, NOW + 3600);
    let posts = feeds.posts.borrow();
    assert_eq!(posts.len(), 3);
    for post in &posts[1..] {
        assert_eq!(post.id, posts[0].id);
        assert_eq!(post.body, posts[0].body);
        assert_ne!(post.signature, posts[0].signature);
    }
}

#[test]
fn redirects_are_terminal_and_transient_failures_are_bounded() {
    for (response, expected) in [(302, 1), (400, 1), (503, 5)] {
        let db = Sqlite::new();
        let mut feeds = Fixtures::default();
        tick(&db, &feeds, NOW - 300);
        feeds.codex = CODEX;
        feeds.response = response;
        for i in 0..7 {
            tick(&db, &feeds, NOW + i * 3600);
        }
        assert_eq!(feeds.posts.borrow().len(), expected);
    }
}

#[test]
fn disabled_webhooks_do_not_queue_history() {
    assert!(Webhook::new("http://receiver.example".into(), KEY.into()).is_none());
    assert!(Webhook::new("https://user@receiver.example".into(), KEY.into()).is_none());
    assert!(Webhook::new(URL.into(), String::new()).is_none());
    let db = Sqlite::new();
    let mut feeds = Fixtures::default();
    tick(&db, &feeds, NOW - 300);
    feeds.codex = CODEX;
    block_on(run(&db, &feeds, NOW, None)).unwrap();
    tick(&db, &feeds, NOW + 300);
    assert!(feeds.posts.borrow().is_empty());
    assert_eq!(
        get(&db, "/v1/events", NOW + 300).1["events"][0]["provider"],
        "codex"
    );
}

#[test]
fn speculative_posts_do_not_generate_forecasts_or_confirmations() {
    let time = OffsetDateTime::from_unix_timestamp(NOW).unwrap();
    for title in [
        "No reset confirmed",
        "Reset confirmed?",
        "Waiting for reset",
        "Maybe a reset prediction",
        "Claude may reset",
        "Claude reset prediction discussion",
        "I predicted a reset",
        "Button was pressed",
    ] {
        let xml = CLAUDE.replace("Claude Code bonus usage announced", title);
        assert!(
            feed::parse(Source::Claude, &xml, time)
                .unwrap()
                .events
                .is_empty()
        );
    }
    let body = r#"{"events":[],"signal":{"text":"reset likely soon"}}"#;
    assert!(
        feed::parse(Source::Codex, body, time)
            .unwrap()
            .events
            .is_empty()
    );
    let body = r#"{"events":[],"signal":{"id":"a","type":"prediction","effective_at":"2026-12-30T00:00:00Z"}}"#;
    assert_eq!(
        feed::parse(Source::Codex, body, time).unwrap().events[0].status,
        crate::Status::Predicted
    );
    assert!(feed::parse(Source::Tracker, "<html><channel/></html>", time).is_err());
    let dated = CLAUDE.replace(
        "Claude Code bonus usage announced",
        "Claude weekly reset - Dec 28, 2026",
    );
    let events = feed::parse(Source::Claude, &dated, time).unwrap().events;
    assert_eq!(events[0].status, crate::Status::Confirmed);
    assert_eq!(events[0].scope, crate::Scope::Weekly);
}

#[test]
fn latest_by_effective_time_survives_late_history_and_a_corrected_timestamp() {
    let db = Sqlite::new();
    let mut feeds = Fixtures {
        codex: CODEX,
        ..Default::default()
    };
    tick(&db, &feeds, NOW);
    let initial = get(&db, "/v1/current", NOW).1["events"][0]["id"].clone();
    let corrected = CODEX.replace("07:00:00", "07:01:00");
    feeds.codex = &corrected;
    tick(&db, &feeds, NOW + 300);
    assert!(feeds.posts.borrow().is_empty());
    let older = CODEX
        .replace("2026-12-28", "2026-12-27")
        .replace("2137338978378641752", "older");
    feeds.codex = &older;
    tick(&db, &feeds, NOW + 600);
    let history = get(&db, "/v1/events", NOW + 600).1;
    assert_eq!(history["events"].as_array().unwrap().len(), 2);
    let current = get(&db, "/v1/current", NOW + 600).1;
    assert_eq!(current["events"].as_array().unwrap().len(), 1);
    assert_eq!(current["events"][0]["id"], initial);
}

#[test]
fn a_delayed_poll_cannot_overwrite_a_newer_result() {
    let db = Sqlite::new();
    let feeds = Fixtures {
        codex: CODEX,
        ..Default::default()
    };
    block_on(async {
        assert!(
            store::start_poll(&db, Source::Codex, NOW - 300)
                .await
                .unwrap()
                .is_some()
        );
        run(&db, &feeds, NOW, None).await.unwrap();
        store::failed(&db, Source::Codex, NOW - 300, NOW + 3600)
            .await
            .unwrap();
        store::save(
            &db,
            Source::Codex,
            NOW - 300,
            feed::Feed::default(),
            None,
            true,
        )
        .await
        .unwrap();
    });
    let (status, health) = get(&db, "/health", NOW);
    assert_eq!(status, 200);
    let codex = health["sources"]
        .as_array()
        .unwrap()
        .iter()
        .find(|row| row["name"] == "codex")
        .unwrap();
    assert_eq!(codex["succeeded_at"], NOW);
    assert_eq!(codex["next_poll"], NOW + 300);
    assert_eq!(
        get(&db, "/v1/events", NOW).1["events"][0]["status"],
        "confirmed"
    );
}

#[test]
fn a_concurrent_first_import_cannot_silence_a_warm_source() {
    for cold_first in [true, false] {
        let db = Sqlite::new();
        let mut feeds = Fixtures {
            tracker: TRACKER,
            ..Default::default()
        };
        block_on(poll(&db, &feeds, Source::Codex, NOW - 300, true)).unwrap();
        feeds.codex = CODEX;
        let mut order = [Source::Tracker, Source::Codex];
        if !cold_first {
            order.reverse();
        }
        for source in order {
            block_on(poll(&db, &feeds, source, NOW, true)).unwrap();
        }
        tick(&db, &feeds, NOW);
        tick(&db, &feeds, NOW + 300);
        let posts = feeds.posts.borrow();
        assert_eq!(posts.len(), 1);
        assert_eq!(
            serde_json::from_str::<Value>(&posts[0].body).unwrap()["provider"],
            "codex"
        );
    }
}

#[test]
fn revision_forecast_withdrawal_and_earlier_replacement() {
    let db = Sqlite::new();
    let later = r#"{"events":[],"signal":{"id":"a","type":"prediction","effective_at":"2026-12-30T12:00:00Z"}}"#;
    let earlier = later.replace("30T", "29T").replace("\"a\"", "\"b\"");
    let mut feeds = Fixtures::default();
    for (i, (body, expected)) in [
        (later, Some("2026-12-30T12:00:00Z")),
        ("outage", Some("2026-12-30T12:00:00Z")),
        (QUIET, None),
        (&earlier, Some("2026-12-29T12:00:00Z")),
        (later, Some("2026-12-30T12:00:00Z")),
        (&earlier, Some("2026-12-29T12:00:00Z")),
    ]
    .into_iter()
    .enumerate()
    {
        feeds.codex = body;
        let now = NOW + i as i64 * 300;
        tick(&db, &feeds, now);
        let current = get(&db, "/v1/current", now).1;
        assert_eq!(current["events"][0]["effective_at"].as_str(), expected);
    }
    assert_eq!(
        get(&db, "/v1/events", NOW + 1500).1["events"]
            .as_array()
            .unwrap()
            .len(),
        2
    );
    assert!(feeds.posts.borrow().is_empty());
}

#[test]
fn revision_rescheduled_announcement_alerts_once_per_time() {
    let db = Sqlite::new();
    let mut feeds = Fixtures::default();
    tick(&db, &feeds, NOW);
    let initial = CODEX
        .replace("\"reset\"", "\"announcement\"")
        .replace("07:00:00-05:00", "22:00:00Z");
    let earlier = initial.replace("22:00:00Z", "18:00:00Z");
    feeds.codex = &initial;
    tick(&db, &feeds, NOW + 300);
    feeds.codex = &earlier;
    tick(&db, &feeds, NOW + 600);
    tick(&db, &feeds, NOW + 900);
    let posts = feeds.posts.borrow();
    assert_eq!(posts.len(), 2);
    assert_ne!(posts[0].id, posts[1].id);
    assert_eq!(
        get(&db, "/v1/current", NOW + 900).1["events"][0]["effective_at"],
        "2026-12-28T18:00:00Z"
    );
    assert_eq!(
        get(&db, "/v1/events", NOW + 900).1["events"]
            .as_array()
            .unwrap()
            .len(),
        2
    );
}

#[test]
fn revision_bad_siblings_do_not_hide_valid_alerts() {
    let db = Sqlite::new();
    let mut feeds = Fixtures::default();
    tick(&db, &feeds, NOW);
    let mixed = CLAUDE.replace(
        "</channel>",
        "<item><title>unrelated</title></item></channel>",
    );
    let mut json: Value = serde_json::from_str(CODEX).unwrap();
    json["events"]
        .as_array_mut()
        .unwrap()
        .push(serde_json::json!({"type":"reset","id":"bad","effective_at":"broken"}));
    let body = json.to_string();
    feeds.claude = &mixed;
    feeds.codex = &body;
    tick(&db, &feeds, NOW + 300);
    assert_eq!(feeds.posts.borrow().len(), 2);
    assert_eq!(get(&db, "/health", NOW + 300).0, 503);
    assert_eq!(
        get(&db, "/v1/current", NOW + 300).1["events"]
            .as_array()
            .unwrap()
            .len(),
        2
    );
    feeds.claude = CLAUDE;
    feeds.codex = CODEX;
    tick(&db, &feeds, NOW + 600);
    assert_eq!(get(&db, "/health", NOW + 600).0, 200);
    assert_eq!(feeds.posts.borrow().len(), 2);
}

#[test]
fn transition_unusable_signal_retires_forecast() {
    let db = Sqlite::new();
    let mut feeds = Fixtures {
        codex: r#"{"events":[],"signal":{"id":"a","type":"prediction","effective_at":"2026-12-30T12:00:00Z"}}"#,
        ..Default::default()
    };
    tick(&db, &feeds, NOW);
    feeds.codex = r#"{"events":[],"signal":{"text":"reset likely soon"}}"#;
    tick(&db, &feeds, NOW + 300);
    assert_eq!(get(&db, "/v1/current", NOW + 300).1["events"], json!([]));
    assert_eq!(get(&db, "/health", NOW + 300).0, 200);
}

const PLAN_A: &str =
    r#"{"events":[{"id":"plan","type":"announcement","effective_at":"2026-12-29T22:00:00Z"}]}"#;
const PLAN_B: &str =
    r#"{"events":[{"id":"plan","type":"announcement","effective_at":"2026-12-29T18:00:00Z"}]}"#;

#[test]
fn transition_back_to_previous_time_is_new() {
    let db = Sqlite::new();
    let mut feeds = Fixtures::default();
    tick(&db, &feeds, NOW);
    for (i, body) in [PLAN_A, PLAN_B, PLAN_A, PLAN_A].into_iter().enumerate() {
        feeds.codex = body;
        tick(&db, &feeds, NOW + 300 * (i as i64 + 1));
    }
    let posts = feeds.posts.borrow();
    assert_eq!(posts.len(), 3);
    assert_ne!(posts[0].id, posts[2].id);
    assert_eq!(
        get(&db, "/v1/events", NOW + 1200).1["events"]
            .as_array()
            .unwrap()
            .len(),
        3
    );
}

#[test]
fn transition_cancels_stale_retry() {
    let db = Sqlite::new();
    let mut feeds = Fixtures::default();
    tick(&db, &feeds, NOW);
    feeds.codex = PLAN_A;
    feeds.response = 429;
    tick(&db, &feeds, NOW + 300);
    feeds.codex = PLAN_B;
    feeds.response = 204;
    tick(&db, &feeds, NOW + 600);
    tick(&db, &feeds, NOW + 1200);
    let posts = feeds.posts.borrow();
    assert_eq!(posts.len(), 2);
    assert!(posts[1].body.contains("18:00:00"));
}

#[test]
fn agreed_schedule_replaces_old_time_in_either_order() {
    let mut failures = Vec::new();
    for tracker_first in [true, false] {
        for tracker_moves_first in [false, true] {
            for minute in [55, 50, 49] {
                let db = Sqlite::new();
                let original = "2026-12-29T12:00:00Z";
                let revised = format!("2026-12-29T11:{minute}:00Z");
                let plan = r#"{"events":[{"id":"plan","scope":"weekly","type":"announcement","effective_at":"2026-12-29T12:00:00Z"}]}"#;
                let tracker = "<rss><channel><item><title>Codex weekly reset scheduled</title><link>https://example.org/a</link><guid>a</guid><pubDate>2026-12-29T12:00:00Z</pubDate></item></channel></rss>";
                let moved_plan = plan.replace(original, &revised);
                let moved_tracker = tracker.replace(original, &revised);
                let mut feeds = Fixtures::default();
                tick(&db, &feeds, NOW);
                if tracker_first {
                    feeds.tracker = tracker;
                } else {
                    feeds.codex = plan;
                }
                tick(&db, &feeds, NOW + 300);
                feeds.tracker = tracker;
                feeds.codex = plan;
                tick(&db, &feeds, NOW + 600);
                assert_eq!(feeds.posts.borrow().len(), 1);
                if tracker_moves_first {
                    feeds.tracker = &moved_tracker;
                } else {
                    feeds.codex = &moved_plan;
                }
                tick(&db, &feeds, NOW + 900);
                feeds.tracker = &moved_tracker;
                feeds.codex = &moved_plan;
                for step in [1200, 1500] {
                    tick(&db, &feeds, NOW + step);
                    let current = get(&db, "/v1/current", NOW + step).1;
                    let time = &current["events"][0]["effective_at"];
                    if time != &revised || feeds.posts.borrow().len() != 2 {
                        failures.push((
                            tracker_first,
                            tracker_moves_first,
                            minute,
                            step,
                            time.clone(),
                            feeds.posts.borrow().len(),
                        ));
                    }
                }
            }
        }
    }
    assert!(failures.is_empty(), "{failures:?}");
}

#[test]
fn malformed_rss_still_delivers_one_alert() {
    for bad in [
        "<item><title>X</title><title>Y</title></item>",
        "<item><description><p>Text</p></description></item>",
    ] {
        let db = Sqlite::new();
        let body = CLAUDE.replace("</channel>", &format!("{bad}</channel>"));
        let mut feeds = Fixtures::default();
        tick(&db, &feeds, NOW);
        feeds.claude = &body;
        tick(&db, &feeds, NOW + 300);
        tick(&db, &feeds, NOW + 600);
        assert_eq!(get(&db, "/health", NOW + 600).0, 503);
        assert_eq!(feeds.posts.borrow().len(), 1);
    }
}

#[test]
fn conflicting_schedule_ids_do_not_repeat_alerts() {
    let db = Sqlite::new();
    let mut feeds = Fixtures::default();
    tick(&db, &feeds, NOW);
    feeds.codex = r#"{"events":[{"id":"plan","type":"announcement","effective_at":"2026-12-29T22:00:00Z"},{"id":"plan","type":"announcement","effective_at":"2026-12-29T18:00:00Z"}]}"#;
    tick(&db, &feeds, NOW + 300);
    let count = feeds.posts.borrow().len();
    tick(&db, &feeds, NOW + 600);
    assert_eq!(feeds.posts.borrow().len(), count);
    assert_eq!(get(&db, "/health", NOW + 600).0, 503);
}

#[test]
fn broken_forecast_keeps_last_good_prediction() {
    let db = Sqlite::new();
    let mut feeds = Fixtures {
        codex: r#"{"events":[],"signal":{"id":"a","type":"prediction","effective_at":"2026-12-30T12:00:00Z"}}"#,
        ..Default::default()
    };
    tick(&db, &feeds, NOW);
    feeds.codex =
        r#"{"events":[],"signal":{"id":"a","type":"prediction","effective_at":"invalid"}}"#;
    tick(&db, &feeds, NOW + 300);
    assert_eq!(get(&db, "/health", NOW + 300).0, 503);
    assert_eq!(
        get(&db, "/v1/current", NOW + 300).1["events"][0]["status"],
        "predicted"
    );
}

#[test]
fn invalid_first_rss_response_never_enables_historical_alerts() {
    let old = CLAUDE.replace("28 Dec", "21 Dec").replace("news-1", "old");
    let mut failures = Vec::new();
    for invalid in [
        format!("Warning: feed generation failed\n{EMPTY_RSS}"),
        format!("{EMPTY_RSS}\nWarning: feed generation failed"),
    ] {
        let db = Sqlite::new();
        let mut feeds = Fixtures {
            claude: &invalid,
            ..Default::default()
        };
        tick(&db, &feeds, NOW);
        let status = get(&db, "/health", NOW).0;
        feeds.claude = &old;
        tick(&db, &feeds, NOW + 300);
        assert_eq!(get(&db, "/health", NOW + 300).0, 200);
        assert_eq!(
            get(&db, "/v1/events", NOW + 300).1["events"][0]["effective_at"],
            "2026-12-21T12:00:00Z"
        );
        let historical = feeds.posts.borrow().len();
        feeds.claude = CLAUDE;
        tick(&db, &feeds, NOW + 600);
        tick(&db, &feeds, NOW + 900);
        let posts = feeds.posts.borrow();
        assert_eq!(posts.len(), historical + 1);
        assert!(posts.last().unwrap().body.contains("2026-12-28T12:00:00Z"));
        if (status, historical) != (503, 0) {
            failures.push((invalid, status, historical));
        }
    }
    assert!(failures.is_empty(), "{failures:?}");
}

#[test]
fn rss_document_boundaries_allow_only_xml_miscellany() {
    let valid = format!(
        "\u{feff}<?xml version=\"1.0\"?>\n<!-- before --><?feed ok?><!DOCTYPE rss>\t{CLAUDE}\r\n<!-- after --><?feed done?> "
    );
    let parse = |s: &str| {
        feed::parse(
            Source::Claude,
            s,
            OffsetDateTime::from_unix_timestamp(NOW).unwrap(),
        )
    };
    assert_eq!(parse(&valid).unwrap().events.len(), 1);
    let mut accepted = Vec::new();
    for token in [
        "&amp;",
        "&#32;",
        "<![CDATA[ ]]>",
        "\u{a0}",
        "<extra/>",
        "<!-- bad -- comment -->",
    ] {
        for input in [format!("{token}{EMPTY_RSS}"), format!("{EMPTY_RSS}{token}")] {
            if parse(&input).is_ok() {
                accepted.push(input);
            }
        }
    }
    for input in [
        format!("{EMPTY_RSS}<!DOCTYPE rss>"),
        format!("{EMPTY_RSS}<?xml version=\"1.0\"?>"),
        format!(" <?xml version=\"1.0\"?>{EMPTY_RSS}"),
        format!("<!DOCTYPE rss><!DOCTYPE rss>{EMPTY_RSS}"),
        format!("<?xml version=\"1.0\"?><?xml version=\"1.0\"?>{EMPTY_RSS}"),
    ] {
        if parse(&input).is_ok() {
            accepted.push(input);
        }
    }
    assert!(accepted.is_empty(), "{accepted:?}");
}

fn index_promise() -> Value {
    let mut list: Value = serde_json::from_str(INDEX).unwrap();
    list["codex"] = json!({
        "status":"announced", "next":"2026-12-29T00:00:00Z",
        "next_source":"https://example.org/plan"
    });
    list
}

const WEEKLY_INDEX_PROMISE: &str = r#"{"events":[{"id":"plan","scope":"weekly","type":"announcement","effective_at":"2026-12-29T00:00:00Z","url":"https://example.org/plan"}]}"#;

#[test]
fn index_alert_queues_after_a_silent_cross_scope_counterpart() {
    let plan = index_promise().to_string();
    let mut counts = Vec::new();
    for (first, second) in [
        (Source::Index, Source::Codex),
        (Source::Codex, Source::Index),
    ] {
        for first_import in [true, false] {
            let db = Sqlite::new();
            let mut feeds = Fixtures::default();
            if first_import {
                block_on(poll(&db, &feeds, second, NOW, true)).unwrap();
            } else {
                tick(&db, &feeds, NOW - 300);
            }
            feeds.index = &plan;
            feeds.codex = WEEKLY_INDEX_PROMISE;
            block_on(poll(&db, &feeds, first, NOW, first_import)).unwrap();
            assert!(db.outbox().is_empty(), "{first:?} {first_import}");

            let now = NOW + 300;
            block_on(poll(&db, &feeds, second, now, true)).unwrap();
            let queued = db.outbox().len();
            tick(&db, &feeds, now);
            counts.push((first, first_import, queued, feeds.posts.borrow().len()));
        }
    }
    assert_eq!(
        counts,
        [
            (Source::Index, true, 1, 1),
            (Source::Index, false, 1, 1),
            (Source::Codex, true, 1, 1),
            (Source::Codex, false, 1, 1),
        ],
        "(first source, first import, queued, sent)"
    );
}

#[test]
fn index_alert_reuses_supported_event_when_the_returning_time_differs() {
    let db = Sqlite::new();
    let mut feeds = Fixtures::default();
    tick(&db, &feeds, NOW);
    feeds.codex = r#"{"events":[{"id":"plan","type":"announcement","effective_at":"2026-12-28T23:55:00Z","url":"https://example.org/codex"}]}"#;
    tick(&db, &feeds, NOW + 300);
    let mut plan = index_promise();
    let original = plan.to_string();
    feeds.index = &original;
    tick(&db, &feeds, NOW + 600);
    assert_eq!(db.outbox().len(), 1);
    assert_eq!(feeds.posts.borrow().len(), 1);
    let history = get(&db, "/v1/events", NOW + 600).1["events"].clone();
    assert_eq!(history.as_array().unwrap().len(), 1);

    feeds.index = INDEX;
    tick(&db, &feeds, NOW + 900);
    assert_eq!(get(&db, "/v1/current", NOW + 900).1["events"], history);
    plan["codex"]["next"] = json!("2026-12-28T23:58:00Z");
    let revised = plan.to_string();
    feeds.index = &revised;
    let now = NOW + 1200;
    block_on(async {
        let (a, b) = futures::join!(
            poll(&db, &feeds, Source::Index, now, true),
            poll(&db, &feeds, Source::Index, now, true)
        );
        a.unwrap();
        b.unwrap();
    });
    let queued = db.outbox().len();
    tick(&db, &feeds, now);
    assert_eq!(
        (
            queued,
            feeds.posts.borrow().len(),
            get(&db, "/v1/current", now).1["events"].clone(),
            get(&db, "/v1/events", now).1["events"].clone(),
        ),
        (1, 1, history.clone(), history),
        "(outbox rows, sends, current, history)"
    );
}

#[test]
fn index_alert_deduplicates_all_codex_scopes() {
    let plan = index_promise().to_string();
    let mut duplicates = Vec::new();
    for scope in [
        "weekly",
        "session",
        "free",
        "pro",
        "plus",
        "team",
        "max",
        "enterprise",
        "api",
        "paid",
    ] {
        let codex = WEEKLY_INDEX_PROMISE.replace("weekly", scope);
        for first in [Source::Index, Source::Codex] {
            let db = Sqlite::new();
            let mut feeds = Fixtures::default();
            tick(&db, &feeds, NOW);
            feeds.index = &plan;
            feeds.codex = &codex;
            let now = NOW + 300;
            block_on(poll(&db, &feeds, first, now, true)).unwrap();
            let second = if first == Source::Index {
                Source::Codex
            } else {
                Source::Index
            };
            block_on(poll(&db, &feeds, second, now, true)).unwrap();
            let queued = db.outbox().len();
            tick(&db, &feeds, now);
            let sent = feeds.posts.borrow().len();
            let current = get(&db, "/v1/current", now).1;
            assert_eq!(current["events"].as_array().unwrap().len(), 2);
            if (queued, sent) != (1, 1) {
                duplicates.push((scope, first, queued, sent));
            }
        }
    }
    assert!(
        duplicates.is_empty(),
        "(scope, first, queued, sent): {duplicates:?}"
    );
}

#[test]
fn index_alert_shared_delivery_after_withdrawal() {
    let plan = index_promise().to_string();
    let mut counts = Vec::new();
    for first in [None, Some(Source::Index), Some(Source::Codex)] {
        let db = Sqlite::new();
        let mut feeds = Fixtures::default();
        tick(&db, &feeds, NOW);
        feeds.index = &plan;
        feeds.response = 429;
        tick(&db, &feeds, NOW + 300);
        let original = db.outbox();
        assert_eq!(original.len(), 1);
        assert!(original[0]["outcome"].is_null());

        feeds.index = INDEX;
        feeds.response = 204;
        let mut now = NOW + 600;
        if first.is_none() {
            tick(&db, &feeds, now);
            now += 300;
        }
        feeds.codex = WEEKLY_INDEX_PROMISE;
        if let Some(source) = first {
            block_on(poll(&db, &feeds, source, now, true)).unwrap();
        }
        tick(&db, &feeds, now);
        let current = get(&db, "/v1/current", now).1;
        assert_eq!(current["events"].as_array().unwrap().len(), 1);
        assert_eq!(current["events"][0]["scope"], "weekly");
        let unchanged = db.outbox() == original;
        let early_attempts = feeds.posts.borrow().len();

        tick(&db, &feeds, NOW + 1200);
        let posts = feeds.posts.borrow();
        let retry = posts.last().unwrap();
        assert_eq!(posts[0].id, retry.id);
        assert_eq!(posts[0].body, retry.body);
        let delivered = db
            .outbox()
            .iter()
            .filter(|row| row["outcome"] == "delivered")
            .count();
        counts.push((unchanged, early_attempts, posts.len(), delivered));
    }
    assert_eq!(
        counts,
        [(true, 1, 2, 1); 3],
        "(original queue, early attempts, total attempts, deliveries)"
    );
}

#[test]
fn index_alert_shared_delivery_from_weekly_covers_session() {
    let db = Sqlite::new();
    let plan = index_promise().to_string();
    let mut feeds = Fixtures::default();
    tick(&db, &feeds, NOW);
    feeds.codex = WEEKLY_INDEX_PROMISE;
    tick(&db, &feeds, NOW + 300);
    let original = db.outbox();
    assert_eq!(original.len(), 1);
    assert_eq!(original[0]["outcome"], "delivered");

    feeds.index = &plan;
    tick(&db, &feeds, NOW + 600);
    assert_eq!(db.outbox(), original);
    let mut snapshot: Value = serde_json::from_str(WEEKLY_INDEX_PROMISE).unwrap();
    let mut session = snapshot["events"][0].clone();
    session["id"] = json!("session");
    session["scope"] = json!("session");
    snapshot["events"].as_array_mut().unwrap().push(session);
    let snapshot = snapshot.to_string();
    feeds.codex = &snapshot;
    tick(&db, &feeds, NOW + 900);
    let current = get(&db, "/v1/current", NOW + 900).1;
    assert_eq!(current["events"].as_array().unwrap().len(), 3);
    assert_eq!(feeds.posts.borrow().len(), 1);
    assert_eq!(db.outbox(), original);
}

#[test]
fn index_alert_retries_after_withdrawal_with_cross_scope_support() {
    let db = Sqlite::new();
    let plan = index_promise().to_string();
    let mut feeds = Fixtures::default();
    tick(&db, &feeds, NOW);
    feeds.index = &plan;
    feeds.response = 429;
    tick(&db, &feeds, NOW + 300);
    assert_eq!(feeds.posts.borrow().len(), 1);
    assert!(db.outbox()[0]["outcome"].is_null());

    feeds.codex = WEEKLY_INDEX_PROMISE;
    tick(&db, &feeds, NOW + 600);
    feeds.index = INDEX;
    feeds.response = 204;
    tick(&db, &feeds, NOW + 900);
    let current = get(&db, "/v1/current", NOW + 900).1;
    assert_eq!(current["events"].as_array().unwrap().len(), 1);
    assert_eq!(current["events"][0]["scope"], "weekly");
    assert_eq!(db.outbox().len(), 1);
    assert!(db.outbox()[0]["outcome"].is_null());
    assert_eq!(feeds.posts.borrow().len(), 1);

    tick(&db, &feeds, NOW + 1200);
    let posts = feeds.posts.borrow();
    let outbox = db.outbox();
    assert_eq!(
        (posts.len(), outbox.len(), &outbox[0]["outcome"]),
        (2, 1, &json!("delivered"))
    );
    assert_eq!(posts[0].id, posts[1].id);
    assert_eq!(posts[0].body, posts[1].body);
}

#[test]
fn index_alert_after_withdrawal_is_sent_once() {
    let plan = index_promise().to_string();
    let mut counts = Vec::new();
    for (index_first, codex_time) in [
        (false, "2026-12-28T23:55:00Z"),
        (true, "2026-12-28T23:55:00Z"),
        (false, "2026-12-29T00:00:00Z"),
    ] {
        let db = Sqlite::new();
        let codex = json!({"events": [{
            "id": "plan", "type": "announcement", "effective_at": codex_time,
            "url": "https://example.org/codex"
        }]})
        .to_string();
        let mut feeds = Fixtures::default();
        tick(&db, &feeds, NOW);
        assert!(feeds.posts.borrow().is_empty());
        if index_first {
            feeds.index = &plan;
        } else {
            feeds.codex = &codex;
        }
        tick(&db, &feeds, NOW + 300);
        feeds.index = &plan;
        feeds.codex = &codex;
        tick(&db, &feeds, NOW + 600);
        assert_eq!(feeds.posts.borrow().len(), 1);
        assert_eq!(db.outbox()[0]["outcome"], "delivered");
        let history = get(&db, "/v1/events", NOW + 600).1["events"].clone();
        assert_eq!(history.as_array().unwrap().len(), 1);

        feeds.index = INDEX;
        tick(&db, &feeds, NOW + 900);
        assert_eq!(get(&db, "/v1/current", NOW + 900).1["events"], history);
        feeds.index = &plan;
        let now = NOW + 1200;
        block_on(async {
            let (a, b) = futures::join!(
                poll(&db, &feeds, Source::Index, now, true),
                poll(&db, &feeds, Source::Index, now, true)
            );
            a.unwrap();
            b.unwrap();
        });
        let pending = db
            .outbox()
            .iter()
            .filter(|row| row["outcome"].is_null())
            .count();
        tick(&db, &feeds, now);
        let current = get(&db, "/v1/current", now).1;
        let restored = get(&db, "/v1/events", now).1;
        counts.push((
            index_first,
            codex_time,
            pending,
            db.outbox().len(),
            feeds.posts.borrow().len(),
            current["events"].as_array().unwrap().len(),
            restored["events"].as_array().unwrap().len(),
        ));
    }
    assert_eq!(
        counts,
        [
            (false, "2026-12-28T23:55:00Z", 0, 1, 1, 1, 1),
            (true, "2026-12-28T23:55:00Z", 0, 1, 1, 1, 1),
            (false, "2026-12-29T00:00:00Z", 0, 1, 1, 1, 1),
        ],
        "(Index first, Codex time, pending, outbox, posts, current, history)"
    );
}

#[test]
fn index_alert_for_a_shared_weekly_promise_is_sent_once() {
    let plan = index_promise().to_string();
    let mut counts = Vec::new();
    for first in [Some(Source::Index), Some(Source::Codex), None] {
        let db = Sqlite::new();
        let mut feeds = Fixtures::default();
        tick(&db, &feeds, NOW);
        assert!(db.outbox().is_empty());
        feeds.index = &plan;
        feeds.codex = WEEKLY_INDEX_PROMISE;
        if let Some(first) = first {
            block_on(poll(&db, &feeds, first, NOW + 300, true)).unwrap();
            assert_eq!(db.outbox().len(), 1);
        }
        let now = NOW + 300;
        block_on(async {
            let (a, b) = futures::join!(
                poll(&db, &feeds, Source::Codex, now, true),
                poll(&db, &feeds, Source::Index, now, true)
            );
            a.unwrap();
            b.unwrap();
        });
        let pending = db
            .outbox()
            .iter()
            .filter(|row| row["outcome"].is_null())
            .count();
        tick(&db, &feeds, now);
        let current = get(&db, "/v1/current", now).1;
        counts.push((
            first,
            pending,
            feeds.posts.borrow().len(),
            current["events"].as_array().unwrap().len(),
        ));
    }
    assert_eq!(
        counts,
        [
            (Some(Source::Index), 1, 1, 2),
            (Some(Source::Codex), 1, 1, 2),
            (None, 1, 1, 2)
        ],
        "(first source, pending, posts, current)"
    );
}

#[test]
fn index_alert_exact_match_reuses_pending_weekly_retry() {
    let db = Sqlite::new();
    let plan = index_promise().to_string();
    let revised = WEEKLY_INDEX_PROMISE.replace("2026-12-29", "2026-12-30");
    let mut feeds = Fixtures::default();
    tick(&db, &feeds, NOW);
    feeds.codex = WEEKLY_INDEX_PROMISE;
    feeds.response = 429;
    tick(&db, &feeds, NOW + 300);
    let original = db.outbox();
    assert_eq!(original.len(), 1);
    assert!(original[0]["outcome"].is_null());

    feeds.index = &plan;
    tick(&db, &feeds, NOW + 600);
    feeds.index = INDEX;
    tick(&db, &feeds, NOW + 900);
    assert_eq!(db.outbox(), original);

    feeds.codex = &revised;
    feeds.response = 204;
    let now = NOW + 1200;
    block_on(poll(&db, &feeds, Source::Codex, now, true)).unwrap();
    let pending = db.outbox();
    assert_eq!(pending.len(), 2);
    feeds.index = &plan;
    block_on(poll(&db, &feeds, Source::Index, now, true)).unwrap();
    let after_return = db.outbox();
    tick(&db, &feeds, now);

    let posts = feeds.posts.borrow();
    assert_eq!(posts.len(), 3);
    assert_eq!(after_return, pending);
    let retries: Vec<_> = posts.iter().filter(|post| post.id == posts[0].id).collect();
    assert_eq!(retries.len(), 2);
    assert_eq!(retries[0].body, retries[1].body);
    assert!(db.outbox().iter().all(|row| row["outcome"] == "delivered"));
}

#[test]
fn index_alert_exact_match_uses_linked_weekly_report_time() {
    let db = Sqlite::new();
    let plan = index_promise().to_string();
    let mut feeds = Fixtures::default();
    tick(&db, &feeds, NOW);
    feeds.tracker = "<rss><channel><item><title>Codex weekly reset scheduled</title><link>https://example.org/plan</link><guid>plan</guid><pubDate>2026-12-28T23:55:00Z</pubDate></item></channel></rss>";
    tick(&db, &feeds, NOW + 300);
    let original = db.outbox();
    assert_eq!(original.len(), 1);
    feeds.codex = WEEKLY_INDEX_PROMISE;
    tick(&db, &feeds, NOW + 600);
    assert_eq!(db.outbox(), original);
    feeds.index = &plan;
    tick(&db, &feeds, NOW + 900);
    assert_eq!(feeds.posts.borrow().len(), 1);
    assert_eq!(db.outbox(), original);
}

#[test]
fn index_alert_keeps_distinct_weekly_promises() {
    let plan = index_promise().to_string();
    for (time, post) in [
        ("2026-12-29T00:00:00Z", "https://example.org/other"),
        ("2026-12-29T00:05:00Z", "https://example.org/plan"),
    ] {
        let db = Sqlite::new();
        let codex = json!({"events": [{
            "id": "plan", "scope": "weekly", "type": "announcement",
            "effective_at": time, "url": post
        }]})
        .to_string();
        let mut feeds = Fixtures::default();
        tick(&db, &feeds, NOW);
        feeds.index = &plan;
        feeds.codex = &codex;
        tick(&db, &feeds, NOW + 300);
        let posts = feeds.posts.borrow();
        assert_eq!(posts.len(), 2, "{time} {post}");
        assert_ne!(posts[0].id, posts[1].id);
        assert_eq!(db.outbox().len(), 2);
    }
}

#[test]
fn index_alert_for_a_later_weekly_report_keeps_the_retry_key() {
    let plan = index_promise().to_string();
    for index_first in [true, false] {
        let db = Sqlite::new();
        let mut feeds = Fixtures::default();
        tick(&db, &feeds, NOW);
        if index_first {
            feeds.index = &plan;
        } else {
            feeds.codex = WEEKLY_INDEX_PROMISE;
        }
        feeds.response = 429;
        tick(&db, &feeds, NOW + 300);
        assert_eq!(feeds.posts.borrow().len(), 1);
        assert!(db.outbox()[0]["outcome"].is_null());

        feeds.index = &plan;
        feeds.codex = WEEKLY_INDEX_PROMISE;
        feeds.response = 204;
        tick(&db, &feeds, NOW + 600);
        assert_eq!(feeds.posts.borrow().len(), 1);
        assert_eq!(db.outbox().len(), 1);

        tick(&db, &feeds, NOW + 1200);
        let posts = feeds.posts.borrow();
        assert_eq!(posts.len(), 2);
        assert_eq!(posts[0].id, posts[1].id);
        assert_eq!(posts[0].body, posts[1].body);
        assert_eq!(db.outbox()[0]["outcome"], "delivered");
    }
}

#[test]
fn index_alert_on_cross_scope_reappearance_keeps_the_first_delivery() {
    let plan = index_promise().to_string();
    let mut counts = Vec::new();
    for first in [Source::Index, Source::Codex] {
        let db = Sqlite::new();
        let mut feeds = Fixtures::default();
        tick(&db, &feeds, NOW);
        feeds.index = &plan;
        feeds.codex = WEEKLY_INDEX_PROMISE;
        block_on(poll(&db, &feeds, first, NOW + 300, true)).unwrap();
        tick(&db, &feeds, NOW + 300);
        let original = db.outbox();
        assert_eq!(original.len(), 1);
        assert_eq!(original[0]["outcome"], "delivered");
        assert_eq!(feeds.posts.borrow().len(), 1);

        feeds.index = INDEX;
        tick(&db, &feeds, NOW + 600);
        let current = get(&db, "/v1/current", NOW + 600).1;
        assert_eq!(current["events"].as_array().unwrap().len(), 1);
        assert_eq!(current["events"][0]["scope"], "weekly");

        feeds.index = &plan;
        let now = NOW + 900;
        block_on(async {
            let (a, b) = futures::join!(
                poll(&db, &feeds, Source::Index, now, true),
                poll(&db, &feeds, Source::Index, now, true)
            );
            a.unwrap();
            b.unwrap();
        });
        let queued = db.outbox();
        let pending = queued.iter().filter(|row| row["outcome"].is_null()).count();
        tick(&db, &feeds, now);
        let current = get(&db, "/v1/current", now).1;
        assert_eq!(current["events"].as_array().unwrap().len(), 2);
        counts.push((
            first,
            pending,
            db.outbox().len(),
            feeds.posts.borrow().len(),
            db.outbox() == original,
        ));
    }
    assert_eq!(
        counts,
        [
            (Source::Index, 0, 1, 1, true),
            (Source::Codex, 0, 1, 1, true)
        ],
        "(first, pending after return, outbox rows, sends, original outbox)"
    );
}

#[test]
fn index_alert_retries_only_with_a_matching_live_cross_scope_post() {
    let plan = index_promise().to_string();
    let mut counts = Vec::new();
    for shared in [false, true] {
        let db = Sqlite::new();
        let mut feeds = Fixtures::default();
        tick(&db, &feeds, NOW);
        feeds.index = &plan;
        feeds.response = 429;
        tick(&db, &feeds, NOW + 300);
        let original = feeds.posts.borrow()[0].id.clone();
        feeds.codex = WEEKLY_INDEX_PROMISE;
        tick(&db, &feeds, NOW + 600);
        assert_eq!(db.outbox().len(), 1);
        assert_eq!(feeds.posts.borrow().len(), 1);

        let post = if shared { "plan" } else { "other" };
        let mut snapshot: Value = serde_json::from_str(WEEKLY_INDEX_PROMISE).unwrap();
        snapshot["events"].as_array_mut().unwrap().push(json!({
            "id": "second", "scope": "weekly", "type": "announcement",
            "effective_at": "2026-12-29T00:00:00Z", "url": format!("https://example.org/{post}")
        }));
        let codex = snapshot.to_string();
        feeds.codex = &codex;
        feeds.index = INDEX;
        tick(&db, &feeds, NOW + 900);
        assert_eq!(db.outbox().len(), 1);
        assert_eq!(feeds.posts.borrow().len(), 1);

        snapshot["events"][0]["effective_at"] = json!("2026-12-30T00:00:00Z");
        let revised = snapshot.to_string();
        feeds.codex = &revised;
        feeds.response = 204;
        tick(&db, &feeds, NOW + 1200);

        let posts = feeds.posts.borrow();
        let old_attempts = posts.iter().filter(|sent| sent.id == original).count();
        let outbox = db.outbox();
        let old = outbox
            .iter()
            .find(|row| row["event_id"] == original)
            .unwrap();
        let history = get(&db, "/v1/events", NOW + 1200).1;
        let old_scoped = history["events"]
            .as_array()
            .unwrap()
            .iter()
            .find(|event| {
                event["scope"] == "weekly" && event["effective_at"] == "2026-12-29T00:00:00Z"
            })
            .unwrap();
        assert!(
            old_scoped["evidence_urls"]
                .as_array()
                .unwrap()
                .contains(&json!("https://example.org/plan"))
        );
        counts.push((shared, posts.len(), old_attempts, old["outcome"].clone()));
    }
    assert_eq!(
        counts,
        [
            (false, 2, 1, json!("failed")),
            (true, 3, 2, json!("delivered"))
        ],
        "(matching post still active, total sends, original attempts, original outcome)"
    );
}

#[test]
fn index_alert_retry_survives_reappearance_when_weekly_promise_moves() {
    let db = Sqlite::new();
    let plan = index_promise().to_string();
    let mut feeds = Fixtures::default();
    tick(&db, &feeds, NOW);
    feeds.index = &plan;
    feeds.response = 429;
    tick(&db, &feeds, NOW + 300);
    let original = db.outbox();
    assert_eq!(original.len(), 1);
    assert!(original[0]["outcome"].is_null());
    assert_eq!(feeds.posts.borrow().len(), 1);

    feeds.index = INDEX;
    feeds.codex = WEEKLY_INDEX_PROMISE;
    tick(&db, &feeds, NOW + 600);
    feeds.index = &plan;
    tick(&db, &feeds, NOW + 900);
    assert_eq!(db.outbox(), original);
    let current = get(&db, "/v1/current", NOW + 900).1;
    let returned = current["events"]
        .as_array()
        .unwrap()
        .iter()
        .find(|event| event["scope"] == "all")
        .unwrap();
    assert_ne!(returned["id"], original[0]["event_id"]);

    let revised = WEEKLY_INDEX_PROMISE.replace("2026-12-29", "2026-12-30");
    feeds.codex = &revised;
    feeds.response = 204;
    tick(&db, &feeds, NOW + 1200);

    let posts = feeds.posts.borrow();
    let first = &posts[0];
    let attempts: Vec<_> = posts.iter().filter(|post| post.id == first.id).collect();
    let outbox = db.outbox();
    let delivery = outbox
        .iter()
        .find(|row| row["event_id"] == first.id)
        .unwrap();
    assert_eq!(
        (
            attempts.len(),
            posts.len(),
            outbox.len(),
            &delivery["outcome"]
        ),
        (2, 3, 2, &json!("delivered")),
        "(original attempts, total sends, outbox rows, original outcome)"
    );
    assert_eq!(attempts[1].body, first.body);
}

#[test]
fn index_alert_reappearance_deduplicates_a_later_session_report() {
    let plan = index_promise().to_string();
    let mut counts = Vec::new();
    for shared_post in [true, false] {
        let db = Sqlite::new();
        let mut feeds = Fixtures::default();
        tick(&db, &feeds, NOW);
        feeds.index = &plan;
        tick(&db, &feeds, NOW + 300);
        let original = db.outbox();
        assert_eq!(original.len(), 1);
        assert_eq!(original[0]["outcome"], "delivered");

        feeds.index = INDEX;
        feeds.codex = WEEKLY_INDEX_PROMISE;
        tick(&db, &feeds, NOW + 600);
        feeds.index = &plan;
        tick(&db, &feeds, NOW + 900);
        assert_eq!(db.outbox(), original);
        assert_eq!(feeds.posts.borrow().len(), 1);

        let post = if shared_post { "plan" } else { "other" };
        let mut snapshot: Value = serde_json::from_str(WEEKLY_INDEX_PROMISE).unwrap();
        snapshot["events"].as_array_mut().unwrap().push(json!({
            "id": "session", "scope": "session", "type": "announcement",
            "effective_at": "2026-12-29T00:00:00Z", "url": format!("https://example.org/{post}")
        }));
        let snapshot = snapshot.to_string();
        feeds.codex = &snapshot;
        tick(&db, &feeds, NOW + 1200);
        let current = get(&db, "/v1/current", NOW + 1200).1;
        assert_eq!(current["events"].as_array().unwrap().len(), 3);
        counts.push((shared_post, db.outbox().len(), feeds.posts.borrow().len()));
    }
    assert_eq!(
        counts,
        [(true, 1, 1), (false, 2, 2)],
        "(matching post, outbox rows, sends)"
    );
}

#[test]
fn index_alert_reuses_due_retry_when_weekly_promise_moves_before_reappearance() {
    let db = Sqlite::new();
    let plan = index_promise().to_string();
    let mut feeds = Fixtures::default();
    tick(&db, &feeds, NOW);
    feeds.index = &plan;
    feeds.response = 429;
    tick(&db, &feeds, NOW + 300);
    let original = db.outbox();
    assert_eq!(original.len(), 1);
    assert!(original[0]["outcome"].is_null());
    assert_eq!(feeds.posts.borrow().len(), 1);

    feeds.index = INDEX;
    feeds.codex = WEEKLY_INDEX_PROMISE;
    tick(&db, &feeds, NOW + 600);
    tick(&db, &feeds, NOW + 900);
    assert_eq!(db.outbox(), original);
    assert_eq!(feeds.posts.borrow().len(), 1);

    let revised = WEEKLY_INDEX_PROMISE.replace("2026-12-29", "2026-12-30");
    feeds.codex = &revised;
    feeds.index = &plan;
    feeds.response = 204;
    let now = NOW + 1200;
    block_on(poll(&db, &feeds, Source::Codex, now, true)).unwrap();
    let before_return = db.outbox();
    assert_eq!(before_return.len(), 2);
    block_on(poll(&db, &feeds, Source::Index, now, true)).unwrap();
    let after_return = db.outbox();
    tick(&db, &feeds, now);

    let posts = feeds.posts.borrow();
    let outbox = db.outbox();
    assert_eq!(
        (after_return.len(), outbox.len(), posts.len()),
        (2, 2, 3),
        "(queued after return, final outbox rows, total sends)"
    );
    assert_eq!(after_return, before_return);
    for row in &outbox {
        assert_eq!(row["outcome"], "delivered");
    }
    let attempts: Vec<_> = posts.iter().filter(|post| post.id == posts[0].id).collect();
    assert_eq!(attempts.len(), 2);
    assert_eq!(attempts[1].body, attempts[0].body);
}

#[test]
fn index_alert_reappearance_uses_report_time_for_a_later_session() {
    let plan = index_promise().to_string();
    let all = json!({"id": "all", "type": "announcement",
        "effective_at": "2026-12-28T23:55:00Z", "url": "https://example.org/plan"});
    let codex = json!({"events": [&all]}).to_string();
    let mut counts = Vec::new();
    for (time, post) in [
        ("2026-12-29T00:00:00Z", "plan"),
        ("2026-12-28T23:55:00Z", "plan"),
        ("2026-12-29T00:00:00Z", "other"),
    ] {
        let db = Sqlite::new();
        let mut feeds = Fixtures::default();
        tick(&db, &feeds, NOW);
        feeds.codex = &codex;
        tick(&db, &feeds, NOW + 300);
        let original = db.outbox();
        assert_eq!(original.len(), 1);
        assert_eq!(original[0]["outcome"], "delivered");

        feeds.index = &plan;
        tick(&db, &feeds, NOW + 600);
        feeds.index = INDEX;
        tick(&db, &feeds, NOW + 900);
        feeds.index = &plan;
        tick(&db, &feeds, NOW + 1200);
        assert_eq!(db.outbox(), original);
        assert_eq!(feeds.posts.borrow().len(), 1);
        let report = db
            .query::<Value>(json!([{
                "sql": "SELECT events.id, events.effective_at AS event_time,
                           reports.effective_at AS report_time FROM reports
                    JOIN events ON events.id=reports.event_id
                    WHERE reports.source='index' AND reports.active=1",
                "args": []
            }]))
            .unwrap();
        assert_eq!(report.len(), 1);
        assert_eq!(report[0]["id"], original[0]["event_id"]);
        assert_eq!(
            report[0]["event_time"].as_i64().unwrap() + 300,
            report[0]["report_time"]
        );

        let snapshot = json!({"events": [&all, {
            "id": "session", "scope": "session", "type": "announcement",
            "effective_at": time, "url": format!("https://example.org/{post}")
        }]})
        .to_string();
        feeds.codex = &snapshot;
        let now = NOW + 1500;
        block_on(poll(&db, &feeds, Source::Codex, now, true)).unwrap();
        let queued = db
            .outbox()
            .iter()
            .filter(|row| row["outcome"].is_null())
            .count();
        tick(&db, &feeds, now);
        let current = get(&db, "/v1/current", now).1;
        assert_eq!(current["events"].as_array().unwrap().len(), 2);
        counts.push((
            time,
            post,
            queued,
            db.outbox().len(),
            feeds.posts.borrow().len(),
        ));
    }
    assert_eq!(
        counts,
        [
            ("2026-12-29T00:00:00Z", "plan", 0, 1, 1),
            ("2026-12-28T23:55:00Z", "plan", 1, 2, 2),
            ("2026-12-29T00:00:00Z", "other", 1, 2, 2),
        ],
        "(session time, post, pending, outbox rows, total sends)"
    );
}

#[test]
fn index_alert_upgrade_recovers_post_when_index_joined_a_codex_event() {
    let db = Sqlite::open(true);
    let plan = index_promise().to_string();
    let codex = WEEKLY_INDEX_PROMISE.replace("weekly", "all");
    let mut feeds = Fixtures::default();
    for source in [Source::Index, Source::Codex] {
        block_on(poll(&db, &feeds, source, NOW, true)).unwrap();
    }
    feeds.codex = &codex;
    feeds.index = &plan;
    block_on(poll(&db, &feeds, Source::Codex, NOW + 300, true)).unwrap();
    block_on(poll(&db, &feeds, Source::Index, NOW + 300, true)).unwrap();
    let history = get(&db, "/v1/events", NOW + 300).1;
    assert_eq!(history["events"].as_array().unwrap().len(), 1);
    let event = &history["events"][0];
    assert_eq!(
        event["evidence_urls"],
        json!(["https://example.org/plan", "https://theresetcompany.ai"])
    );

    db.query::<Value>("upgrade_index_alerts").unwrap();
    let outbox = db
        .query::<Value>(json!([{
            "sql": "SELECT event_id, events.source, post_url FROM outbox JOIN events ON events.id=event_id",
            "args": []
        }]))
        .unwrap();
    assert_eq!(
        outbox,
        [
            json!({"event_id": event["id"], "source": "codex", "post_url": "https://example.org/plan"})
        ]
    );
    assert_eq!(get(&db, "/v1/events", NOW + 300).1, history);
}

#[test]
fn index_alert_upgrade_preserves_delivered_key_on_replay() {
    let db = Sqlite::open(true);
    let mut feeds = Fixtures::default();
    for source in [Source::Index, Source::Codex] {
        block_on(poll(&db, &feeds, source, NOW, true)).unwrap();
    }
    let plan = index_promise().to_string();
    feeds.index = &plan;
    feeds.codex = WEEKLY_INDEX_PROMISE;
    block_on(poll(&db, &feeds, Source::Index, NOW + 300, true)).unwrap();
    block_on(poll(&db, &feeds, Source::Codex, NOW + 300, false)).unwrap();
    let delivered = db
        .query::<Value>(json!([{
            "sql": "UPDATE outbox SET attempts=1, due_at=0, outcome='delivered' RETURNING event_id",
            "args": []
        }]))
        .unwrap();
    assert_eq!(delivered.len(), 1);
    let outbox = || {
        db.query::<Value>(json!([{
            "sql": "SELECT event_id, attempts, due_at, outcome FROM outbox ORDER BY event_id",
            "args": []
        }]))
        .unwrap()
    };
    let original = outbox();
    let before = get(&db, "/v1/events", NOW + 300);
    assert_eq!(before.1["events"].as_array().unwrap().len(), 2);

    db.query::<Value>("upgrade_index_alerts").unwrap();
    assert_eq!(get(&db, "/v1/events", NOW + 300), before);
    assert_eq!(outbox(), original);

    feeds.index = INDEX;
    tick(&db, &feeds, NOW + 600);
    feeds.index = &plan;
    tick(&db, &feeds, NOW + 900);
    assert_eq!(
        (outbox(), feeds.posts.borrow().len()),
        (original, 0),
        "(outbox after upgrade and replay, new sends)"
    );
}

fn index_tick(db: &Sqlite, list: &Value, now: i64) -> Value {
    tick(
        db,
        &Fixtures {
            index: &list.to_string(),
            ..Default::default()
        },
        now,
    );
    get(db, "/v1/current", now).1["events"].clone()
}

#[test]
fn index_promise_moves_earlier_with_a_new_post() {
    assert_eq!(
        Source::Index.url(),
        "https://theresetcompany.ai/api/v1/resets.json"
    );
    let db = Sqlite::new();
    let mut list = index_promise();
    let events = index_tick(&db, &list, NOW);
    assert_eq!(events.as_array().unwrap().len(), 1);
    let event = &events[0];
    assert_eq!(event["provider"], "codex");
    assert_eq!(event["scope"], "all");
    assert_eq!(event["kind"], "reset");
    assert_eq!(event["status"], "announced");
    assert_eq!(event["effective_at"], "2026-12-29T00:00:00Z");
    let urls = event["evidence_urls"].as_array().unwrap();
    assert_eq!(urls.len(), 2);
    assert!(urls.contains(&json!("https://example.org/plan")));
    assert!(urls.contains(&json!("https://theresetcompany.ai")));
    list["codex"]["next"] = json!("2026-12-28T23:55:00Z");
    list["codex"]["next_source"] = json!("https://example.org/earlier");
    let moved = index_tick(&db, &list, NOW + 300);
    assert_eq!(moved.as_array().unwrap().len(), 1);
    assert_eq!(moved[0]["effective_at"], list["codex"]["next"]);
    assert!(
        moved[0]["evidence_urls"]
            .as_array()
            .unwrap()
            .contains(&list["codex"]["next_source"])
    );
    assert_eq!(index_tick(&db, &list, NOW + 600), moved);
    let history = get(&db, "/v1/events", NOW + 600).1;
    assert_eq!(history["events"], json!([moved[0], event]));
}

#[test]
fn index_overdue_keeps_a_promise_until_none_or_estimate() {
    let db = Sqlite::new();
    let mut list = index_promise();
    list["codex"]["next"] = json!("2026-12-28T12:06:00Z");
    list["claude"] = list["codex"].clone();
    list["codex"] = json!({"status":"none"});
    let original = index_tick(&db, &list, NOW);
    assert_eq!(original[0]["provider"], "claude");
    list["claude"] = json!({"status":"overdue"});
    assert_eq!(index_tick(&db, &list, NOW + 300), original);
    assert_eq!(get(&db, "/health", NOW + 300).0, 200);
    list["claude"] = json!({"status":"none"});
    assert_eq!(index_tick(&db, &list, NOW + 600), json!([]));
    assert_eq!(get(&db, "/v1/events", NOW + 600).1["events"], original);
    let new = index_tick(&db, &index_promise(), NOW + 900);
    assert_eq!(new[0]["provider"], "codex");
    let quiet = serde_json::from_str(INDEX).unwrap();
    assert_eq!(index_tick(&db, &quiet, NOW + 1200), json!([]));
    assert_eq!(
        get(&db, "/v1/events", NOW + 1200).1["events"],
        json!([new[0], original[0]])
    );
}

#[test]
fn index_promise_ends_when_the_team_takes_its_time_back() {
    let db = Sqlite::new();
    let mut list = index_promise();
    let promised = index_tick(&db, &list, NOW);
    assert_eq!(promised.as_array().unwrap().len(), 1);
    list["codex"]["next"] = json!(null);
    assert_eq!(index_tick(&db, &list, NOW + 300), json!([]));
    assert_eq!(get(&db, "/v1/events", NOW + 300).1["events"], promised);
    assert_eq!(get(&db, "/health", NOW + 300).0, 200);
    let renewed = index_tick(&db, &index_promise(), NOW + 600);
    assert_eq!(renewed[0]["effective_at"], promised[0]["effective_at"]);
    assert_ne!(renewed[0]["id"], promised[0]["id"]);
}

#[test]
fn index_day_only_withdraws_the_time_and_keeps_history() {
    let db = Sqlite::new();
    let mut list = index_promise();
    let plan = list.to_string();
    list["codex"]["next"] = json!("2026-12-28");
    let day = list.to_string();
    let mut feeds = Fixtures {
        index: &plan,
        ..Default::default()
    };
    tick(&db, &feeds, NOW);
    let promised = get(&db, "/v1/current", NOW).1["events"].clone();
    assert_eq!(promised.as_array().unwrap().len(), 1);
    for (step, body, health, tagged) in [
        (1, day.as_str(), 200, true),
        (2, &day, 200, true),
        (3, "outage", 503, true),
        (4, &day, 200, false),
        (5, "unchanged", 200, true),
    ] {
        feeds.index = body;
        let now = NOW + step * 300;
        tick(&db, &feeds, now);
        assert_eq!(get(&db, "/v1/current", now).1["events"], json!([]));
        assert_eq!(get(&db, "/v1/events", now).1["events"], promised);
        assert_eq!(get(&db, "/health", now).0, health);
        assert_eq!(
            feeds.index_tags.borrow()[step as usize].as_deref(),
            tagged.then_some(r#""v1""#)
        );
        assert!(feeds.posts.borrow().is_empty());
    }
}

#[test]
fn index_day_only_leaves_an_independent_codex_announcement_active() {
    let db = Sqlite::new();
    let mut list = index_promise();
    let plan = list.to_string();
    let mut feeds = Fixtures {
        codex: r#"{"events":[{"id":"a","type":"announcement","effective_at":"2026-12-28T18:00:00Z","url":"https://example.org/other"}]}"#,
        index: &plan,
        ..Default::default()
    };
    tick(&db, &feeds, NOW);
    let history = get(&db, "/v1/events", NOW).1["events"].clone();
    assert_eq!(history.as_array().unwrap().len(), 2);

    list["codex"]["next"] = json!("2026-02-29");
    let invalid = list.to_string();
    list["codex"]["next"] = json!("2026-12-28");
    let day = list.to_string();
    for (step, body, health, expected) in [
        (1, &invalid, 503, "2026-12-29T00:00:00Z"),
        (2, &day, 200, "2026-12-28T18:00:00Z"),
    ] {
        feeds.index = body;
        let now = NOW + step * 300;
        tick(&db, &feeds, now);
        assert_eq!(get(&db, "/health", now).0, health);
        let current = get(&db, "/v1/current", now).1;
        assert_eq!(current["events"].as_array().unwrap().len(), 1);
        assert_eq!(current["events"][0]["effective_at"], expected);
        assert_eq!(get(&db, "/v1/events", now).1["events"], history);
    }
    assert_eq!(feeds.index_tags.borrow()[2], None);
    assert!(feeds.posts.borrow().is_empty());
}

#[test]
fn index_broken_block_preserves_only_that_providers_promise() {
    let db = Sqlite::new();
    let mut list = index_promise();
    list["claude"] = list["codex"].clone();
    let first = index_tick(&db, &list, NOW);
    assert_eq!(first.as_array().unwrap().len(), 2);
    let codex = first
        .as_array()
        .unwrap()
        .iter()
        .find(|e| e["provider"] == "codex")
        .unwrap();
    list["antigravity"] = list["codex"].clone();
    list["claude"] = json!({"status":"estimate"});
    list["codex"]["next"] = json!("broken");
    let events = index_tick(&db, &list, NOW + 300);
    assert_eq!(events.as_array().unwrap().len(), 2);
    assert_eq!(events[0]["provider"], "antigravity");
    assert_eq!(&events[1], codex);
    let (status, health) = get(&db, "/health", NOW + 300);
    assert_eq!(status, 503);
    let index = health["sources"]
        .as_array()
        .unwrap()
        .iter()
        .find(|s| s["name"] == "index")
        .unwrap();
    assert_eq!(index["succeeded_at"], NOW + 300);
    assert_eq!(index["failed_at"], NOW + 300);
}

#[test]
fn index_merges_another_sources_promise_within_ten_minutes() {
    let db = Sqlite::new();
    let plan = index_promise().to_string();
    let feeds = Fixtures {
        codex: r#"{"events":[{"id":"a","type":"announcement","effective_at":"2026-12-28T23:50:00Z","url":"https://example.org/other"}]}"#,
        index: &plan,
        ..Default::default()
    };
    tick(&db, &feeds, NOW);
    let history = get(&db, "/v1/events", NOW).1;
    assert_eq!(history["events"].as_array().unwrap().len(), 1);
    let urls = history["events"][0]["evidence_urls"].as_array().unwrap();
    assert!(urls.contains(&json!("https://example.org/other")));
    assert!(urls.contains(&json!("https://example.org/plan")));
    assert!(urls.contains(&json!("https://theresetcompany.ai")));
}

#[test]
fn index_conditional_requests_keep_data_and_drop_etags_after_failures() {
    let db = Sqlite::new();
    let plan = index_promise().to_string();
    let mut feeds = Fixtures {
        index: &plan,
        ..Default::default()
    };
    tick(&db, &feeds, NOW);
    let first = get(&db, "/v1/current", NOW).1["events"].clone();
    assert_eq!(first.as_array().unwrap().len(), 1);
    assert_eq!(*feeds.index_tags.borrow(), [None]);
    for (step, body, status, tag) in [
        (1, "unchanged", 200, true),
        (2, "outage", 503, true),
        (3, &plan[..], 200, false),
        (4, "{", 503, true),
        (5, &plan[..], 200, false),
        (6, "limit", 503, true),
        (9, &plan[..], 200, false),
    ] {
        feeds.index = body;
        let now = NOW + step * 300;
        tick(&db, &feeds, now);
        assert_eq!(get(&db, "/health", now).0, status);
        assert_eq!(get(&db, "/v1/current", now).1["events"], first);
        assert_eq!(
            feeds.index_tags.borrow().last().unwrap().as_deref(),
            tag.then_some(r#""v1""#)
        );
        if body == "limit" {
            let count = feeds.index_tags.borrow().len();
            tick(&db, &feeds, now + 600);
            assert_eq!(feeds.index_tags.borrow().len(), count);
        }
    }
}

#[test]
fn index_honors_bounded_poll_intervals() {
    let db = Sqlite::new();
    let mut now = NOW + 17;
    let mut list = index_promise();
    for (delay, expected) in [(60, 300), (900, 900), (7200, 3600)] {
        list["check_again_after"] = json!(delay);
        let body = list.to_string();
        let feeds = Fixtures {
            index: &body,
            ..Default::default()
        };
        tick(&db, &feeds, now);
        assert_eq!(feeds.index_tags.borrow().len(), 1);
        now += expected;
        tick(&db, &feeds, now - 1);
        assert_eq!(feeds.index_tags.borrow().len(), 1);
    }
    let mut feeds = Fixtures {
        index: "outage",
        ..Default::default()
    };
    tick(&db, &feeds, now);
    assert_eq!(feeds.index_tags.borrow().len(), 1);
    feeds.index = INDEX;
    tick(&db, &feeds, now + 300);
    assert_eq!(feeds.index_tags.borrow().len(), 2);
}

#[test]
fn index_health_stays_fresh_for_a_day_then_detects_a_missed_poll() {
    let db = Sqlite::new();
    let mut list = index_promise();
    list["check_again_after"] = json!(3600);
    let body = list.to_string();
    let mut feeds = Fixtures {
        index: &body,
        ..Default::default()
    };
    for elapsed in (0..=86400).step_by(300) {
        let now = NOW + elapsed;
        tick(&db, &feeds, now);
        assert_eq!(get(&db, "/health", now).0, 200, "elapsed {elapsed}");
        feeds.index = "unchanged";
    }
    assert_eq!(feeds.index_tags.borrow().len(), 25);
    let missed = NOW + 86400 + 4200;
    for source in Source::ALL {
        if source != Source::Index {
            block_on(poll(&db, &feeds, source, missed, false)).unwrap();
        }
    }
    let (status, health) = get(&db, "/health", missed);
    assert_eq!(status, 503);
    for source in health["sources"].as_array().unwrap() {
        assert_eq!(source["stale"], source["name"] == "index");
    }
}

#[test]
fn index_health_stays_fresh_when_ticks_come_unevenly() {
    for interval in [300, 900, 1000, 3600] {
        let db = Sqlite::new();
        let mut list = index_promise();
        list["check_again_after"] = json!(interval);
        let body = list.to_string();
        let feeds = Fixtures {
            index: &body,
            ..Default::default()
        };
        for step in 0..100 {
            let now = NOW + step * 300 + step * 37 % 60;
            if step > 0 {
                let status = get(&db, "/health", now - 1).0;
                assert_eq!(status, 200, "interval {interval}, step {step}");
            }
            tick(&db, &feeds, now);
        }
    }
}

#[test]
fn readme_explains_how_to_find_an_index_promise() {
    let readme = include_str!("../../README.md");
    assert!(readme.contains(&format!("| `index` | {} |", Source::Index.url())));
    assert!(readme.contains("[Data from The Reset Index](https://theresetcompany.ai)"));
    assert!(readme.split("\n\n").any(|paragraph| {
        [
            "/v1/current",
            "`reset`",
            "`announced`",
            "`effective_at`",
            "future",
        ]
        .iter()
        .all(|term| paragraph.contains(term))
    }));
}
