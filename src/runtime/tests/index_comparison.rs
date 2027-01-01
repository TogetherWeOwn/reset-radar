//! Synthetic shadow replay. Run with `cargo test --locked index_comparison -- --nocapture`.
use super::*;
use crate::{Event, Kind, Provider, Scope, Status};
use time::format_description::well_known::Rfc3339;

const COMPLETION: &str = "https://example.test/posts/completion";
const SCHEDULE: &str = "https://example.test/posts/schedule";
const INDEX_ONLY: &str = "https://example.test/posts/index-only";
const INDEX_ESTIMATE: &str = "https://example.test/posts/index-estimate";

fn rss(title: &str, post: &str, effective: &str) -> String {
    format!(
        "<rss><channel><item><title>{title}</title><link>{post}</link>\
         <pubDate>{effective}</pubDate></item></channel></rss>"
    )
}

// Each fixture outcome has an authoritative post, effective time and first
// availability, independent of when an adapter sees it.
struct Truth {
    provider: Provider,
    scope: Scope,
    status: Status,
    post: &'static str,
    effective: &'static str,
    available: i64,
}

const TRUTH: [Truth; 4] = [
    Truth {
        provider: Provider::Codex,
        scope: Scope::All,
        status: Status::Confirmed,
        post: COMPLETION,
        effective: "2026-12-28T12:00:00Z",
        available: NOW + 300,
    },
    Truth {
        provider: Provider::Claude,
        scope: Scope::All,
        status: Status::Announced,
        post: SCHEDULE,
        effective: "2026-12-28T16:00:00Z",
        available: NOW + 300,
    },
    Truth {
        provider: Provider::Claude,
        scope: Scope::All,
        status: Status::Announced,
        post: SCHEDULE,
        effective: "2026-12-28T17:00:00Z",
        available: NOW + 900,
    },
    Truth {
        provider: Provider::Antigravity,
        scope: Scope::All,
        status: Status::Announced,
        post: INDEX_ONLY,
        effective: "2026-12-29T00:00:00Z",
        available: NOW + 300,
    },
];

impl Truth {
    fn matches(&self, event: &Event) -> bool {
        event.kind == Kind::Reset
            && event.provider == self.provider
            && event.scope == self.scope
            && event.status == self.status
            && event.effective_at == OffsetDateTime::parse(self.effective, &Rfc3339).unwrap()
            && event.evidence_urls.iter().any(|url| url == self.post)
    }
}

#[test]
fn index_comparison_truth_rejects_wrong_scope() {
    let truth = &TRUTH[0];
    let mut event = Event {
        id: "synthetic-reset".into(),
        provider: truth.provider,
        scope: truth.scope,
        kind: Kind::Reset,
        status: truth.status,
        observed_at: OffsetDateTime::from_unix_timestamp(truth.available).unwrap(),
        effective_at: OffsetDateTime::parse(truth.effective, &Rfc3339).unwrap(),
        evidence_urls: vec![truth.post.into()],
    };
    assert!(truth.matches(&event));
    event.scope = Scope::Weekly;
    assert!(!truth.matches(&event), "the reset has the wrong scope");
}

#[derive(Debug, PartialEq, Eq)]
struct Comparison {
    // Seconds since first availability, or None for a missed case.
    completion_delay: Option<i64>,
    schedule_delay: Option<i64>,
    correction_delay: Option<i64>,
    index_only_delay: Option<i64>,
    alerts: usize,
    false_alerts: usize,
    duplicate_alerts: usize,
}

fn replay(include_index: bool) -> Comparison {
    let db = Sqlite::new();
    if !include_index {
        // A source without a checkpoint row cannot be claimed by the scheduler.
        db.query::<Value>(json!([{
            "sql": "DELETE FROM sources WHERE name = ?1",
            "args": [Source::Index],
        }]))
        .unwrap();
    }
    let mut feeds = Fixtures::default();
    tick(&db, &feeds, NOW);

    let codex = json!({
        "events": [{
            "id": "synthetic-reset", "type": "reset", "effective_at": TRUTH[0].effective,
            "url": "https://example.test/codex/reset"
        }],
        "signal": null,
        "radar_context": [{
            "id": "synthetic-context", "text": "I pressed the button",
            "at": "2026-12-28T12:02:00Z", "url": COMPLETION
        }]
    })
    .to_string();
    let tracker = rss("Codex reset confirmed", COMPLETION, TRUTH[0].effective);
    let initial = rss("Claude reset announced", SCHEDULE, TRUTH[1].effective);
    let correction = rss("Claude reset announced", SCHEDULE, TRUTH[2].effective);
    let false_report = rss(
        "MuseCode reset confirmed",
        "https://example.test/posts/incorrect",
        TRUTH[0].effective,
    );
    let mut index: Value = serde_json::from_str(INDEX).unwrap();
    index["codex"] = json!({
        "status": "estimate", "next": "2026-12-28T19:00:00Z", "next_source": INDEX_ESTIMATE,
        "last": {"at": TRUTH[0].effective, "source": COMPLETION}
    });
    index["claude"] = json!({
        "status": "announced", "next": TRUTH[1].effective, "next_source": SCHEDULE
    });
    index["antigravity"] = json!({
        "status": "announced", "next": TRUTH[3].effective, "next_source": INDEX_ONLY
    });
    let promised = index.to_string();
    index["claude"]["next"] = json!(TRUTH[2].effective);
    let revised = index.to_string();
    index["antigravity"]["next"] = json!("2026-12-29");
    let day_only = index.to_string();

    for (step, tracker, claude, musecode, index) in [
        (1, EMPTY_RSS, EMPTY_RSS, EMPTY_RSS, promised.as_str()),
        (2, &tracker, &initial, &false_report, "unchanged"),
        (3, &tracker, &initial, &false_report, &revised),
        (4, &tracker, &correction, &false_report, &day_only),
    ] {
        feeds.codex = &codex;
        feeds.tracker = tracker;
        feeds.claude = claude;
        feeds.musecode = musecode;
        if include_index {
            feeds.index = index;
        }
        let now = NOW + step * 300;
        tick(&db, &feeds, now);
        let (status, current) = get(&db, "/v1/current", now);
        assert_eq!(status, 200);
        let current: Vec<Event> = serde_json::from_value(current["events"].clone()).unwrap();
        assert_eq!(
            current
                .iter()
                .filter(|event| TRUTH[0].matches(event))
                .count(),
            1,
            "Codex context and reports citing the same post describe one completion"
        );
        assert_eq!(
            current
                .iter()
                .any(|event| event.provider == Provider::Antigravity),
            include_index && step < 4,
            "a 304 keeps the timed promise and a date-only update withdraws it"
        );
        let expected_schedule = match (include_index, step) {
            (false, 1) => None,
            (false, 2 | 3) | (true, 1 | 2) => Some(&TRUTH[1]),
            _ => Some(&TRUTH[2]),
        };
        let claude_schedule: Vec<_> = current
            .iter()
            .filter(|event| {
                event.provider == Provider::Claude
                    && event.kind == Kind::Reset
                    && event.status == Status::Announced
            })
            .collect();
        match (expected_schedule, claude_schedule.as_slice()) {
            (None, []) => {}
            (Some(truth), [event]) if truth.matches(event) => {}
            _ => panic!("unexpected current Claude schedule at step {step}: {claude_schedule:?}"),
        }
    }
    if include_index {
        assert_eq!(
            feeds.index_tags.borrow()[2].as_deref(),
            Some(r#""v1""#),
            "the 304 was requested with the previous ETag"
        );
    } else {
        assert_eq!(
            feeds.index_tags.borrow().len(),
            0,
            "the baseline must never request Index"
        );
    }

    let (_, history) = get(&db, "/v1/events", NOW + 1200);
    assert_eq!(history["next_cursor"], Value::Null);
    let events: Vec<Event> = serde_json::from_value(history["events"].clone()).unwrap();
    assert!(
        events
            .iter()
            .all(|event| event.evidence_urls.iter().all(|url| url != INDEX_ESTIMATE)),
        "an Index estimate must never be recorded in event history"
    );
    let delays = TRUTH.each_ref().map(|truth| {
        events
            .iter()
            .filter(|event| truth.matches(event))
            .map(|event| event.observed_at.unix_timestamp() - truth.available)
            .min()
    });
    if include_index {
        let timed = events.iter().find(|event| TRUTH[3].matches(event)).unwrap();
        assert!(
            timed
                .evidence_urls
                .iter()
                .any(|url| url == "https://theresetcompany.ai")
        );
    }
    let posts = feeds.posts.borrow();
    let mut false_alerts = 0;
    let mut notified = [0; TRUTH.len()];
    for post in posts.iter() {
        let event = events.iter().find(|event| event.id == post.id).unwrap();
        assert!(
            event.evidence_urls.iter().all(|url| url != INDEX_ESTIMATE),
            "an Index estimate must never trigger an alert"
        );
        match TRUTH.iter().position(|truth| truth.matches(event)) {
            Some(case) => notified[case] += 1,
            None => false_alerts += 1,
        }
    }
    let [
        completion_delay,
        schedule_delay,
        correction_delay,
        index_only_delay,
    ] = delays;
    Comparison {
        completion_delay,
        schedule_delay,
        correction_delay,
        index_only_delay,
        alerts: posts.len(),
        false_alerts,
        duplicate_alerts: notified
            .into_iter()
            .map(|count: usize| count.saturating_sub(1))
            .sum(),
    }
}

#[test]
fn index_comparison_replays_coverage_delays_corrections_and_alerts() {
    let baseline = replay(false);
    assert_eq!(
        baseline,
        Comparison {
            completion_delay: Some(0),
            schedule_delay: Some(300),
            correction_delay: Some(300),
            index_only_delay: None,
            alerts: 4,
            false_alerts: 1,
            duplicate_alerts: 0,
        }
    );
    let with_index = replay(true);
    println!("Existing feeds: {baseline:?}\nWith Index: {with_index:?}");
    assert_eq!(
        with_index,
        Comparison {
            completion_delay: Some(0),
            schedule_delay: Some(0),
            correction_delay: Some(0),
            index_only_delay: Some(0),
            alerts: 5,
            false_alerts: 1,
            duplicate_alerts: 0,
        }
    );
}
