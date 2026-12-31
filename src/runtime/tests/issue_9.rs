use super::*;
use std::path::PathBuf;

struct StoreFile(PathBuf);

impl StoreFile {
    fn new(case: &str, codex_first: bool, upgrade: bool) -> Self {
        Self(std::env::temp_dir().join(format!(
            "reset-radar-{}-{case}-{codex_first}-{upgrade}.sqlite",
            std::process::id()
        )))
    }

    fn open(&self, published_only: bool) -> Sqlite {
        let path = self.0.to_str().unwrap();
        if published_only {
            Sqlite::spawn(&[path, "2"])
        } else {
            Sqlite::spawn(&[path])
        }
    }
}

impl Drop for StoreFile {
    fn drop(&mut self) {
        std::fs::remove_file(&self.0).unwrap();
    }
}

fn outbox(db: &Sqlite) -> Vec<Value> {
    db.execute(json!([{
        "sql": "SELECT event_id, outcome, attempts FROM outbox ORDER BY event_id",
        "args": []
    }]))
    .unwrap()
}

fn run_case(
    codex_first: bool,
    upgrade: bool,
    different_scope: bool,
) -> (usize, usize, usize, usize, usize, usize) {
    let case = if different_scope {
        "scope"
    } else {
        "withdrawal"
    };
    let file = StoreFile::new(case, codex_first, upgrade);
    let db = file.open(upgrade);
    let index = index_promise().to_string();
    let codex_scope = if different_scope { "weekly" } else { "all" };
    let codex_time = if different_scope {
        "2026-12-29T00:00:00Z"
    } else {
        "2026-12-28T23:55:00Z"
    };
    let plan = json!({
        "id":"plan", "type":"announcement", "scope":codex_scope,
        "effective_at":codex_time, "url":"https://example.org/codex"
    });
    let codex = json!({"events":[plan]}).to_string();
    let with_control = json!({"events":[plan, {
        "id":"control", "type":"announcement", "scope":codex_scope,
        "effective_at":"2026-12-29T00:30:00Z"
    }]})
    .to_string();
    let mut feeds = Fixtures::default();
    tick(&db, &feeds, NOW);
    assert!(outbox(&db).is_empty());

    if codex_first {
        feeds.codex = &codex;
    } else {
        feeds.index = &index;
    }
    tick(&db, &feeds, NOW + 300);
    let original = feeds.posts.borrow()[0].id.clone();
    let delivery = json!({"event_id":original,"outcome":"delivered","attempts":1});
    assert_eq!(outbox(&db), std::slice::from_ref(&delivery));

    if !different_scope {
        feeds.codex = &codex;
        feeds.index = &index;
        tick(&db, &feeds, NOW + 600);
        assert_eq!(outbox(&db), std::slice::from_ref(&delivery));
        let current = get(&db, "/v1/current", NOW + 600).1;
        assert_eq!(current["events"][0]["id"], original);
        assert_eq!(
            current["events"][0]["effective_at"],
            if codex_first {
                codex_time
            } else {
                "2026-12-29T00:00:00Z"
            }
        );
        let urls = current["events"][0]["evidence_urls"].as_array().unwrap();
        assert!(urls.contains(&json!("https://example.org/codex")));
        assert!(urls.contains(&json!("https://example.org/plan")));
        feeds.index = INDEX;
        tick(&db, &feeds, NOW + 900);
        assert_eq!(
            get(&db, "/v1/current", NOW + 900).1["events"],
            current["events"]
        );
    }
    assert_eq!(feeds.posts.borrow().len(), 1);
    drop(db);

    // Reopen the same database in another process, applying any forward migration.
    let db = file.open(false);
    assert_eq!(outbox(&db), std::slice::from_ref(&delivery));
    let mut feeds = Fixtures {
        codex: &codex,
        index: &index,
        ..Default::default()
    };
    let now = NOW + 3600;
    let updated = if !different_scope || codex_first {
        Source::Index
    } else {
        Source::Codex
    };
    block_on(poll(&db, &feeds, updated, now, true)).unwrap();
    let pending = outbox(&db)
        .iter()
        .filter(|row| row["outcome"].is_null())
        .count();
    let history = get(&db, "/v1/events", now).1["events"]
        .as_array()
        .unwrap()
        .len();
    let response = get(&db, "/v1/current", now).1;
    let current = response["events"].as_array().unwrap();
    if current.len() == 1 && history == 1 {
        assert_eq!(current[0]["id"], original);
        assert_eq!(
            current[0]["scope"],
            if codex_first { codex_scope } else { "all" }
        );
        let urls = current[0]["evidence_urls"].as_array().unwrap();
        assert!(urls.contains(&json!("https://example.org/codex")));
        assert!(urls.contains(&json!("https://example.org/plan")));
    }
    tick(&db, &feeds, now);
    let repeated_posts = feeds.posts.borrow().len();

    feeds.codex = &with_control;
    feeds.claude = CLAUDE;
    for step in [300, 600, 900] {
        tick(&db, &feeds, now + step);
    }
    let posts = feeds.posts.borrow();
    assert!(posts.iter().any(|post| post.body.contains("00:30:00")));
    assert!(
        posts
            .iter()
            .any(|post| post.body.contains(r#""provider":"claude""#))
    );
    assert!(outbox(&db).contains(&delivery));
    let outbox = outbox(&db);
    assert!(
        outbox
            .iter()
            .all(|row| row["outcome"] == "delivered" && row["attempts"] == 1)
    );
    (
        pending,
        repeated_posts,
        history,
        current.len(),
        posts.len(),
        outbox.len(),
    )
}

fn check_cases(different_scope: bool) {
    let mut actual = Vec::new();
    for upgrade in [false, true] {
        for codex_first in [true, false] {
            actual.push((
                upgrade,
                codex_first,
                run_case(codex_first, upgrade, different_scope),
            ));
        }
    }
    let counts = (0, 0, 1, 1, 2, 3);
    assert_eq!(
        actual,
        [
            (false, true, counts),
            (false, false, counts),
            (true, true, counts),
            (true, false, counts),
        ],
        "counts are pending, duplicate sends, history, current, sends after restart, total outbox"
    );
}

#[test]
fn withdrawal_and_reappearance_keep_one_delivery() {
    check_cases(false);
}

#[test]
fn cross_feed_all_and_weekly_keep_one_delivery() {
    check_cases(true);
}

#[test]
fn overlapping_scope_polls_preserve_a_same_time_session_reset() {
    let index = index_promise().to_string();
    let codex = r#"{"events":[
        {"id":"weekly","type":"announcement","scope":"weekly","effective_at":"2026-12-28T23:55:00Z"},
        {"id":"session","type":"announcement","scope":"session","effective_at":"2026-12-29T00:00:00Z"}
    ]}"#;
    for order in [
        [Source::Codex, Source::Index],
        [Source::Index, Source::Codex],
    ] {
        let db = Sqlite::new();
        tick(&db, &Fixtures::default(), NOW);
        let feeds = Fixtures {
            codex,
            index: &index,
            ..Default::default()
        };
        let now = NOW + 300;
        for result in block_on(join_all(
            order.map(|source| poll(&db, &feeds, source, now, true)),
        )) {
            result.unwrap();
        }
        let pending = outbox(&db);
        assert_eq!(pending.len(), 2);
        assert!(pending.iter().all(|row| row["outcome"].is_null()));
        tick(&db, &feeds, now);
        tick(&db, &feeds, now + 300);
        let posts = feeds.posts.borrow();
        let mut scopes: Vec<Value> = posts
            .iter()
            .map(|post| serde_json::from_str::<Value>(&post.body).unwrap()["scope"].clone())
            .collect();
        let merged = if order[0] == Source::Codex {
            "weekly"
        } else {
            "all"
        };
        scopes.sort_by_key(Value::to_string);
        let mut expected = [json!(merged), json!("session")];
        expected.sort_by_key(Value::to_string);
        assert_eq!(scopes, expected);
    }
}

const MIDNIGHT: &str = "2026-12-29T00:00:00Z";

fn weekly(times: &[&str]) -> String {
    let events: Vec<_> = times
        .iter()
        .enumerate()
        .map(|(i, time)| {
            json!({"id":format!("plan-{i}"), "type":"announcement", "scope":"weekly",
               "effective_at":time, "url":format!("https://example.org/plan-{i}")})
        })
        .collect();
    json!({"events":events}).to_string()
}

fn delivery_counts(db: &Sqlite, feeds: &Fixtures<'_>, now: i64) -> [usize; 4] {
    let rows = outbox(db);
    assert!(rows.iter().all(|row| row["outcome"] == "delivered"));
    let count = |path| get(db, path, now).1["events"].as_array().unwrap().len();
    [
        feeds.posts.borrow().len(),
        rows.len(),
        count("/v1/events"),
        count("/v1/current"),
    ]
}

#[test]
fn index_cannot_join_distinct_weekly_times() {
    let immediate = distinct_times(204, 1);
    let retried = distinct_times(429, 2);
    // Fixture POSTs (including retries), delivered jobs, history and current.
    assert_eq!(
        (immediate, retried),
        (vec![[2; 4]; 4], vec![[4, 2, 2, 2]; 4])
    );
}

fn distinct_times(response: u16, attempts: usize) -> Vec<[usize; 4]> {
    let index = index_promise().to_string();
    let mut counts = Vec::new();
    for (a, b) in [
        (MIDNIGHT, "2026-12-29T00:05:00Z"),
        ("2026-12-28T23:51:00Z", "2026-12-29T00:09:00Z"),
    ] {
        for (first, second) in [(a, b), (b, a)] {
            // The parser sorts a snapshot by time. Use separate polls for arrival order.
            let one = weekly(&[first]);
            let both = weekly(&[first, second]);
            let file = StoreFile::new("distinct", false, false);
            let db = file.open(false);
            tick(&db, &Fixtures::default(), NOW);
            let mut feeds = Fixtures {
                index: &index,
                response,
                ..Default::default()
            };
            tick(&db, &feeds, NOW + 300);
            feeds.codex = &one;
            tick(&db, &feeds, NOW + 600);
            feeds.codex = &both;
            tick(&db, &feeds, NOW + 900);
            let initial = outbox(&db);
            for row in &initial {
                assert_eq!(row["outcome"].is_null(), response == 429);
            }
            drop(db);

            let db = file.open(false);
            feeds.response = 204;
            tick(&db, &feeds, NOW + 1800);
            tick(&db, &feeds, NOW + 2100);
            let delivered = outbox(&db);
            assert_eq!(initial.len(), delivered.len());
            for (before, after) in initial.iter().zip(delivered) {
                assert_eq!(before["event_id"], after["event_id"]);
                assert_eq!(after["attempts"], attempts);
                let posts = feeds.posts.borrow();
                let sends: Vec<_> = posts.iter().filter(|p| p.id == after["event_id"]).collect();
                assert_eq!(sends.len(), attempts);
                if response == 429 {
                    assert_eq!(sends[0].body, sends[1].body);
                }
            }
            counts.push(delivery_counts(&db, &feeds, NOW + 2100));
        }
    }
    counts
}

#[test]
fn weekly_reports_still_match_after_index_withdrawal() {
    let file = StoreFile::new("weekly", false, false);
    let db = file.open(false);
    tick(&db, &Fixtures::default(), NOW);
    let index = index_promise().to_string();
    let one = weekly(&[MIDNIGHT]);
    let both = weekly(&[MIDNIGHT, MIDNIGHT]);
    let mut feeds = Fixtures {
        index: &index,
        ..Default::default()
    };
    tick(&db, &feeds, NOW + 300);
    feeds.codex = &one;
    tick(&db, &feeds, NOW + 600);
    feeds.index = INDEX;
    tick(&db, &feeds, NOW + 900);
    let original = outbox(&db);
    drop(db);

    let db = file.open(false);
    feeds.codex = &both;
    tick(&db, &feeds, NOW + 1200);
    feeds.index = &index;
    tick(&db, &feeds, NOW + 1500);
    tick(&db, &feeds, NOW + 1800);
    assert_eq!(delivery_counts(&db, &feeds, NOW + 1800), [1; 4]);
    assert_eq!(outbox(&db), original);
    let current = get(&db, "/v1/current", NOW + 1800).1;
    assert_eq!(current["events"][0]["id"], original[0]["event_id"]);
    assert_eq!(
        current["events"][0]["evidence_urls"]
            .as_array()
            .unwrap()
            .len(),
        4
    );
}

#[test]
fn three_sources_agree_in_every_order() {
    use Source::{Codex, Index, Tracker};
    let index = index_promise().to_string();
    let codex = weekly(&[MIDNIGHT]);
    let tracker = format!(
        "<rss><channel><item><title>Codex weekly reset scheduled</title>\
         <link>https://example.org/tracker</link><guid>t</guid><pubDate>{MIDNIGHT}</pubDate>\
         </item></channel></rss>"
    );
    let mut counts = Vec::new();
    for order in [
        [Index, Codex, Tracker],
        [Index, Tracker, Codex],
        [Codex, Index, Tracker],
        [Codex, Tracker, Index],
        [Tracker, Index, Codex],
        [Tracker, Codex, Index],
    ] {
        let db = Sqlite::new();
        tick(&db, &Fixtures::default(), NOW);
        let feeds = Fixtures {
            index: &index,
            codex: &codex,
            tracker: &tracker,
            ..Default::default()
        };
        for source in order {
            block_on(poll(&db, &feeds, source, NOW + 300, true)).unwrap();
        }
        tick(&db, &feeds, NOW + 300);
        tick(&db, &feeds, NOW + 600);
        let current = get(&db, "/v1/current", NOW + 600).1;
        let evidence: usize = current["events"]
            .as_array()
            .unwrap()
            .iter()
            .map(|event| event["evidence_urls"].as_array().unwrap().len())
            .sum();
        assert_eq!(evidence, 4, "{order:?}");
        counts.push(delivery_counts(&db, &feeds, NOW + 600));
    }
    assert_eq!(counts, [[1; 4]; 6], "posts, delivered, history, current");
}

#[test]
fn weekly_match_includes_exactly_ten_minutes() {
    let index = index_promise().to_string();
    for (time, expected) in [("2026-12-29T00:10:00Z", 1), ("2026-12-29T00:10:01Z", 2)] {
        let codex = weekly(&[time]);
        for first in [Source::Index, Source::Codex] {
            let db = Sqlite::new();
            tick(&db, &Fixtures::default(), NOW);
            let feeds = Fixtures {
                index: &index,
                codex: &codex,
                ..Default::default()
            };
            block_on(poll(&db, &feeds, first, NOW + 300, true)).unwrap();
            tick(&db, &feeds, NOW + 300);
            tick(&db, &feeds, NOW + 600);
            assert_eq!(delivery_counts(&db, &feeds, NOW + 600), [expected; 4]);
        }
    }
}
