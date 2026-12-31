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

const T1230: &str = "2026-12-29T12:30:00Z";
const T1235: &str = "2026-12-29T12:35:00Z";
const T1300: &str = "2026-12-29T13:00:00Z";

fn index_at(time: &str) -> String {
    let mut list = index_promise();
    list["codex"]["next"] = json!(time);
    list.to_string()
}

fn tracker_at(times: &[&str]) -> String {
    let mut rss = String::from("<rss><channel>");
    for (i, time) in times.iter().enumerate() {
        rss.push_str(&format!(
            "<item><title>Codex weekly reset scheduled</title>\
             <link>https://example.org/tracker-{i}</link><guid>t{i}</guid>\
             <pubDate>{time}</pubDate></item>"
        ));
    }
    rss + "</channel></rss>"
}

fn poll_and_count_pending(db: &Sqlite, feeds: &Fixtures<'_>, source: Source, now: i64) -> usize {
    block_on(poll(db, feeds, source, now, true)).unwrap();
    outbox(db).iter().filter(|r| r["outcome"].is_null()).count()
}

#[test]
fn supported_return_creates_one_correction_after_upgrade() {
    let index = index_at(T1230);
    let revised_index = index_at(T1300);
    let codex = weekly(&[T1230]);
    let revised_codex = weekly(&[T1300]);
    use Source::{Codex, Index};
    for (first, moving) in [
        (Index, Index),
        (Codex, Index),
        (Index, Codex),
        (Codex, Codex),
    ] {
        let file = StoreFile::new("return", moving == Source::Codex, true);
        let db = Sqlite::spawn(&[file.0.to_str().unwrap(), "3"]);
        tick(&db, &Fixtures::default(), NOW);
        let mut feeds = Fixtures {
            index: &index,
            codex: &codex,
            ..Default::default()
        };
        block_on(poll(&db, &feeds, first, NOW + 300, true)).unwrap();
        tick(&db, &feeds, NOW + 300);
        assert_eq!(delivery_counts(&db, &feeds, NOW + 300), [1; 4]);
        let original = outbox(&db);
        drop(db);

        let db = file.open(false);
        assert_eq!(outbox(&db), original);
        if moving == Source::Index {
            feeds.index = &revised_index;
        } else {
            feeds.codex = &revised_codex;
        }
        tick(&db, &feeds, NOW + 600);
        assert_eq!(delivery_counts(&db, &feeds, NOW + 600)[..3], [2; 3]);
        drop(db);

        let db = file.open(false);
        feeds.index = &index;
        feeds.codex = &codex;
        let now = NOW + 900;
        assert_eq!(poll_and_count_pending(&db, &feeds, moving, now), 1);
        let current = get(&db, "/v1/current", now).1;
        let event = &current["events"][0];
        let urls = event["evidence_urls"].as_array().unwrap();
        assert!(urls.contains(&json!("https://example.org/plan")));
        assert!(urls.contains(&json!("https://example.org/plan-0")));
        tick(&db, &feeds, now);
        tick(&db, &feeds, now + 300);
        assert_eq!(delivery_counts(&db, &feeds, now + 300), [3, 3, 3, 1]);
        let posts = feeds.posts.borrow();
        assert_ne!(posts[0].id, posts[2].id);
        assert_eq!(event["id"], posts[2].id);
        assert!(posts[2].body.contains(T1230));
    }
}

#[test]
fn nearby_weekly_revisions_keep_both_schedules_in_either_order() {
    let revised = ["2026-12-29T12:32:00Z", "2026-12-29T12:37:00Z"];
    let codex = weekly(&revised);
    let tracker = tracker_at(&revised);
    for first in [Source::Codex, Source::Tracker] {
        let db = Sqlite::new();
        tick(&db, &Fixtures::default(), NOW);
        let mut feeds = Fixtures {
            codex: &weekly(&[T1230, T1235]),
            tracker: &tracker_at(&[T1230, T1235]),
            ..Default::default()
        };
        block_on(poll(&db, &feeds, first, NOW + 300, true)).unwrap();
        tick(&db, &feeds, NOW + 300);
        assert_eq!(delivery_counts(&db, &feeds, NOW + 300), [2, 2, 2, 1]);

        feeds.codex = &codex;
        feeds.tracker = &tracker;
        let now = NOW + 600;
        assert_eq!(
            poll_and_count_pending(&db, &feeds, first, now),
            2,
            "{first:?}"
        );
        tick(&db, &feeds, now);
        tick(&db, &feeds, now + 300);
        assert_eq!(delivery_counts(&db, &feeds, now + 300), [4, 4, 4, 1]);
        let current = get(&db, "/v1/current", now + 300).1;
        assert_eq!(current["events"][0]["effective_at"], revised[1]);
        let history = get(&db, "/v1/events", now + 300).1;
        let posts = feeds.posts.borrow();
        for (i, time) in revised.iter().enumerate() {
            let event = &history["events"][1 - i];
            assert_eq!(event["effective_at"], *time);
            assert!(
                posts
                    .iter()
                    .any(|p| p.id == event["id"] && p.body.contains(time))
            );
            let urls = event["evidence_urls"].as_array().unwrap();
            assert!(urls.contains(&json!(format!("https://example.org/plan-{i}"))));
            assert!(urls.contains(&json!(format!("https://example.org/tracker-{i}"))));
            assert_eq!(urls.len(), 2);
        }
    }
}

#[test]
fn tracker_keeps_the_original_index_match_after_codex_moves() {
    let db = Sqlite::new();
    tick(&db, &Fixtures::default(), NOW);
    let index = index_at(T1230);
    let mut feeds = Fixtures {
        index: &index,
        ..Default::default()
    };
    tick(&db, &feeds, NOW + 300);
    let original = feeds.posts.borrow()[0].id.clone();
    let codex = weekly(&[T1235]);
    feeds.codex = &codex;
    let tracker = tracker_at(&[T1235]);
    feeds.tracker = &tracker;
    tick(&db, &feeds, NOW + 600);
    assert_eq!(delivery_counts(&db, &feeds, NOW + 600), [1; 4]);
    let moved = weekly(&[T1300]);
    feeds.codex = &moved;
    tick(&db, &feeds, NOW + 900);
    let delivered = outbox(&db);
    feeds.index = INDEX;
    tick(&db, &feeds, NOW + 1200);
    feeds.index = &index;
    assert_eq!(
        poll_and_count_pending(&db, &feeds, Source::Index, NOW + 1500),
        0
    );
    tick(&db, &feeds, NOW + 1500);
    tick(&db, &feeds, NOW + 1800);
    assert_eq!(delivery_counts(&db, &feeds, NOW + 1800), [2; 4]);
    assert_eq!(outbox(&db), delivered);
    let current = get(&db, "/v1/current", NOW + 1800).1;
    assert_eq!(current["events"][1]["id"], original);
    assert!(
        current["events"][1]["evidence_urls"]
            .as_array()
            .unwrap()
            .contains(&json!("https://example.org/tracker-0"))
    );
}

#[test]
fn exact_reassignment_carries_only_the_supporting_reports_links() {
    let db = Sqlite::new();
    tick(&db, &Fixtures::default(), NOW);
    let mut feeds = Fixtures {
        index: &index_at(T1230),
        ..Default::default()
    };
    tick(&db, &feeds, NOW + 300);
    let codex = weekly(&[T1235]);
    feeds.codex = &codex;
    tick(&db, &feeds, NOW + 600);
    let revised = index_at(T1235).replace("/plan", "/revised");
    feeds.index = &revised;
    let now = NOW + 900;
    block_on(poll(&db, &feeds, Source::Index, now, true)).unwrap();
    let history = get(&db, "/v1/events", now).1;
    let urls = history["events"][0]["evidence_urls"].as_array().unwrap();
    assert!(urls.contains(&json!("https://example.org/revised")));
    assert!(!urls.contains(&json!("https://example.org/plan")));
    assert!(
        urls.contains(&json!("https://example.org/plan-0")),
        "{urls:?}"
    );
    assert_eq!(
        history["events"][1]["evidence_urls"]
            .as_array()
            .unwrap()
            .len(),
        3
    );
}

const T1241: &str = "2026-12-29T12:41:00Z";

fn open_for_issue_14(file: &StoreFile, upgrade: bool) -> Sqlite {
    if upgrade {
        Sqlite::spawn(&[file.0.to_str().unwrap(), "4"])
    } else {
        file.open(false)
    }
}

fn withdraw_before_tracker<'a>(
    db: &Sqlite,
    codex_first: bool,
    index: &'a str,
    codex: &'a str,
    tracker: &'a str,
) -> Fixtures<'a> {
    let mut feeds = Fixtures::default();
    tick(db, &feeds, NOW);
    if codex_first {
        feeds.codex = codex;
    } else {
        feeds.index = index;
    }
    tick(db, &feeds, NOW + 300);
    assert_eq!(delivery_counts(db, &feeds, NOW + 300), [1; 4]);
    feeds.index = index;
    feeds.codex = codex;
    tick(db, &feeds, NOW + 600);
    feeds.index = INDEX;
    tick(db, &feeds, NOW + 900);
    feeds.tracker = tracker;
    tick(db, &feeds, NOW + 1200);
    assert_eq!(delivery_counts(db, &feeds, NOW + 1200), [1; 4]);
    feeds
}

fn active_sources(db: &Sqlite, id: &Value) -> Vec<String> {
    let rows: Vec<Value> = db
        .execute(json!([{
            "sql":"SELECT source FROM active_reports WHERE event_id=?1 ORDER BY source",
            "args":[id]
        }]))
        .unwrap();
    rows.into_iter()
        .map(|r| r["source"].as_str().unwrap().to_owned())
        .collect()
}

// #14. Tracker joins via Codex while the Index is absent. Its distance from
// the Index must not invalidate the original, still supported match.
#[test]
fn issue_14_repeated_index_returns_keep_the_supported_event() {
    let index = index_at(T1230);
    let codex = weekly(&[T1235]);
    let mut failures = Vec::new();
    for time in ["2026-12-29T12:40:00Z", "2026-12-29T12:40:01Z", T1241] {
        let tracker = tracker_at(&[time]);
        for upgrade in [false, true] {
            for codex_first in [false, true] {
                let file = StoreFile::new("supported", codex_first, upgrade);
                let db = open_for_issue_14(&file, upgrade);
                let mut feeds = withdraw_before_tracker(&db, codex_first, &index, &codex, &tracker);
                let original = outbox(&db);
                let history = get(&db, "/v1/events", NOW + 1200).1["events"].clone();
                assert_eq!(history[0]["id"], original[0]["event_id"]);
                assert_eq!(history[0]["evidence_urls"].as_array().unwrap().len(), 4);
                drop(db);

                let db = file.open(false);
                for now in [NOW + 1500, NOW + 2100, NOW + 2700] {
                    let id = &history[0]["id"];
                    assert_eq!(active_sources(&db, id), ["codex", "tracker"]);
                    feeds.index = &index;
                    let pending = poll_and_count_pending(&db, &feeds, Source::Index, now);
                    tick(&db, &feeds, now);
                    let counts = delivery_counts(&db, &feeds, now);
                    if pending != 0 || counts != [1; 4] {
                        failures.push((time, upgrade, codex_first, pending, counts));
                    } else {
                        assert_eq!(outbox(&db), original);
                        assert_eq!(get(&db, "/v1/current", now).1["events"], history);
                        assert_eq!(active_sources(&db, id), ["codex", "index", "tracker"]);
                    }
                    feeds.index = INDEX;
                    tick(&db, &feeds, now + 300);
                }
            }
        }
    }
    assert!(
        failures.is_empty(),
        "time, upgrade, Codex first, pending, [posts, delivered, history, current]: {failures:?}"
    );
}

#[test]
fn issue_14_changed_return_reassigns_exact_support_and_ignores_late_polls() {
    for upgrade in [false, true] {
        let file = StoreFile::new("changed-return", false, upgrade);
        let db = open_for_issue_14(&file, upgrade);
        let index = index_at(T1230);
        let codex = weekly(&[T1235]);
        let tracker = tracker_at(&[T1241]);
        let mut feeds = withdraw_before_tracker(&db, false, &index, &codex, &tracker);
        let original = get(&db, "/v1/events", NOW + 1200).1["events"][0].clone();
        drop(db);

        let db = file.open(false);
        let late = NOW + 1500;
        assert!(
            block_on(store::start_poll(&db, Source::Index, late))
                .unwrap()
                .is_some()
        );
        let revised = index_at(T1235).replace("/plan", "/revised");
        feeds.index = &revised;
        let now = late + 300;
        assert_eq!(poll_and_count_pending(&db, &feeds, Source::Index, now), 1);
        let old = feed::parse(
            Source::Index,
            &index,
            OffsetDateTime::from_unix_timestamp(late).unwrap(),
        )
        .unwrap();
        block_on(store::save(&db, Source::Index, late, old, None, true)).unwrap();
        tick(&db, &feeds, now);
        assert_eq!(delivery_counts(&db, &feeds, now), [2, 2, 2, 1]);
        let history = get(&db, "/v1/events", now).1;
        assert_eq!(history["events"][1], original);
        let correction = &history["events"][0];
        assert_eq!(correction["id"], feeds.posts.borrow()[1].id);
        assert_eq!(correction["effective_at"], T1235);
        assert_eq!(active_sources(&db, &original["id"]), ["tracker"]);
        assert_eq!(active_sources(&db, &correction["id"]), ["codex", "index"]);
        let urls = correction["evidence_urls"].as_array().unwrap();
        assert_eq!(urls.len(), 3);
        assert!(urls.contains(&json!("https://example.org/revised")));
        assert!(urls.contains(&json!("https://example.org/plan-0")));

        feeds.index = INDEX;
        tick(&db, &feeds, now + 300);
        feeds.index = &revised;
        tick(&db, &feeds, now + 600);
        assert_eq!(
            get(&db, "/v1/events", now + 600).1["events"],
            history["events"]
        );
        // Revising back to the original time is another correction.
        feeds.index = &index;
        tick(&db, &feeds, now + 900);
        assert_eq!(delivery_counts(&db, &feeds, now + 900), [3, 3, 3, 1]);
        assert_ne!(feeds.posts.borrow()[2].id, original["id"]);
    }
}

#[test]
fn issue_14_new_index_cannot_chain_through_weekly_or_merge_session() {
    for upgrade in [false, true] {
        let file = StoreFile::new("new-index", true, upgrade);
        let db = open_for_issue_14(&file, upgrade);
        tick(&db, &Fixtures::default(), NOW);
        let mut feeds = Fixtures {
            codex: &weekly(&[T1235]),
            tracker: &tracker_at(&[T1241]),
            ..Default::default()
        };
        tick(&db, &feeds, NOW + 300);
        assert_eq!(delivery_counts(&db, &feeds, NOW + 300), [1; 4]);
        drop(db);

        let db = file.open(false);
        let index = index_at(T1230);
        feeds.index = &index;
        assert_eq!(
            poll_and_count_pending(&db, &feeds, Source::Index, NOW + 600),
            1
        );
        let mut distinct: Value = serde_json::from_str(&weekly(&[T1235, T1230, T1300])).unwrap();
        distinct["events"][1]["scope"] = json!("session");
        let distinct = distinct.to_string();
        feeds.codex = &distinct;
        tick(&db, &feeds, NOW + 600);
        tick(&db, &feeds, NOW + 900);
        assert_eq!(delivery_counts(&db, &feeds, NOW + 900), [4, 4, 4, 3]);
        let posts = feeds.posts.borrow();
        assert!(
            posts
                .iter()
                .any(|p| p.body.contains(T1230) && p.body.contains("session"))
        );
        assert!(posts.iter().any(|p| p.body.contains(T1300)));
    }
}

#[test]
fn issue_14_upgrade_from_0002_keeps_separate_pending_retry() {
    let file = StoreFile::new("split-retry", false, true);
    let db = file.open(true);
    let mut feeds = Fixtures::default();
    tick(&db, &feeds, NOW);
    let index = index_at(T1230);
    feeds.index = &index;
    tick(&db, &feeds, NOW + 300);
    let codex = weekly(&[T1235]);
    feeds.codex = &codex;
    feeds.response = 429;
    tick(&db, &feeds, NOW + 600);
    let queue = |db: &Sqlite| -> Vec<Value> {
        db.execute(json!([{"sql":"SELECT * FROM outbox ORDER BY due_at", "args":[]}]))
            .unwrap()
    };
    let before = queue(&db);
    let history = get(&db, "/v1/events", NOW + 600).1["events"].clone();
    assert_eq!(history.as_array().unwrap().len(), 2);
    assert_eq!(
        before,
        [
            json!({"event_id":history[1]["id"], "attempts":1, "due_at":0, "outcome":"delivered"}),
            json!({"event_id":history[0]["id"], "attempts":1, "due_at":NOW+1500, "outcome":null})
        ]
    );
    drop(db);

    let db = file.open(false);
    assert_eq!(queue(&db), before);
    feeds.response = 204;
    tick(&db, &feeds, NOW + 900);
    assert_eq!(queue(&db), before);
    assert_eq!(feeds.posts.borrow().len(), 2);
    tick(&db, &feeds, NOW + 1500);
    tick(&db, &feeds, NOW + 1800);
    assert_eq!(delivery_counts(&db, &feeds, NOW + 1800), [3, 2, 2, 2]);
    assert_eq!(get(&db, "/v1/events", NOW + 1800).1["events"], history);
    let posts = feeds.posts.borrow();
    assert_eq!(posts[0].id, history[1]["id"]);
    assert_eq!(posts[1].id, history[0]["id"]);
    assert_eq!(posts[1].id, posts[2].id);
    assert_eq!(posts[2].timestamp, (NOW + 1500).to_string());
    assert_eq!(posts[1].body, posts[2].body);
    assert!(
        outbox(&db).contains(&json!({"event_id":posts[1].id, "attempts":2, "outcome":"delivered"}))
    );
}

fn open_before_correction(file: &StoreFile, upgrade: bool) -> Sqlite {
    if upgrade {
        Sqlite::spawn(&[file.0.to_str().unwrap(), "5"])
    } else {
        file.open(false)
    }
}

#[test]
fn issue_14_departure_after_a_date_only_return() {
    let [index, revised, day, later] = [T1230, T1235, "2026-12-29", T1300].map(index_at);
    let codex = weekly(&[T1230]);
    for upgrade in [false, true] {
        let file = StoreFile::new("departure", false, upgrade);
        let db = open_before_correction(&file, upgrade);
        let mut feeds = Fixtures::default();
        tick(&db, &feeds, NOW);
        feeds.index = &index;
        tick(&db, &feeds, NOW + 300);
        feeds.codex = &codex;
        tick(&db, &feeds, NOW + 600);
        feeds.index = &revised;
        tick(&db, &feeds, NOW + 900);
        feeds.index = &day;
        tick(&db, &feeds, NOW + 1200);
        feeds.index = &revised;
        tick(&db, &feeds, NOW + 1500);
        let history = get(&db, "/v1/events", NOW + 1500).1["events"].clone();
        let original = json!(feeds.posts.borrow()[0].id);
        let support = active_sources(&db, &original);
        let queue = outbox(&db);
        drop(db);

        let db = file.open(false);
        assert_eq!(outbox(&db), queue);
        assert_eq!(get(&db, "/v1/events", NOW + 1500).1["events"], history);
        assert_eq!(active_sources(&db, &original), support);
        feeds.index = &later;
        tick(&db, &feeds, NOW + 1800);
        assert_eq!(get(&db, "/health", NOW + 1800).0, 200);
        assert_eq!(active_sources(&db, &original), ["codex"]);
        assert!(feeds.posts.borrow().last().unwrap().body.contains(T1300));
        let departures: Vec<Value> = db
            .execute(json!([{
                "sql":"SELECT event_id FROM superseded_reports ORDER BY rowid", "args":[]
            }]))
            .unwrap();
        assert_eq!(departures[0]["event_id"], original);
        if upgrade {
            // 0005 already rejoined the departed event. Leaving it again must succeed.
            assert_eq!(support, ["codex", "index"]);
            assert_eq!(departures.len(), 1);
            assert_eq!(delivery_counts(&db, &feeds, NOW + 1800), [3, 3, 3, 1]);
        } else {
            assert_eq!(support, ["codex"]);
            assert_eq!(departures.len(), 2);
            assert_eq!(departures[1]["event_id"], history[0]["id"]);
            assert_eq!(history[0]["effective_at"], T1235);
            assert_ne!(history[0]["id"], history[1]["id"]);
            assert_eq!(delivery_counts(&db, &feeds, NOW + 1800), [4, 4, 4, 1]);
        }
    }
}

#[test]
fn issue_14_conflicting_scopes_keep_the_weekly_delivery() {
    use Source::{Codex, Index};
    let [index, revised, day, later] = [T1230, T1235, "2026-12-29", T1300].map(index_at);
    let tracker = tracker_at(&[T1235]);
    let event = |scope: &str| {
        json!({
            "id":scope, "type":"announcement", "scope":scope,
            "effective_at":T1235, "url":format!("https://example.org/{scope}")
        })
    };
    let all = json!({"events":[event("all")]}).to_string();
    let weekly = json!({"events":[event("weekly")]}).to_string();
    let both = json!({"events":[event("all"),event("weekly")]}).to_string();
    let weekly_job = |db: &Sqlite| -> Value {
        let rows: Vec<Value> = db
            .execute(json!([{
                "sql":"SELECT o.* FROM active_reports r JOIN outbox o USING(event_id)
                       WHERE r.source='codex' AND r.topic->>'$[1]'='weekly'",
                "args":[]
            }]))
            .unwrap();
        assert_eq!(rows.len(), 1);
        rows[0].clone()
    };
    for (first, tracker_first) in [
        (&all, false),
        (&weekly, false),
        (&all, true),
        (&weekly, true),
    ] {
        // After a pause, only the weekly job still has support. With a 503
        // both jobs were attempted before the pause and one retries after it.
        for (response, expected_posts, attempts) in
            [(Some(204), 4, 1), (None, 1, 1), (Some(503), 3, 2)]
        {
            let retry = response == Some(503);
            let file = StoreFile::new("scopes", tracker_first, retry);
            let db = open_before_correction(&file, retry);
            let mut feeds = Fixtures::default();
            tick(&db, &feeds, NOW);
            feeds.index = &index;
            assert_eq!(poll_and_count_pending(&db, &feeds, Index, NOW + 300), 1);
            feeds.codex = first;
            assert_eq!(poll_and_count_pending(&db, &feeds, Codex, NOW + 600), 1);
            feeds.codex = &both;
            assert_eq!(poll_and_count_pending(&db, &feeds, Codex, NOW + 900), 2);
            if let Some(status) = response {
                feeds.response = status;
                tick(&db, &feeds, NOW + 900);
            }
            let before = weekly_job(&db);
            let id = &before["event_id"];
            if retry {
                assert_eq!(before["due_at"], NOW + 1200);
            }
            drop(db);

            let db = file.open(false);
            assert_eq!(weekly_job(&db), before);
            for (step, body) in [
                (4, &revised),
                (5, &day),
                (6, &later),
                (7, &day),
                (8, &revised),
            ] {
                feeds.index = body;
                if tracker_first && step == 7 {
                    feeds.tracker = &tracker;
                }
                let now = NOW + 300 * step;
                if response == Some(204) {
                    tick(&db, &feeds, now);
                } else {
                    block_on(run(&db, &feeds, now, None)).unwrap();
                }
            }
            let after_return = weekly_job(&db);
            feeds.response = 204;
            feeds.tracker = &tracker;
            tick(&db, &feeds, NOW + 2700);
            tick(&db, &feeds, NOW + 3000);
            let posts = feeds.posts.borrow();
            let sends: Vec<_> = posts.iter().filter(|p| p.id == *id).collect();
            assert_eq!(
                posts.len(),
                expected_posts,
                "first={first}, tracker_first={tracker_first}, response={response:?}"
            );
            assert_eq!(after_return, before);
            assert_eq!(sends.len(), attempts);
            assert_eq!(sends[0].body, sends.last().unwrap().body);
            assert_eq!(
                weekly_job(&db),
                json!({"event_id":id,"outcome":"delivered","attempts":attempts,"due_at":0})
            );
            let history = get(&db, "/v1/events", NOW + 3000).1;
            assert_eq!(history["events"].as_array().unwrap().len(), 4);
            assert_eq!(active_sources(&db, id), ["codex", "tracker"]);
            let correction = &history["events"][0];
            assert_eq!(active_sources(&db, &correction["id"]), ["codex", "index"]);
            let urls = correction["evidence_urls"].as_array().unwrap();
            assert!(urls.contains(&json!("https://example.org/all")));
            assert!(!urls.contains(&json!("https://example.org/weekly")));
        }
    }
}

fn announcement_at_1235(id: &str, scope: &str, link: &str) -> Value {
    json!({"id":id, "type":"announcement", "scope":scope,
        "effective_at":T1235, "url":format!("https://example.org/{link}")})
}

#[test]
fn issue_14_return_with_both_scopes_preserves_notice_keys() {
    let [index, revised, day, later] = [T1230, T1235, "2026-12-29", T1300].map(index_at);
    let tracker = tracker_at(&[T1235]);
    let both = json!({"events":[
        announcement_at_1235("a", "all", "all"),
        announcement_at_1235("w", "weekly", "weekly")
    ]})
    .to_string();
    for version in [None, Some("5"), Some("6")] {
        for codex_first in [false, true] {
            let file = StoreFile::new("both", codex_first, version.is_some());
            let db = match version {
                Some(v) => Sqlite::spawn(&[file.0.to_str().unwrap(), v]),
                None => file.open(false),
            };
            let mut feeds = Fixtures::default();
            tick(&db, &feeds, NOW);
            if codex_first {
                feeds.codex = &both;
            } else {
                feeds.index = &index;
            }
            tick(&db, &feeds, NOW + 300);
            feeds.codex = &both;
            for (step, body) in [
                (2, &index),
                (3, &revised),
                (4, &day),
                (5, &later),
                (6, &day),
            ] {
                feeds.index = body;
                tick(&db, &feeds, NOW + 300 * step);
            }
            let before = get(&db, "/v1/events", NOW + 1800).1["events"].clone();
            let queue = outbox(&db);
            assert_eq!(delivery_counts(&db, &feeds, NOW + 1800), [3, 3, 3, 2]);
            let weekly = before
                .as_array()
                .unwrap()
                .iter()
                .find(|e| e["scope"] == "weekly")
                .unwrap();
            drop(db);

            let db = file.open(false);
            assert_eq!(outbox(&db), queue);
            assert_eq!(get(&db, "/v1/events", NOW + 1800).1["events"], before);
            feeds.index = &revised;
            let now = NOW + 2100;
            assert_eq!(
                poll_and_count_pending(&db, &feeds, Source::Index, now),
                1,
                "version={version:?}, codex_first={codex_first}"
            );
            tick(&db, &feeds, now);
            feeds.tracker = &tracker;
            tick(&db, &feeds, now + 300);
            assert_eq!(delivery_counts(&db, &feeds, now + 300), [4, 4, 4, 2]);
            let current = get(&db, "/v1/current", now + 300).1;
            let correction = &current["events"][0];
            assert_eq!(correction["scope"], "all");
            assert_eq!(correction["effective_at"], T1235);
            assert_eq!(active_sources(&db, &correction["id"]), ["codex", "index"]);
            assert_eq!(current["events"][1]["id"], weekly["id"]);
            assert_eq!(active_sources(&db, &weekly["id"]), ["codex", "tracker"]);
            let urls = correction["evidence_urls"].as_array().unwrap();
            assert!(urls.contains(&json!("https://example.org/all")));
            assert!(!urls.contains(&json!("https://example.org/weekly")));
            let delivered = outbox(&db);
            assert!(queue.iter().all(|row| delivered.contains(row)));
            let posts = feeds.posts.borrow();
            assert_eq!(posts[3].id, correction["id"]);
            for event in get(&db, "/v1/events", now + 300).1["events"]
                .as_array()
                .unwrap()
            {
                let post = posts.iter().find(|p| p.id == event["id"]).unwrap();
                let body: Value = serde_json::from_str(&post.body).unwrap();
                assert_eq!(body["id"], event["id"]);
                assert_eq!(body["scope"], event["scope"]);
                assert_eq!(body["effective_at"], event["effective_at"]);
            }
        }
    }
}

#[test]
fn issue_14_duplicate_rows_carry_both_links_before_repoll() {
    let index = index_at(T1230);
    let revised = index_at(T1235).replace("/plan", "/revised");
    let row = |link: &str| announcement_at_1235("w", "weekly", link);
    let previous = json!({"events":[row("previous")]}).to_string();
    for (x, y) in [("x", "y"), ("y", "x")] {
        let db = Sqlite::new();
        tick(&db, &Fixtures::default(), NOW);
        let mut feeds = Fixtures {
            index: &index,
            ..Default::default()
        };
        tick(&db, &feeds, NOW + 300);
        feeds.codex = &previous;
        tick(&db, &feeds, NOW + 600);
        let codex = json!({"events":[row(x),row(y)]}).to_string();
        feeds.codex = &codex;
        tick(&db, &feeds, NOW + 900);
        let old = get(&db, "/v1/current", NOW + 900).1["events"][0].clone();
        assert_eq!(old["evidence_urls"].as_array().unwrap().len(), 5);
        feeds.index = &revised;
        let now = NOW + 1200;
        assert_eq!(poll_and_count_pending(&db, &feeds, Source::Index, now), 1);
        // A later Codex poll could repair missing evidence and mask the bug.
        let history = get(&db, "/v1/events", now).1;
        let current = get(&db, "/v1/current", now).1;
        assert_eq!(history["events"][1], old);
        assert_eq!(history["events"][0], current["events"][0]);
        let mut urls = current["events"][0]["evidence_urls"]
            .as_array()
            .unwrap()
            .clone();
        urls.sort_by_key(Value::to_string);
        assert_eq!(
            json!(urls),
            json!([
                "https://example.org/revised",
                "https://example.org/x",
                "https://example.org/y",
                "https://theresetcompany.ai"
            ])
        );
        tick(&db, &feeds, now);
        assert_eq!(delivery_counts(&db, &feeds, now), [2, 2, 2, 1]);
        assert_eq!(feeds.posts.borrow()[1].id, current["events"][0]["id"]);
    }
}

fn scoped_promises(weekly: &str, all: &str, weekly_first: bool) -> [Value; 2] {
    let report = |scope: &str, time: &str| {
        json!({
            "id":scope, "type":"announcement", "scope":scope,
            "effective_at":time, "url":format!("https://example.org/{scope}")
        })
    };
    let mut events = [report("all", all), report("weekly", weekly)];
    if weekly_first {
        events.reverse();
    }
    events
}

const EARLY: &str = "2026-12-29T12:25:00Z";
const LATE: &str = "2026-12-29T12:50:00Z";

#[test]
fn paired_scope_corrections() {
    let [early, late, day] = [EARLY, LATE, "2026-12-29"].map(index_at);
    let tracker = tracker_at(&[EARLY]);
    for upgrade in [false, true] {
        for weekly_first in [true, false] {
            for index_first in [true, false] {
                let snapshot =
                    |time| json!({"events":scoped_promises(EARLY,time,weekly_first)}).to_string();
                let both = snapshot(EARLY);
                let moved = snapshot(LATE);
                let file = StoreFile::new("paired", index_first, upgrade);
                let db = file.open(upgrade);
                let mut feeds = Fixtures::default();
                tick(&db, &feeds, NOW);
                feeds.index = &early;
                tick(&db, &feeds, NOW + 300);
                feeds.codex = &both;
                tick(&db, &feeds, NOW + 600);
                let original = outbox(&db);
                let history = get(&db, "/v1/events", NOW + 600).1;
                drop(db);
                let db = file.open(false);
                assert_eq!(outbox(&db), original);
                assert_eq!(get(&db, "/v1/events", NOW + 600).1, history);
                feeds.index = &late;
                tick(&db, &feeds, NOW + 900);
                feeds.codex = &moved;
                tick(&db, &feeds, NOW + 1200);
                feeds.index = &day;
                tick(&db, &feeds, NOW + 1500);
                feeds.index = &early;
                feeds.codex = &both;
                let first = if index_first {
                    Source::Index
                } else {
                    Source::Codex
                };
                assert_eq!(poll_and_count_pending(&db, &feeds, first, NOW + 1800), 1);
                let pending = outbox(&db)
                    .into_iter()
                    .find(|row| row["outcome"].is_null())
                    .unwrap();
                // On upgrade, retry the correction while Index is withdrawn.
                if upgrade {
                    feeds.response = 503;
                }
                tick(&db, &feeds, NOW + 1800);
                feeds.response = 204;
                for step in [7, 10] {
                    feeds.index = &day;
                    tick(&db, &feeds, NOW + 300 * step);
                    assert_eq!(active_sources(&db, &pending["event_id"]), ["codex"]);
                    feeds.tracker = &tracker;
                    tick(&db, &feeds, NOW + 300 * (step + 1));
                    feeds.index = &early;
                    tick(&db, &feeds, NOW + 300 * (step + 2));
                }
                let now = NOW + 3600;
                let events = get(&db, "/v1/events", now).1;
                let correction = &events["events"][0];
                let requests = if upgrade { 5 } else { 4 };
                // Weekly can retain the original Index key (topic all). Current
                // shows only the latest event per original topic.
                let shared = weekly_first && !upgrade;
                let current = if shared { 1 } else { 2 };
                assert_eq!(delivery_counts(&db, &feeds, now), [requests, 4, 4, current]);
                assert_eq!(correction["id"], pending["event_id"]);
                assert_eq!(active_sources(&db, &correction["id"]), ["codex", "index"]);
                assert_eq!(correction["effective_at"], EARLY);
                assert_eq!(
                    correction["evidence_urls"],
                    json!([
                        "https://example.org/all",
                        "https://example.org/plan",
                        "https://theresetcompany.ai"
                    ])
                );
                let weekly = &history["events"][usize::from(shared)];
                let sibling = &events["events"][if shared { 3 } else { 2 }];
                assert_eq!(sibling["id"], weekly["id"]);
                assert_eq!(active_sources(&db, &sibling["id"]), ["codex", "tracker"]);
                assert!(
                    sibling["evidence_urls"]
                        .as_array()
                        .unwrap()
                        .contains(&json!("https://example.org/tracker-0"))
                );
                let delivered = outbox(&db);
                assert!(original.iter().all(|row| delivered.contains(row)));
                let posts = feeds.posts.borrow();
                assert_eq!(posts[3].id, correction["id"]);
                if upgrade {
                    assert_eq!(posts[4].id, posts[3].id);
                    assert_eq!(posts[4].body, posts[3].body);
                    assert!(delivered.contains(
                        &json!({"event_id":posts[3].id,"attempts":2,"outcome":"delivered"})
                    ));
                }
                assert_eq!(get(&db, "/v1/current", now).1["events"][0], *correction);
            }
        }
    }
}

#[test]
fn index_only_scope_corrections() {
    let [early, late] = [T1230, T1300].map(index_at);
    for weekly_first in [true, false] {
        let events = scoped_promises(T1230, T1230, weekly_first);
        let single = json!({"events":[events[0]]}).to_string();
        let both = json!({"events":events}).to_string();
        let db = Sqlite::new();
        let mut feeds = Fixtures::default();
        tick(&db, &feeds, NOW);
        feeds.index = &early;
        tick(&db, &feeds, NOW + 300);
        feeds.codex = &single;
        tick(&db, &feeds, NOW + 600);
        feeds.codex = &both;
        tick(&db, &feeds, NOW + 900);
        for (i, index) in [&late, &early, &late, &early].into_iter().enumerate() {
            feeds.index = index;
            tick(&db, &feeds, NOW + 1200 + 300 * i as i64);
        }
        assert_eq!(
            delivery_counts(&db, &feeds, NOW + 2100),
            [6, 6, 6, if weekly_first { 1 } else { 2 }]
        );
        let history = get(&db, "/v1/events", NOW + 2100).1;
        for i in [0, 2] {
            let correction = &history["events"][i];
            assert_eq!(correction["effective_at"], T1230);
            let links = correction["evidence_urls"].as_array().unwrap();
            assert!(links.contains(&json!("https://example.org/all")));
            assert!(!links.contains(&json!("https://example.org/weekly")));
        }
    }
}

const T1215: &str = "2026-12-29T12:15:00Z";
const T1305: &str = "2026-12-29T13:05:00Z";

fn all_at_1215(url: &str) -> String {
    json!({"events":[{
        "id":"all", "type":"announcement", "scope":"all", "effective_at":T1215, "url":url
    }]})
    .to_string()
}

#[test]
fn legacy_index_departure_before_0003_retries_one_correction() {
    let file = StoreFile::new("legacy-index", false, true);
    let db = file.open(true);
    let [early, late] = [T1215, T1305].map(index_at);
    let all = all_at_1215("https://example.org/all");
    let mut feeds = Fixtures::default();
    tick(&db, &feeds, NOW);
    feeds.index = &early;
    tick(&db, &feeds, NOW + 300);
    feeds.codex = &all;
    tick(&db, &feeds, NOW + 600);
    feeds.index = &late;
    tick(&db, &feeds, NOW + 900);
    assert_eq!(delivery_counts(&db, &feeds, NOW + 900), [2, 2, 2, 1]);
    let original = outbox(&db);
    let history = get(&db, "/v1/events", NOW + 900).1;
    drop(db);

    let db = file.open(false);
    assert_eq!(outbox(&db), original);
    assert_eq!(get(&db, "/v1/events", NOW + 900).1, history);
    drop(db);

    let db = file.open(false);
    feeds.index = &early;
    feeds.response = 503;
    tick(&db, &feeds, NOW + 1200);
    let pending = outbox(&db);
    feeds.response = 204;
    tick(&db, &feeds, NOW + 1500);
    let now = NOW + 1800;
    tick(&db, &feeds, now);
    assert_eq!(delivery_counts(&db, &feeds, now), [4, 3, 3, 1]);
    let posts = feeds.posts.borrow();
    assert!(pending.contains(&json!({"event_id":posts[2].id,"attempts":1,"outcome":null})));
    assert_eq!(posts[2].id, posts[3].id);
    assert_eq!(posts[2].body, posts[3].body);
    assert_ne!(posts[0].id, posts[2].id);
    let correction = &get(&db, "/v1/current", now).1["events"][0];
    assert_eq!(correction["id"], posts[2].id);
    assert_eq!(correction["effective_at"], T1215);
    assert_eq!(active_sources(&db, &correction["id"]), ["codex", "index"]);
    let delivered = outbox(&db);
    assert!(original.iter().all(|row| delivered.contains(row)));
    assert!(
        delivered.contains(&json!({"event_id":posts[2].id,"attempts":2,"outcome":"delivered"}))
    );
}

#[test]
fn legacy_codex_links_do_not_prove_an_index_departure() {
    let file = StoreFile::new("legacy-links", true, true);
    let db = file.open(true);
    let mut feeds = Fixtures::default();
    tick(&db, &feeds, NOW);
    // Codex alone can supply both links that an Index match would leave.
    let first = all_at_1215("https://example.org/plan");
    let second = all_at_1215("https://theresetcompany.ai");
    feeds.codex = &first;
    tick(&db, &feeds, NOW + 300);
    feeds.codex = &second;
    tick(&db, &feeds, NOW + 600);
    let [early, late] = [T1215, T1305].map(index_at);
    feeds.index = &late;
    tick(&db, &feeds, NOW + 900);
    let original = outbox(&db);
    drop(db);

    let db = file.open(false);
    feeds.index = &early;
    tick(&db, &feeds, NOW + 1200);
    assert_eq!(outbox(&db), original);
    assert_eq!(delivery_counts(&db, &feeds, NOW + 1200), [2, 2, 2, 1]);
    let current = get(&db, "/v1/current", NOW + 1200).1;
    assert_eq!(current["events"][0]["id"], feeds.posts.borrow()[0].id);
}

#[test]
fn legacy_paired_departure_before_0007_keeps_weekly_separate() {
    let [early, late] = [T1215, T1305].map(index_at);
    let [both, moved] = [T1215, T1305].map(|time| {
        let events = scoped_promises(T1215, time, true);
        json!({"events":events}).to_string()
    });
    for first in [Source::Index, Source::Codex] {
        let file = StoreFile::new("legacy-pair", first == Source::Codex, true);
        let db = Sqlite::spawn(&[file.0.to_str().unwrap(), "6"]);
        let mut feeds = Fixtures::default();
        tick(&db, &feeds, NOW);
        feeds.index = &early;
        tick(&db, &feeds, NOW + 300);
        feeds.codex = &both;
        tick(&db, &feeds, NOW + 600);
        feeds.index = &late;
        tick(&db, &feeds, NOW + 900);
        feeds.codex = &moved;
        tick(&db, &feeds, NOW + 1200);
        assert_eq!(delivery_counts(&db, &feeds, NOW + 1200), [3, 3, 3, 1]);
        let original = outbox(&db);
        let history = get(&db, "/v1/events", NOW + 1200).1;
        let weekly = &history["events"][2]["id"];
        assert_eq!(active_sources(&db, weekly), ["codex"]);
        drop(db);

        let db = file.open(false);
        assert_eq!(outbox(&db), original);
        assert_eq!(get(&db, "/v1/events", NOW + 1200).1, history);
        feeds.index = &early;
        feeds.codex = &both;
        let now = NOW + 1500;
        assert_eq!(poll_and_count_pending(&db, &feeds, first, now), 1);
        tick(&db, &feeds, now);
        tick(&db, &feeds, now + 300);
        assert_eq!(
            delivery_counts(&db, &feeds, now + 300),
            [4, 4, 4, 1],
            "{first:?}"
        );
        let correction = &get(&db, "/v1/current", now + 300).1["events"][0];
        assert_eq!(correction["id"], feeds.posts.borrow()[3].id);
        assert_eq!(correction["effective_at"], T1215);
        assert_eq!(active_sources(&db, &correction["id"]), ["codex", "index"]);
        assert_eq!(active_sources(&db, weekly), ["codex"]);
        assert_eq!(
            correction["evidence_urls"],
            json!([
                "https://example.org/all",
                "https://example.org/plan",
                "https://theresetcompany.ai"
            ])
        );
        let delivered = outbox(&db);
        assert!(original.iter().all(|row| delivered.contains(row)));
    }
}

fn offset_snapshots(all: &str, weekly_first: bool) -> [String; 2] {
    let events = scoped_promises(EARLY, all, weekly_first);
    [
        json!({"events":[events[0]]}).to_string(),
        json!({"events":events}).to_string(),
    ]
}

fn start_offset_case<'a>(
    db: &Sqlite,
    early: &'a str,
    [single, both]: &'a [String; 2],
    response: u16,
) -> Fixtures<'a> {
    let mut feeds = Fixtures::default();
    tick(db, &feeds, NOW);
    assert_eq!(delivery_counts(db, &feeds, NOW), [0; 4]);
    feeds.index = early;
    tick(db, &feeds, NOW + 300);
    feeds.codex = single;
    tick(db, &feeds, NOW + 600);
    assert_eq!(delivery_counts(db, &feeds, NOW + 600), [1; 4]);
    feeds.codex = both;
    feeds.response = response;
    tick(db, &feeds, NOW + 900);
    assert_eq!(feeds.posts.borrow().len(), 2);
    feeds.response = 204;
    feeds
}

#[test]
fn offset_returns_preserve_independent_deliveries() {
    let [early, late, day] = [EARLY, LATE, "2026-12-29"].map(index_at);
    let mut failures = Vec::new();
    for all in [
        T1230,
        "2026-12-29T12:20:00Z",
        "2026-12-29T12:24:59Z",
        "2026-12-29T12:25:01Z",
        "2026-12-29T12:15:00Z",
        T1235,
    ] {
        let snapshots = offset_snapshots(all, false);
        for withdraw in [false, true] {
            let db = Sqlite::new();
            let mut feeds = start_offset_case(&db, &early, &snapshots, 204);
            let original = get(&db, "/v1/events", NOW + 900).1["events"].clone();
            let mut weekly = Vec::new();
            let mut now = NOW + 900;
            for body in [&late, &early, &late, &early] {
                if withdraw {
                    feeds.index = &day;
                    now += 300;
                    tick(&db, &feeds, now);
                }
                feeds.index = body;
                now += 300;
                tick(&db, &feeds, now);
                if body == &early {
                    weekly.push(active_sources(&db, &original[0]["id"]));
                }
                now += 300;
                tick(&db, &feeds, now);
            }
            let counts = delivery_counts(&db, &feeds, now);
            if counts != [6, 6, 6, 2] || weekly != [["codex"], ["codex"]] {
                failures.push((all, withdraw, counts, weekly));
                continue;
            }
            assert_eq!(active_sources(&db, &original[1]["id"]), ["codex"]);
            let history = get(&db, "/v1/events", now).1;
            assert_eq!(
                &history["events"].as_array().unwrap()[4..],
                original.as_array().unwrap()
            );
            for i in [0, 2] {
                let correction = &history["events"][i];
                assert_eq!(correction["effective_at"], EARLY);
                assert_eq!(correction["scope"], "all");
                assert_eq!(correction["id"], feeds.posts.borrow()[5 - i].id);
                assert_eq!(
                    correction["evidence_urls"],
                    json!(["https://example.org/plan", "https://theresetcompany.ai"])
                );
            }
        }
    }
    assert!(
        failures.is_empty(),
        "all, withdrawal, [posts, delivered, history, current], weekly support: {failures:?}"
    );
}

#[test]
fn offset_return_ignores_an_unrelated_nearby_all_report() {
    let [early, late] = [EARLY, LATE].map(index_at);
    let db = Sqlite::new();
    // Weekly joined Index first. Only that exact support follows the correction.
    let snapshots = offset_snapshots(T1230, true);
    let mut feeds = start_offset_case(&db, &early, &snapshots, 204);
    let independent = json!(feeds.posts.borrow()[1].id);
    feeds.index = &late;
    tick(&db, &feeds, NOW + 1200);
    feeds.index = &early;
    tick(&db, &feeds, NOW + 1500);
    assert_eq!(delivery_counts(&db, &feeds, NOW + 1500), [4, 4, 4, 1]);
    assert_eq!(active_sources(&db, &independent), ["codex"]);
    let history = get(&db, "/v1/events", NOW + 1500).1;
    let correction = &history["events"][0];
    assert_eq!(active_sources(&db, &correction["id"]), ["codex", "index"]);
    assert!(
        correction["evidence_urls"]
            .as_array()
            .unwrap()
            .contains(&json!("https://example.org/weekly"))
    );
}

#[test]
fn offset_return_keeps_weekly_retry_after_interrupted_ack() {
    let [early, late] = [EARLY, LATE].map(index_at);
    let snapshots = offset_snapshots(T1230, false);
    let file = StoreFile::new("offset", false, true);
    let db = Sqlite::spawn(&[file.0.to_str().unwrap(), "7"]);
    let mut feeds = start_offset_case(&db, &early, &snapshots, 429);
    let queue = outbox(&db);
    drop(db);
    let db = file.open(false);
    assert_eq!(outbox(&db), queue);
    feeds.index = &late;
    tick(&db, &feeds, NOW + 1200);
    feeds.index = &early;
    tick(&db, &feeds, NOW + 1500);

    // The receiver sees the retry, but the worker stops before recording the 204.
    let now = NOW + 1800;
    assert!(block_on(store::claim(&db, now - 1)).unwrap().is_empty());
    let retry = block_on(store::claim(&db, now)).unwrap().pop().unwrap();
    assert_eq!(retry.event_id, feeds.posts.borrow()[1].id);
    let hook = Webhook::new(URL.into(), KEY.into()).unwrap();
    block_on(feeds.send(Outbound::Post(URL, hook.sign(&retry, now)))).unwrap();
    feeds.index = &late;
    tick(&db, &feeds, now);
    feeds.index = &early;
    tick(&db, &feeds, now + 300);
    let posts = feeds.posts.borrow();
    let weekly = &posts[1];
    let sends: Vec<_> = posts.iter().filter(|p| p.id == weekly.id).collect();
    let row = outbox(&db)
        .into_iter()
        .find(|r| r["event_id"] == weekly.id)
        .unwrap();
    assert_eq!(
        row,
        json!({"event_id":weekly.id,"attempts":3,"outcome":"delivered"})
    );
    assert_eq!(sends.len(), 3);
    assert!(sends.iter().all(|p| p.body == weekly.body));
    assert_eq!(delivery_counts(&db, &feeds, now + 300), [8, 6, 6, 2]);
}
