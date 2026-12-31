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
