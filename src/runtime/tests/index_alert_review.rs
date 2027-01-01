use super::*;

fn codex_weekly_and_session(session_first: bool) -> String {
    let weekly: Value = serde_json::from_str(WEEKLY_INDEX_PROMISE).unwrap();
    let weekly = &weekly["events"][0];
    let mut session = weekly.clone();
    session["id"] = json!("session");
    session["scope"] = json!("session");
    let events = if session_first {
        [&session, weekly]
    } else {
        [weekly, &session]
    };
    json!({"events": events}).to_string()
}

#[test]
fn three_scopes_share_one_alert_in_either_commit_order() {
    let plan = index_promise().to_string();
    let mut counts = Vec::new();
    for (first, second) in [
        (Source::Index, Source::Codex),
        (Source::Codex, Source::Index),
    ] {
        for session_first in [false, true] {
            let db = Sqlite::new();
            let mut feeds = Fixtures::default();
            tick(&db, &feeds, NOW);
            let codex = codex_weekly_and_session(session_first);
            feeds.index = &plan;
            feeds.codex = &codex;
            let now = NOW + 300;
            block_on(poll(&db, &feeds, first, now, true)).unwrap();
            block_on(poll(&db, &feeds, second, now, true)).unwrap();
            let queued = db.outbox().len();
            tick(&db, &feeds, now);
            let current = get(&db, "/v1/current", now).1;
            let history = get(&db, "/v1/events", now).1;
            assert_eq!(current["events"].as_array().unwrap().len(), 3);
            assert_eq!(history["events"].as_array().unwrap().len(), 3);
            assert_eq!(db.outbox()[0]["outcome"], "delivered");
            counts.push((first, session_first, queued, feeds.posts.borrow().len()));
        }
    }
    assert_eq!(
        counts,
        [
            (Source::Index, false, 1, 1),
            (Source::Index, true, 1, 1),
            (Source::Codex, false, 1, 1),
            (Source::Codex, true, 1, 1),
        ],
        "(first source, session first, queued, POSTs)"
    );
}

#[test]
fn overlapping_run_waits_for_index_before_sending_scoped_candidates() {
    let db = Sqlite::new();
    let plan = index_promise().to_string();
    let codex = codex_weekly_and_session(false);
    let mut feeds = Fixtures::default();
    tick(&db, &feeds, NOW);
    feeds.index = &plan;
    feeds.codex = &codex;
    let now = NOW + 300;
    // Hold the Index response while the overlapping scheduled run polls Codex.
    let claim = block_on(store::start_poll(&db, Source::Index, now)).unwrap();
    assert!(claim.is_some());
    tick(&db, &feeds, now);
    let early = feeds.posts.borrow().len();

    let observed = OffsetDateTime::from_unix_timestamp(now).unwrap();
    let snapshot = feed::parse(Source::Index, &plan, observed).unwrap();
    block_on(store::save(
        &db,
        Source::Index,
        now,
        snapshot,
        Some("\"v1\""),
        true,
    ))
    .unwrap();
    tick(&db, &feeds, now);
    assert_eq!(
        (early, feeds.posts.borrow().len(), db.outbox().len()),
        (0, 1, 1),
        "(POSTs while Index is in flight, total POSTs, outbox rows)"
    );
}

#[test]
fn acknowledged_index_alert_covers_weekly_during_withdrawal() {
    let plan = index_promise().to_string();
    let mut counts = Vec::new();
    for (first, second) in [
        (Source::Index, Source::Codex),
        (Source::Codex, Source::Index),
    ] {
        let db = Sqlite::new();
        let mut feeds = Fixtures::default();
        tick(&db, &feeds, NOW);
        feeds.index = &plan;
        tick(&db, &feeds, NOW + 300);
        let original = db.outbox();
        assert_eq!(original.len(), 1);
        assert_eq!(original[0]["outcome"], "delivered");
        assert_eq!(feeds.posts.borrow().len(), 1);

        feeds.index = INDEX;
        feeds.codex = WEEKLY_INDEX_PROMISE;
        let now = NOW + 600;
        block_on(poll(&db, &feeds, first, now, true)).unwrap();
        block_on(poll(&db, &feeds, second, now, true)).unwrap();
        tick(&db, &feeds, now);
        let current = get(&db, "/v1/current", now).1;
        assert_eq!(current["events"].as_array().unwrap().len(), 1);
        assert_eq!(current["events"][0]["scope"], "weekly");
        counts.push((first, db.outbox() == original, feeds.posts.borrow().len()));
    }
    assert_eq!(
        counts,
        [(Source::Index, true, 1), (Source::Codex, true, 1)],
        "(first source, original outbox unchanged, total POSTs)"
    );
}

#[test]
fn conditional_index_poll_after_upgrade_keeps_post_identity() {
    let db = Sqlite::open(true);
    let plan = index_promise().to_string();
    let mut feeds = Fixtures::default();
    for source in [Source::Index, Source::Codex] {
        block_on(poll(&db, &feeds, source, NOW, true)).unwrap();
    }
    feeds.index = &plan;
    block_on(poll(&db, &feeds, Source::Index, NOW + 300, true)).unwrap();
    // Use the legacy queue to acknowledge the alert before applying migration 0003.
    let original = db
        .query::<Value>(json!([{
            "sql": "UPDATE outbox SET attempts=1, due_at=0, outcome='delivered' RETURNING event_id, outcome",
            "args": []
        }]))
        .unwrap();
    assert_eq!(original.len(), 1);
    db.query::<Value>("upgrade_index_alerts").unwrap();

    feeds.index = "unchanged";
    feeds.codex = WEEKLY_INDEX_PROMISE;
    let now = NOW + 600;
    block_on(poll(&db, &feeds, Source::Index, now, true)).unwrap();
    tick(&db, &feeds, now);
    assert_eq!(
        feeds.index_tags.borrow().last().unwrap().as_deref(),
        Some("\"v1\"")
    );
    let reports = db
        .query::<Value>(json!([{
            "sql": "SELECT post_url FROM reports WHERE source='index' AND active=1",
            "args": []
        }]))
        .unwrap();
    assert_eq!(
        (reports, db.outbox() == original, feeds.posts.borrow().len()),
        (
            vec![json!({"post_url": "https://example.org/plan"})],
            true,
            0
        ),
        "(active Index post, original outbox unchanged, new POSTs)"
    );
}

#[test]
fn upgrade_requests_full_snapshot_for_ambiguous_index_evidence() {
    let db = Sqlite::open(true);
    let mut list = index_promise();
    let original = list.to_string();
    list["codex"]["next_source"] = json!("https://example.org/revised-post");
    let revised = list.to_string();
    let mut feeds = Fixtures {
        index: &original,
        ..Default::default()
    };
    block_on(poll(&db, &feeds, Source::Index, NOW, true)).unwrap();
    feeds.index = &revised;
    block_on(poll(&db, &feeds, Source::Index, NOW + 300, true)).unwrap();
    db.query::<Value>("upgrade_index_alerts").unwrap();

    let report = || {
        db.query::<Value>(json!([{
            "sql": "SELECT post_url FROM reports WHERE source='index' AND active=1",
            "args": []
        }]))
        .unwrap()
    };
    assert_eq!(report(), [json!({"post_url": null})]);
    feeds.index = "unchanged";
    let now = NOW + 600;
    block_on(poll(&db, &feeds, Source::Index, now, true)).unwrap();
    let state = block_on(store::freshness(&db, now))
        .unwrap()
        .into_iter()
        .find(|row| row.name == Source::Index)
        .unwrap();
    assert_eq!(
        (
            feeds.index_tags.borrow().last().unwrap().clone(),
            state.stale
        ),
        (None, true),
        "(request validator, unsolicited 304 marks Index stale)"
    );

    feeds.index = &revised;
    block_on(poll(&db, &feeds, Source::Index, now + 300, true)).unwrap();
    assert_eq!(
        report(),
        [json!({"post_url": "https://example.org/revised-post"})]
    );
}

#[test]
fn legacy_claim_preserves_pending_retry_supported_by_another_scope() {
    let plan = index_promise().to_string();
    let mut counts = Vec::new();
    for (response, attempts) in [(204, 1), (410, 1), (204, store::MAX_ATTEMPTS)] {
        let db = Sqlite::new();
        let mut feeds = Fixtures::default();
        tick(&db, &feeds, NOW);
        feeds.index = &plan;
        feeds.response = 429;
        tick(&db, &feeds, NOW + 300);

        feeds.index = INDEX;
        feeds.codex = WEEKLY_INDEX_PROMISE;
        tick(&db, &feeds, NOW + 600);
        let queue_state = || {
            db.query::<Value>(json!([{
                "sql": "SELECT event_id, outcome, attempts, due_at FROM outbox",
                "args": []
            }]))
            .unwrap()
        };
        let pending = db
            .query::<Value>(json!([{
                "sql": "UPDATE outbox SET attempts=?1 RETURNING event_id, outcome, attempts, due_at",
                "args": [attempts]
            }]))
            .unwrap();
        assert_eq!(pending.len(), 1);
        assert!(pending[0]["outcome"].is_null());
        assert_eq!(feeds.posts.borrow().len(), 1);

        // Replay the previous Worker's expiration statement at the retry deadline.
        let now = NOW + 1200;
        assert_eq!(pending[0]["due_at"], now);
        db.query::<Value>(json!([{
            "sql": "UPDATE outbox SET outcome='failed'
              WHERE outcome IS NULL AND due_at<=?1 AND (attempts>=?2 OR NOT EXISTS (
                 SELECT 1 FROM reports WHERE event_id=outbox.event_id AND active=1
              ))",
            "args": [now, store::MAX_ATTEMPTS]
        }]))
        .unwrap();
        let preserved = queue_state() == pending;
        feeds.response = response;
        tick(&db, &feeds, now);

        let posts = feeds.posts.borrow();
        for retry in &posts[1..] {
            assert_eq!(posts[0].id, retry.id);
            assert_eq!(posts[0].body, retry.body);
        }
        counts.push((preserved, posts.len(), queue_state()[0]["outcome"].clone()));
    }
    assert_eq!(
        counts,
        [
            (true, 2, json!("delivered")),
            (true, 2, json!("failed")),
            (false, 1, json!("failed")),
        ],
        "(legacy expiration preserved the retry, total POSTs, final outcome)"
    );
}

#[test]
fn upgrade_backfills_codex_post_url_and_preserves_retry_during_codex_outage() {
    let db = Sqlite::open(true);
    let plan = index_promise().to_string();
    let mut feeds = Fixtures::default();
    for source in [Source::Index, Source::Codex] {
        block_on(poll(&db, &feeds, source, NOW, true)).unwrap();
    }
    feeds.index = &plan;
    feeds.codex = WEEKLY_INDEX_PROMISE;
    for source in [Source::Index, Source::Codex] {
        block_on(poll(&db, &feeds, source, NOW + 300, true)).unwrap();
    }
    // Leave only the Index alert queued for retry before applying migration 0003.
    let retry_at = NOW + 900;
    let pending = db
        .query::<Value>(json!([
            {
                "sql": "DELETE FROM outbox WHERE event_id IN (SELECT id FROM events WHERE source<>'index')",
                "args": []
            },
            {
                "sql": "UPDATE outbox SET attempts=1, due_at=?1, outcome=NULL RETURNING event_id, outcome, attempts, due_at",
                "args": [retry_at]
            }
        ]))
        .unwrap();
    assert_eq!(pending.len(), 1);
    db.query::<Value>("upgrade_index_alerts").unwrap();

    let codex_report = db
        .query::<Value>(json!([{
            "sql": "SELECT post_url FROM reports WHERE source='codex' AND active=1",
            "args": []
        }]))
        .unwrap();
    assert_eq!(
        codex_report,
        vec![json!({"post_url": "https://example.org/plan"})]
    );

    // Index withdraws the alert while Codex suffers an outage before the retry deadline.
    feeds.index = INDEX;
    feeds.codex = "outage";
    tick(&db, &feeds, NOW + 600);
    // Replay legacy expiration and then deliver the retry on the upgraded Worker.
    db.query::<Value>(json!([{
        "sql": "UPDATE outbox SET outcome='failed'
          WHERE outcome IS NULL AND due_at<=?1 AND (attempts>=?2 OR NOT EXISTS (
             SELECT 1 FROM reports WHERE event_id=outbox.event_id AND active=1
          ))",
        "args": [retry_at, store::MAX_ATTEMPTS]
    }]))
    .unwrap();
    tick(&db, &feeds, retry_at);
    let final_outbox = db.outbox();
    assert_eq!(final_outbox.len(), 1);
    assert_eq!(final_outbox[0]["outcome"], "delivered");
    assert_eq!(feeds.posts.borrow().len(), 1);
}
