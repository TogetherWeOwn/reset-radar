use crate::{Event, Source, Status, feed::Feed};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use worker::{D1Database, Result, serde_wasm_bindgen};

#[derive(Serialize)]
pub struct Statement {
    sql: &'static str,
    args: Vec<Value>,
}

// A batch commits atomically. Only its last statement returns rows.
pub trait Database {
    async fn batch<T: DeserializeOwned>(&self, statements: &[Statement]) -> Result<Vec<T>>;
}

impl Database for D1Database {
    async fn batch<T: DeserializeOwned>(&self, statements: &[Statement]) -> Result<Vec<T>> {
        let mut prepared = Vec::new();
        for statement in statements {
            let serializer = serde_wasm_bindgen::Serializer::json_compatible();
            let args = statement
                .args
                .iter()
                .map(|value| value.serialize(&serializer))
                .collect::<std::result::Result<Vec<_>, _>>()?;
            let sql = self.prepare(statement.sql);
            prepared.push(if args.is_empty() {
                sql
            } else {
                sql.bind(&args)?
            });
        }
        let results = self.batch(prepared).await?;
        if results.iter().any(|r| !r.success()) {
            return Err("D1 batch failed".into());
        }
        results.last().ok_or("missing D1 result")?.results()
    }
}

#[derive(Deserialize)]
pub struct Poll {
    pub etag: Option<String>,
    pub check_again_after: Option<i64>,
}

pub async fn start_poll(db: &impl Database, source: Source, now: i64) -> Result<Option<Poll>> {
    let claim = Statement {
        sql: "UPDATE sources SET attempted_at=?2, next_poll=(CAST(?2 AS INTEGER)/300+1)*300
              WHERE name=?1 AND next_poll<=?2 RETURNING etag, check_again_after",
        args: vec![json!(source), json!(now)],
    };
    Ok(db.batch(&[claim]).await?.pop())
}

pub async fn failed(db: &impl Database, source: Source, now: i64, retry_at: i64) -> Result<()> {
    db.batch::<Value>(&[Statement {
        sql: "UPDATE sources SET failed_at=?2, etag=NULL, next_poll=max(next_poll, ?3)
              WHERE name=?1 AND attempted_at=?2",
        args: vec![json!(source), json!(now), json!(retry_at)],
    }])
    .await?;
    Ok(())
}

pub async fn save(
    db: &impl Database,
    source: Source,
    now: i64,
    feed: Feed,
    etag: Option<&str>,
    notify: bool,
) -> Result<()> {
    let mut reports = Vec::new();
    for mut event in feed.events {
        let series = event.id.clone();
        if event.status != Status::Confirmed {
            let occurrence = (event.status == Status::Announced).then_some(now);
            let revision = json!([series, event.effective_at.unix_timestamp(), occurrence]);
            event.id = hex::encode(Sha256::digest(revision.to_string()));
        }
        let urls = std::mem::take(&mut event.evidence_urls);
        reports.push(json!({
            "topic": event.topic(), "time": event.effective_at.unix_timestamp(),
            "series": series, "body": event, "urls": urls
        }));
    }
    let mut batch = Vec::new();
    if !feed.withdrawn.is_empty() {
        batch.push(Statement {
            sql: "UPDATE reports SET active=0 WHERE source=?1 AND active=1
                  AND (SELECT body->>'provider' FROM events WHERE id=reports.event_id)
                      IN (SELECT value FROM json_each(?3))
                  AND EXISTS (SELECT 1 FROM sources WHERE name=?1 AND attempted_at=?2)",
            args: vec![
                json!(source),
                json!(now),
                json!(serde_json::to_string(&feed.withdrawn)?),
            ],
        });
    }
    if source == Source::Codex && !feed.degraded {
        batch.push(Statement {
            sql: "UPDATE reports SET active=0 WHERE source=?1 AND active=1 AND predicted=1
                  AND EXISTS (SELECT 1 FROM sources WHERE name=?1 AND attempted_at=?2)",
            args: vec![json!(source), json!(now)],
        });
    }
    batch.push(Statement {
        sql: "INSERT INTO incoming(source, topic, effective_at, body, report_id, series, urls, notify, now)
              SELECT name, value->>'topic', value->>'time', value->'body', value->>'$.body.id',
                     value->>'series', value->'urls', ?4 AND succeeded_at IS NOT NULL, ?2
              FROM sources, json_each(?3)
              WHERE name=?1 AND attempted_at=?2",
        args: vec![
            json!(source),
            json!(now),
            json!(serde_json::to_string(&reports)?),
            json!(i32::from(notify)),
        ],
    });
    batch.push(Statement {
        sql:
            "UPDATE sources SET succeeded_at=?2, failed_at=CASE WHEN ?3 THEN ?2 ELSE failed_at END,
                     etag=CASE WHEN NOT ?3 THEN ?4 END, check_again_after=?5,
                     next_poll=coalesce(?2 + ?5, next_poll)
              WHERE name=?1 AND attempted_at=?2",
        args: vec![
            json!(source),
            json!(now),
            json!(i32::from(feed.degraded)),
            json!(etag),
            json!(feed.check_again_after),
        ],
    });
    db.batch::<Value>(&batch).await?;
    Ok(())
}

#[derive(Deserialize, Serialize)]
pub struct Freshness {
    pub name: Source,
    pub attempted_at: Option<i64>,
    pub succeeded_at: Option<i64>,
    pub failed_at: Option<i64>,
    pub next_poll: i64,
    #[serde(skip_serializing)]
    check_again_after: Option<i64>,
    #[serde(default)]
    pub stale: bool,
}

pub async fn freshness(db: &impl Database, now: i64) -> Result<Vec<Freshness>> {
    let mut rows = db.batch::<Freshness>(&[Statement {
        sql: "SELECT name, attempted_at, succeeded_at, failed_at, next_poll, check_again_after FROM sources ORDER BY name",
        args: vec![],
    }]).await?;
    for row in &mut rows {
        // The interval can end between two five-minute cron ticks, and a tick can come late.
        let timeout = 900.max(row.check_again_after.unwrap_or_default() + 600);
        row.stale = row
            .succeeded_at
            .is_none_or(|last| now - last >= timeout || row.failed_at.is_some_and(|t| t >= last));
    }
    Ok(rows)
}

#[derive(Deserialize)]
struct Entry {
    seq: i64,
    body: String,
}

#[derive(Serialize)]
pub struct Page {
    pub events: Vec<Event>,
    pub next_cursor: Option<String>,
}

pub async fn page(db: &impl Database, current: bool, cursor: i64, limit: usize) -> Result<Page> {
    let mut rows = db
        .batch::<Entry>(&[Statement {
            sql: "SELECT seq, json_set(body, '$.evidence_urls',
                    json((SELECT json_group_array(url) FROM evidence WHERE event_id=e.id))) AS body
              FROM events e WHERE seq < ?1 AND (?2=0 OR seq IN (
                SELECT seq FROM (
                  SELECT seq, row_number() OVER (
                    PARTITION BY topic ORDER BY effective_at DESC, seq DESC
                  ) AS rank FROM events
                  WHERE EXISTS (SELECT 1 FROM reports WHERE event_id=events.id AND active=1)
                ) WHERE rank=1
              )) ORDER BY seq DESC LIMIT ?3",
            args: vec![json!(cursor), json!(i32::from(current)), json!(limit + 1)],
        }])
        .await?;
    let next_cursor = (rows.len() > limit).then(|| rows[limit - 1].seq.to_string());
    rows.truncate(limit);
    let events = rows
        .into_iter()
        .map(|row| serde_json::from_str(&row.body))
        .collect::<serde_json::Result<_>>()?;
    Ok(Page {
        events,
        next_cursor,
    })
}

// Keep in sync with preserve_supported_retry in migration 0003.
pub const MAX_ATTEMPTS: u8 = 5;

#[derive(Deserialize)]
pub struct Delivery {
    pub event_id: String,
    pub attempts: u8,
    pub body: String,
}

pub async fn claim(db: &impl Database, now: i64) -> Result<Vec<Delivery>> {
    // The outbox trigger also applies when the previous Worker runs this update.
    let expire = Statement {
        sql: "UPDATE outbox SET outcome='failed'
              WHERE outcome IS NULL AND due_at<=?1 AND (attempts>=?2 OR NOT EXISTS (
                 SELECT 1 FROM reports WHERE event_id=outbox.event_id AND active=1
              ))",
        args: vec![json!(now), json!(MAX_ATTEMPTS)],
    };
    // Another run may be fetching this tick's Index snapshot. Wait for it
    // before leasing fresh scoped resets that it could join into one alert.
    let lease = Statement {
        sql: "UPDATE outbox SET attempts=attempts+1, due_at=?1+120
              WHERE event_id IN (SELECT event_id FROM outbox
                   WHERE outcome IS NULL AND due_at<=?1 AND NOT (
                       attempts=0 AND due_at / 300=CAST(?1 AS INTEGER) / 300 AND EXISTS (
                           SELECT 1 FROM sources, events
                           WHERE name='index' AND attempted_at / 300=CAST(?1 AS INTEGER) / 300
                             AND attempted_at>max(coalesce(succeeded_at, 0), coalesce(failed_at, 0))
                             AND events.id=outbox.event_id AND body->>'kind'='reset'
                             AND body->>'status'='announced' AND body->>'scope'<>'all'
                       )
                   ) ORDER BY due_at,event_id LIMIT 4)
              RETURNING event_id, attempts, (SELECT body FROM events WHERE id=outbox.event_id) AS body",
        args: vec![json!(now)],
    };
    db.batch(&[expire, lease]).await
}

pub enum Outcome {
    Delivered,
    Failed,
    RetryAt(i64),
}

pub async fn finish(db: &impl Database, job: &Delivery, outcome: Outcome) -> Result<()> {
    let (state, due) = match outcome {
        Outcome::Delivered => (Some("delivered"), 0),
        Outcome::Failed => (Some("failed"), 0),
        Outcome::RetryAt(t) => (None, t),
    };
    db.batch::<Value>(&[Statement {
        sql: "UPDATE outbox SET outcome=?3, due_at=?4
              WHERE event_id=?1 AND attempts=?2 AND outcome IS NULL",
        args: vec![
            json!(job.event_id),
            json!(job.attempts),
            json!(state),
            json!(due),
        ],
    }])
    .await?;
    Ok(())
}
