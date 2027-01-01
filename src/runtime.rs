use crate::{
    Source, feed,
    store::{self, Database},
    webhook::{self, Signed, Webhook},
};
use futures::{
    StreamExt,
    future::{Either, join_all, select},
};
use serde_json::json;
use std::time::Duration;
use time::{OffsetDateTime, format_description::well_known::Rfc2822};
use worker::{
    AbortController, Context, Delay, Env, Fetch, Method, Request, RequestInit, RequestRedirect,
    Response, Result, ScheduleContext, ScheduledEvent, Url, console_error, event,
};

const USER_AGENT: &str = "ResetRadar/0.1 (+https://github.com/TogetherWeOwn/reset-radar)";
const MAX_BYTES: usize = 512 * 1024;

enum Outbound<'a> {
    Feed(Source, Option<&'a str>),
    Post(&'a str, Signed<'a>),
}

struct Reply {
    status: u16,
    etag: Option<String>,
    retry_after: Option<String>,
    body: String,
}

impl Reply {
    fn retry_at(&self, now: i64) -> i64 {
        let Some(value) = self.retry_after.as_deref().map(str::trim) else {
            return now;
        };
        if let Ok(seconds) = value.parse::<u32>() {
            return now + i64::from(seconds);
        }
        OffsetDateTime::parse(value, &Rfc2822).map_or(now, |date| date.unix_timestamp())
    }
}

trait Http {
    async fn send(&self, request: Outbound<'_>) -> Result<Reply>;
}

struct Network;

impl Http for Network {
    async fn send(&self, request: Outbound<'_>) -> Result<Reply> {
        let mut init = RequestInit::new();
        init.with_redirect(RequestRedirect::Manual);
        init.headers.set("User-Agent", USER_AGENT)?;
        let url = match request {
            Outbound::Feed(source, etag) => {
                if let Some(tag) = etag {
                    init.headers.set("If-None-Match", tag)?;
                }
                source.url()
            }
            Outbound::Post(url, signed) => {
                init.with_method(Method::Post)
                    .with_body(Some(signed.body.into()));
                init.headers.set("Content-Type", "application/json")?;
                init.headers.set("Idempotency-Key", signed.id)?;
                init.headers
                    .set("X-Reset-Radar-Timestamp", &signed.timestamp)?;
                init.headers
                    .set("X-Reset-Radar-Signature", &signed.signature)?;
                url
            }
        };
        let request = Request::new_with_init(url, &init)?;
        let controller = AbortController::default();
        let signal = controller.signal();
        let fetch = async {
            let mut response = Fetch::Request(request).send_with_signal(&signal).await?;
            let retry_after = response.headers().get("Retry-After")?;
            let status = response.status_code();
            let mut body = Vec::new();
            if init.method == Method::Get && status == 200 {
                if response
                    .headers()
                    .get("Content-Length")?
                    .and_then(|v| v.parse::<usize>().ok())
                    .is_some_and(|size| size > MAX_BYTES)
                {
                    return Err("feed too large".into());
                }
                let mut stream = response.stream()?;
                while let Some(chunk) = stream.next().await {
                    let chunk = chunk?;
                    if body.len() + chunk.len() > MAX_BYTES {
                        return Err("feed too large".into());
                    }
                    body.extend(chunk);
                }
            }
            Ok(Reply {
                status,
                etag: response.headers().get("ETag")?,
                retry_after,
                body: String::from_utf8(body).map_err(|_| "invalid UTF-8")?,
            })
        };
        let result = match select(Box::pin(fetch), Delay::from(Duration::from_secs(8))).await {
            Either::Left((result, _)) => result,
            Either::Right(_) => Err("request timed out".into()),
        };
        controller.abort();
        result
    }
}

async fn poll(
    db: &impl Database,
    http: &impl Http,
    source: Source,
    now: i64,
    notify: bool,
) -> Result<()> {
    let Some(claim) = store::start_poll(db, source, now).await? else {
        return Ok(());
    };
    let observed = OffsetDateTime::from_unix_timestamp(now).map_err(|_| "bad clock")?;
    let Ok(reply) = http
        .send(Outbound::Feed(source, claim.etag.as_deref()))
        .await
    else {
        return store::failed(db, source, now, now).await;
    };
    let etag = reply.etag.as_deref().filter(|_| source == Source::Index);
    let (feed, etag) = match reply.status {
        200 if let Ok(feed) = feed::parse(source, &reply.body, observed) => (feed, etag),
        304 if source == Source::Index && claim.etag.is_some() => (
            feed::Feed {
                check_again_after: claim.check_again_after,
                ..Default::default()
            },
            etag.or(claim.etag.as_deref()),
        ),
        _ => return store::failed(db, source, now, reply.retry_at(now)).await,
    };
    if let Err(error) = store::save(db, source, now, feed, etag, notify).await {
        store::failed(db, source, now, now).await?;
        return Err(error);
    }
    Ok(())
}

async fn run(db: &impl Database, http: &impl Http, now: i64, hook: Option<&Webhook>) -> Result<()> {
    let polls = Source::ALL.map(|source| poll(db, http, source, now, hook.is_some()));
    let results = join_all(polls).await;
    if let Some(hook) = hook {
        let jobs = store::claim(db, now).await?;
        let deliveries = jobs.iter().map(|job| async move {
            let reply = http
                .send(Outbound::Post(&hook.url, hook.sign(job, now)))
                .await;
            let (status, retry) = reply.map_or((0, now), |r| (r.status, r.retry_at(now)));
            store::finish(db, job, webhook::outcome(job, status, now, retry)).await
        });
        join_all(deliveries)
            .await
            .into_iter()
            .collect::<Result<()>>()?;
    }
    results.into_iter().collect()
}

fn seconds() -> i64 {
    (worker::Date::now().as_millis() / 1000) as i64
}

#[event(scheduled)]
async fn scheduled(_event: ScheduledEvent, env: Env, _ctx: ScheduleContext) {
    let Ok(db) = env.d1("DB") else {
        console_error!("Missing DB binding");
        return;
    };
    let hook = match (env.secret("WEBHOOK_URL"), env.secret("WEBHOOK_SECRET")) {
        (Ok(url), Ok(secret)) => Webhook::new(url.to_string(), secret.to_string()),
        _ => None,
    };
    if run(&db, &Network, seconds(), hook.as_ref()).await.is_err() {
        console_error!("Reset Radar D1 operation failed");
    }
}

fn pagination(url: &Url) -> Option<(i64, usize)> {
    const MAX_SAFE_INTEGER: i64 = (1 << 53) - 1;
    let mut cursor = MAX_SAFE_INTEGER;
    let mut limit = 50;
    for (name, value) in url.query_pairs() {
        match name.as_ref() {
            "cursor" => cursor = value.parse().ok()?,
            "limit" => limit = value.parse().ok()?,
            _ => return None,
        }
    }
    ((1..=MAX_SAFE_INTEGER).contains(&cursor) && (1..=100).contains(&limit))
        .then_some((cursor, limit))
}

async fn api(db: &impl Database, url: &Url, now: i64) -> Result<(u16, serde_json::Value)> {
    let current = match url.path() {
        "/health" | "/v1/health" => {
            let sources = store::freshness(db, now).await?;
            let healthy = sources.iter().all(|s| !s.stale);
            return Ok((
                if healthy { 200 } else { 503 },
                json!({"healthy":healthy,"sources":sources}),
            ));
        }
        "/v1/current" => true,
        "/v1/events" => false,
        _ => return Ok((404, json!({"error":"not found"}))),
    };
    let Some((cursor, limit)) = pagination(url) else {
        return Ok((400, json!({"error":"invalid query"})));
    };
    let mut result = json!(store::page(db, current, cursor, limit).await?);
    result["sources"] = json!(store::freshness(db, now).await?);
    Ok((200, result))
}

#[event(fetch)]
async fn fetch(req: Request, env: Env, _ctx: Context) -> Result<Response> {
    if req.method() != Method::Get {
        return Response::error("GET only", 405);
    }
    let url = req.url()?;
    let (status, body) = match env.d1("DB") {
        Ok(db) => api(&db, &url, seconds()).await.ok(),
        Err(_) => None,
    }
    .unwrap_or_else(|| (503, json!({"error":"storage unavailable"})));
    Ok(Response::from_json(&body)?.with_status(status))
}

#[cfg(test)]
mod tests;
