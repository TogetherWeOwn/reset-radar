use crate::{Event, Kind, Provider, Scope, Source, Status};
use serde::Deserialize;
use serde_json::Value;
use time::{
    Date, OffsetDateTime, UtcOffset,
    format_description::well_known::{Iso8601, Rfc2822, Rfc3339},
};

#[derive(Default)]
pub struct Feed {
    pub events: Vec<Event>,
    pub withdrawn: Vec<Provider>,
    pub check_again_after: Option<i64>,
    pub degraded: bool,
}

pub fn parse(
    source: Source,
    body: &str,
    observed_at: OffsetDateTime,
) -> Result<Feed, &'static str> {
    let now = observed_at.to_offset(UtcOffset::UTC);
    let mut feed = match source {
        Source::Codex => codex(body, now),
        Source::Index => index(body, now),
        Source::Tracker | Source::Claude | Source::Musecode => rss(source, body, now),
    }?;
    let events = &mut feed.events;
    if events.len() > 512 {
        return Err("too many reports in a poll");
    }
    events.retain(|e| e.status != Status::Confirmed || e.effective_at <= now);
    for event in events.iter_mut() {
        event.normalize(source);
    }
    let mut schedules = std::collections::HashMap::new();
    // The store replaces a report's latest links on each poll. Collect all
    // rows for the same announcement before writing that snapshot once.
    for event in events.iter_mut().filter(|e| e.status == Status::Announced) {
        let (time, urls) = schedules
            .entry(event.id.clone())
            .or_insert_with(|| (Some(event.effective_at), Vec::new()));
        if *time != Some(event.effective_at) {
            *time = None;
            feed.degraded = true;
        }
        urls.append(&mut event.evidence_urls);
    }
    events.retain_mut(|event| {
        if event.status != Status::Announced {
            return true;
        }
        let Some((Some(_), mut urls)) = schedules.remove(&event.id) else {
            return false;
        };
        urls.sort_unstable();
        urls.dedup();
        event.evidence_urls = urls;
        true
    });
    events.sort_by_key(|event| event.effective_at);
    Ok(feed)
}

fn utc(value: &str) -> Result<OffsetDateTime, &'static str> {
    OffsetDateTime::parse(value.trim(), &Rfc3339)
        .or_else(|_| OffsetDateTime::parse(value.trim(), &Rfc2822))
        .map(|date| date.to_offset(UtcOffset::UTC))
        .map_err(|_| "invalid event time")
}

fn words(text: &str) -> String {
    text.split(|c: char| !c.is_ascii_alphanumeric())
        .filter(|s| !s.is_empty())
        .collect::<Vec<_>>()
        .join(" ")
        .to_ascii_lowercase()
}

fn scope(text: &str) -> Scope {
    for word in text.split_ascii_whitespace() {
        return match word {
            "weekly" | "week" | "7d" => Scope::Weekly,
            "session" | "5h" => Scope::Session,
            "free" => Scope::Free,
            "pro" => Scope::Pro,
            "plus" => Scope::Plus,
            "team" | "teams" => Scope::Team,
            "max" => Scope::Max,
            "enterprise" => Scope::Enterprise,
            "api" => Scope::Api,
            "paid" => Scope::Paid,
            _ => continue,
        };
    }
    Scope::All
}

#[derive(Deserialize)]
struct CodexFeed {
    events: Vec<Value>,
    signal: Option<Value>,
    #[serde(default)]
    radar_context: Vec<Value>,
}

#[derive(Deserialize)]
struct Context {
    id: Value,
    text: String,
    url: String,
    at: String,
}

#[derive(Deserialize)]
struct Report {
    id: Value,
    #[serde(rename = "type")]
    category: String,
    scope: Option<String>,
    url: Option<String>,
    announced_at: Option<String>,
    effective_at: Option<String>,
    status: Option<String>,
    preview: Option<Value>,
    confidence: Option<Value>,
}

fn external_id(id: Value) -> Option<String> {
    match id {
        Value::String(s) if !s.trim().is_empty() => Some(s),
        Value::Number(n) if n.is_u64() => Some(n.to_string()),
        _ => None,
    }
}

fn codex(body: &str, now: OffsetDateTime) -> Result<Feed, &'static str> {
    let feed: CodexFeed = serde_json::from_str(body).map_err(|_| "invalid Codex feed")?;
    let mut parsed = Feed::default();
    let contexts: Vec<_> = feed
        .radar_context
        .into_iter()
        .filter_map(|raw| {
            let post: Context = serde_json::from_value(raw).ok()?;
            if post.url.len() > 2048 {
                return None;
            }
            let text = words(&post.text);
            let button =
                text.contains("button") && (text.contains("press") || text.contains("push"));
            Some((external_id(post.id)?, utc(&post.at).ok()?, button, post.url))
        })
        .take(32)
        .collect();
    for (raw, is_signal) in feed
        .events
        .into_iter()
        .map(|r| (r, false))
        .chain(feed.signal.into_iter().map(|r| (r, true)))
    {
        let Ok(item) = serde_json::from_value::<Report>(raw) else {
            parsed.degraded |= !is_signal;
            continue;
        };
        let (kind, default) = match words(&item.category).as_str() {
            "reset" | "reset confirmed" | "confirmed reset" | "usage reset" | "limit reset"
            | "rate limit reset" => (Kind::Reset, Status::Confirmed),
            "announcement" | "reset announcement" | "reset announced" | "announced reset"
            | "scheduled reset" => (Kind::Reset, Status::Announced),
            "prediction" | "predicted reset" | "reset prediction" | "forecast" => {
                (Kind::Reset, Status::Predicted)
            }
            "bonus" | "bonus usage" | "extra usage" => (Kind::BonusUsage, Status::Confirmed),
            "limit change" | "limit increase" | "limit decrease" | "rate limit change" => {
                (Kind::LimitChange, Status::Confirmed)
            }
            _ => continue,
        };
        if item.preview == Some(Value::Bool(true)) {
            continue;
        }
        let status = match item.status.as_deref() {
            Some("predicted" | "forecast") => Status::Predicted,
            Some("announced" | "scheduled") => Status::Announced,
            Some("confirmed") if !is_signal => Status::Confirmed,
            None => match item.confidence.as_ref().and_then(Value::as_str) {
                Some("announced") => Status::Announced,
                Some("predicted" | "forecast") => Status::Predicted,
                Some("low" | "unconfirmed" | "rumor") => continue,
                _ if !is_signal || default != Status::Confirmed => default,
                _ => continue,
            },
            _ => continue,
        };
        if (is_signal && status != Status::Predicted)
            || (status == Status::Predicted && item.effective_at.is_none())
        {
            continue;
        }
        let time = item
            .effective_at
            .or(item.announced_at)
            .and_then(|at| utc(&at).ok());
        let (Some(time), Some(id)) = (time, external_id(item.id)) else {
            parsed.degraded = true;
            continue;
        };
        let mut urls: Vec<_> = item.url.into_iter().collect();
        if kind == Kind::Reset && status == Status::Confirmed {
            for (post_id, at, button, url) in &contexts {
                let related =
                    post_id == &id || (*button && (*at - time).abs().whole_seconds() <= 3600);
                if related && !urls.contains(url) {
                    urls.push(url.clone());
                    break;
                }
            }
        }
        parsed.events.push(Event {
            id,
            provider: Provider::Codex,
            scope: scope(&words(&item.scope.unwrap_or_default())),
            kind,
            status,
            observed_at: now,
            effective_at: time,
            evidence_urls: urls,
        });
    }
    Ok(parsed)
}

fn index(body: &str, now: OffsetDateTime) -> Result<Feed, &'static str> {
    let data: Value = serde_json::from_str(body).map_err(|_| "invalid Reset Index")?;
    let providers = [
        ("codex", Provider::Codex),
        ("claude", Provider::Claude),
        ("antigravity", Provider::Antigravity),
    ];
    if providers.iter().all(|(name, _)| data.get(*name).is_none()) {
        return Err("missing Reset Index providers");
    }
    let delay = data["check_again_after"].as_i64().unwrap_or(900);
    let mut feed = Feed {
        check_again_after: Some(delay.clamp(300, 3600)),
        ..Feed::default()
    };
    for (name, provider) in providers {
        let block = &data[name];
        match (block["status"].as_str(), block.get("next")) {
            (Some("none" | "estimate"), _) | (Some("announced"), Some(Value::Null)) => {
                feed.withdrawn.push(provider);
            }
            (Some("announced"), Some(Value::String(day)))
                if matches!(day.as_bytes(), [_, _, _, _, b'-', _, _, b'-', _, _])
                    && Date::parse(day, &Iso8601::DATE).is_ok() =>
            {
                feed.withdrawn.push(provider);
            }
            (Some("overdue"), _) => {}
            (Some("announced"), _) if let Some((effective_at, post)) = promise(block) => {
                feed.events.push(Event {
                    id: name.into(),
                    provider,
                    scope: Scope::All,
                    kind: Kind::Reset,
                    status: Status::Announced,
                    observed_at: now,
                    effective_at,
                    evidence_urls: vec![post.into(), "https://theresetcompany.ai".into()],
                });
            }
            _ => feed.degraded = true,
        }
    }
    Ok(feed)
}

fn promise(block: &Value) -> Option<(OffsetDateTime, &str)> {
    let next = block["next"].as_str()?;
    let post = block["next_source"].as_str()?;
    // The time crate allows any byte between the date and time.
    if !matches!(next.as_bytes().get(10), Some(b'T' | b't'))
        || post.len() > 2048
        || !crate::https(post)
    {
        return None;
    }
    let time = OffsetDateTime::parse(next, &Rfc3339)
        .ok()?
        .checked_to_offset(UtcOffset::UTC)?;
    Some((time, post))
}

fn rss_items(body: &str) -> Result<Vec<&str>, &'static str> {
    use quick_xml::Reader;
    use quick_xml::events::Event as Xml;

    enum State {
        Start,
        Rss,
        Channel,
        AfterChannel,
        Done,
    }

    let body = body.strip_prefix('\u{feff}').unwrap_or(body);
    if body.starts_with('\u{feff}') {
        return Err("invalid RSS");
    }
    let mut reader = Reader::from_str(body);
    reader.config_mut().expand_empty_elements = true;
    reader.config_mut().check_comments = true;
    let mut seen_doctype = false;
    let mut state = State::Start;
    let mut items = Vec::new();
    loop {
        let start = reader.buffer_position() as usize;
        state = match (state, reader.read_event().map_err(|_| "invalid RSS")?) {
            (State::Start, Xml::Start(tag)) if tag.local_name().as_ref() == "rss" => State::Rss,
            (State::Rss, Xml::Start(tag)) if tag.local_name().as_ref() == "channel" => {
                State::Channel
            }
            (state @ (State::Rss | State::AfterChannel), Xml::Start(tag))
                if tag.local_name().as_ref() != "channel" =>
            {
                reader.read_to_end(tag.name()).map_err(|_| "invalid RSS")?;
                state
            }
            (State::Channel, Xml::Start(tag)) => {
                reader.read_to_end(tag.name()).map_err(|_| "invalid RSS")?;
                if tag.local_name().as_ref() == "item" {
                    let raw = &body[start..reader.buffer_position() as usize];
                    items.push(raw);
                }
                State::Channel
            }
            (State::Channel, Xml::End(_)) => State::AfterChannel,
            (State::AfterChannel, Xml::End(_)) => State::Done,
            (State::Done, Xml::Eof) => return Ok(items),
            (State::Start, Xml::Decl(decl)) if start == 0 && decl.version().is_ok() => State::Start,
            (State::Start, Xml::DocType(_)) if !seen_doctype => {
                seen_doctype = true;
                State::Start
            }
            (state, Xml::Comment(_)) => state,
            (state, Xml::PI(pi))
                if !pi.target().is_empty() && !pi.target().eq_ignore_ascii_case("xml") =>
            {
                state
            }
            (state, Xml::Text(text)) if text.bytes().all(quick_xml::utils::is_whitespace) => state,
            (State::Start | State::Done, _)
            | (_, Xml::Start(_) | Xml::End(_) | Xml::Eof | Xml::Decl(_) | Xml::DocType(_)) => {
                return Err("invalid RSS");
            }
            (state, _) => state,
        };
    }
}

#[derive(Default, Deserialize)]
#[serde(default)]
struct Item {
    title: String,
    link: String,
    guid: Option<String>,
    #[serde(rename = "pubDate")]
    published: String,
    #[serde(default)]
    description: String,
}

fn provider_from(text: &str) -> Option<Provider> {
    text.split_ascii_whitespace().find_map(|s| match s {
        "codex" => Some(Provider::Codex),
        "claude" => Some(Provider::Claude),
        "antigravity" => Some(Provider::Antigravity),
        "musecode" => Some(Provider::Musecode),
        _ => None,
    })
}

fn headline(text: &str) -> Option<(Kind, Status)> {
    let has = |phrases: &[&str]| phrases.iter().any(|phrase| text.contains(phrase));
    let word = |list: &str| {
        text.split_ascii_whitespace()
            .any(|token| list.split_ascii_whitespace().any(|w| w == token))
    };
    if word(
        "no not never possible maybe might could rumor rumors unconfirmed without fake think guess",
    ) || word(
        "when why how if cancelled canceled chatter hoping hope waiting button speculation discussion would wish",
    ) || has(&[
        "hasn t",
        "isn t",
        "didn t",
        "won t",
        "may reset",
        "may have",
    ]) {
        return None;
    }
    let kind = if has(&[
        "bonus usage",
        "extra usage",
        "bonus credits",
        "usage bonus",
        "double usage",
        "extra credits",
    ]) {
        Kind::BonusUsage
    } else if word("limit limits quota")
        && word("increase increased decrease decreased change changed raised reduced doubled")
    {
        Kind::LimitChange
    } else if word("reset resets") {
        Kind::Reset
    } else {
        return None;
    };
    const LABEL_TERMS: &str = "codex openai claude code anthropic google antigravity musecode
        weekly session 7d 5h free pro plus team max enterprise paid api all usage rate limit limits
        quota reset change increase decrease extra bonus credits double prediction forecast predicted
        on at utc gmt jan feb mar apr may jun jul aug sep oct nov dec
        january february march april june july august september october november december";
    let label = text.split_ascii_whitespace().all(|token| {
        token.bytes().all(|b| b.is_ascii_digit())
            || LABEL_TERMS
                .split_ascii_whitespace()
                .any(|term| term == token)
    });
    let status = if word("prediction forecast predicted") {
        return label.then_some((kind, Status::Predicted));
    } else if word("announced announcement scheduled upcoming") {
        Status::Announced
    } else if word(
        "confirmed completed detected granted live increased decreased changed raised reduced doubled",
    ) || has(&["has reset", "have reset", "were reset", "was reset"])
        || label
    {
        Status::Confirmed
    } else {
        return None;
    };
    Some((kind, status))
}

fn rss(source: Source, body: &str, now: OffsetDateTime) -> Result<Feed, &'static str> {
    let mut parsed = Feed::default();
    for raw in rss_items(body)? {
        let Ok(item) = quick_xml::de::from_str::<Item>(raw) else {
            parsed.degraded = true;
            continue;
        };
        if item.title.trim().is_empty()
            || item.link.trim().is_empty()
            || item.published.trim().is_empty()
        {
            parsed.degraded = true;
            continue;
        }
        if item.title.contains('?') || item.title.len() > 1024 {
            continue;
        }
        let title = words(&item.title);
        let Some((kind, status)) = headline(&title) else {
            continue;
        };
        let Some(provider) = provider_from(&title).or_else(|| match source {
            Source::Claude => Some(Provider::Claude),
            Source::Musecode => Some(Provider::Musecode),
            _ => provider_from(&words(&item.description)),
        }) else {
            continue;
        };
        let id = item
            .guid
            .filter(|s| !s.trim().is_empty())
            .unwrap_or_else(|| item.link.clone());
        let Ok(effective_at) = utc(&item.published) else {
            parsed.degraded = true;
            continue;
        };
        parsed.events.push(Event {
            id,
            provider,
            scope: scope(&title),
            kind,
            status,
            observed_at: now,
            effective_at,
            evidence_urls: vec![item.link],
        });
    }
    Ok(parsed)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn index_requires_rfc3339_and_an_https_post() {
        let post = "https://example.org/post";
        let next = "2026-12-29T01:00:00+01:00";
        let parse_promise = |at: Option<&str>, url: &str| {
            let body = serde_json::json!({
                "check_again_after": 900,
                "codex": {"status":"announced","next":at,"next_source":url},
                "claude": {"status":"overdue"},
                "antigravity": {"status":"none"},
                "grok": {"status":"announced","next":next,"next_source":post}
            });
            parse(Source::Index, &body.to_string(), OffsetDateTime::UNIX_EPOCH).unwrap()
        };
        let untimed = parse_promise(None, post);
        assert!(!untimed.degraded);
        assert!(untimed.events.is_empty());
        assert_eq!(untimed.withdrawn, [Provider::Codex, Provider::Antigravity]);
        let good = parse_promise(Some(next), post);
        assert!(!good.degraded);
        assert_eq!(good.events.len(), 1);
        assert_eq!(
            good.events[0].effective_at.format(&Rfc3339).unwrap(),
            "2026-12-29T00:00:00Z"
        );
        let unknown = r#"{"codex":{"status":"announced"},"claude":{"status":"none"},"antigravity":{"status":"none"}}"#;
        for bad in [
            parse(Source::Index, unknown, OffsetDateTime::UNIX_EPOCH).unwrap(),
            parse_promise(Some(""), post),
            parse_promise(Some("2026-02-29"), post),
            parse_promise(Some("2026-13-01"), post),
            parse_promise(Some("2026-2-03"), post),
            parse_promise(Some("2026-W01-1"), post),
            parse_promise(Some("2026-12-29T00:00:00"), post),
            parse_promise(Some("2026-12-29X00:00:00Z"), post),
            parse_promise(Some("Tue, 29 Dec 2026 00:00:00 GMT"), post),
            parse_promise(Some(next), "http://example.org/post"),
            parse_promise(Some(next), "https://user@example.org/post"),
            parse_promise(Some(next), ""),
        ] {
            assert!(bad.degraded);
            assert!(bad.events.is_empty());
            assert!(!bad.withdrawn.contains(&Provider::Codex));
        }
    }

    #[test]
    fn malformed_rss_siblings_preserve_valid_announcements() {
        let fixture = include_str!("../tests/fixtures/claude.xml");
        for bad in [
            "<item><title>X</title><title>Y</title></item>",
            "<item><description><p>Text</p></description></item>",
        ] {
            for body in [
                fixture.replace("<channel>", &format!("<channel>{bad}")),
                fixture.replace("</channel>", &format!("{bad}</channel>")),
            ] {
                let feed = parse(Source::Claude, &body, OffsetDateTime::UNIX_EPOCH).unwrap();
                assert!(feed.degraded);
                assert_eq!(feed.events.len(), 1);
                assert_eq!(feed.events[0].status, Status::Announced);
                assert_eq!(feed.events[0].kind, Kind::BonusUsage);
            }
        }
    }
}
