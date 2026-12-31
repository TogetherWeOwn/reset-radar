# Reset Radar

Reset Radar is a Rust Cloudflare Worker that reports public changes to AI usage limits. Every five minutes it polls the feeds that are due. It has no LLM dependency and collects no account usage.

[Set up the Worker, run the smoke test, or roll back](docs/operations.md).
[Take over development and review the open issues](docs/t3-handoff.md).

## HTTP API

All endpoints take GET requests. Reads use D1 and never trigger a poll.

| Path | Response |
| --- | --- |
| `/v1/current` | Latest active event by effective time for each provider, scope, kind, and status |
| `/v1/events` | All distinct events, newest import first |
| `/health` or `/v1/health` | `healthy` and `sources`. Returns 503 when any source is stale |

Both event endpoints return `events`, `next_cursor`, and `sources`. The default page size is 50. Set `limit` to 1 through 100. Pass the previous page's `next_cursor` as `cursor` on the same endpoint until it returns null. A cursor selects older imports, so a new event cannot shift an existing page. Invalid parameters return 400.

An event has these fields.

| Field | Values |
| --- | --- |
| `id` | Opaque string, stable across polls and delivery attempts |
| `provider` | `codex`, `claude`, `antigravity`, or `musecode` |
| `scope` | A recognized plan or window such as `pro`, `weekly`, or `session`. Defaults to `all` |
| `kind` | `reset`, `bonus_usage`, or `limit_change` |
| `status` | `predicted`, `announced`, or `confirmed` |
| `observed_at` | First observation in RFC 3339 UTC |
| `effective_at` | Reported time in RFC 3339 UTC. Falls back to the announcement date or RSS publication date |
| `evidence_urls` | HTTPS links for human review. The Worker never follows them |

To find a promised reset in `/v1/current`, select your provider and look for `kind` equal to `reset`, `status` equal to `announced`, and an `effective_at` still in the future. Check `evidence_urls` for the team's post.

Each source reports its name, `attempted_at`, `succeeded_at`, `failed_at`, `next_poll`, and `stale`. Times are Unix seconds. Null means no attempt, success, or failure yet. A source is stale before its first success, after a failed poll, or after 15 minutes without success. For `index`, the timeout extends to ten minutes after the scheduled poll if that is later. Event endpoints keep serving the last good data during a feed outage.

## Sources and event identity

| Name | Feed |
| --- | --- |
| `codex` | https://codex-reset.com/api/feed |
| `tracker` | https://reset-tracker.com/feed.xml |
| `claude` | https://www.clauderesets.com/feed.xml |
| `musecode` | https://musecode-resets.com/rss/resets.xml |
| `index` | https://theresetcompany.ai/api/v1/resets.json |

[Data from The Reset Index](https://theresetcompany.ai). The Worker checks this feed every 5 to 60 minutes and counts a 304 as a successful poll. It imports only promised resets with an explicit time and an HTTPS post for Codex, Claude, and Antigravity. A revised time replaces the previous promise. An overdue promise stays active. An estimate, no promise, or an announcement without a time withdraws the Index report but keeps its history.

The Worker identifies itself as `ResetRadar/0.1 (+https://github.com/TogetherWeOwn/reset-radar)`. It rejects redirects, limits each response to 512 KiB and 512 events, and aborts after eight seconds. Requests run independently. A failed poll honors `Retry-After` in seconds or HTTP date format.

A complete Codex snapshot replaces the previous forecasts. Partial snapshots keep earlier forecasts until a complete poll. Conflicting times for one announcement ID mark the feed stale and skip that announcement. Withdrawn forecasts remain in history. An outage preserves the last good snapshot. A malformed item marks the source stale without blocking valid siblings. A partial import sets both success and failure times to the poll time.

Codex events stand on their own when `signal` is null. A signal needs an explicit prediction and effective time. A matching context ID or a button press within an hour can add evidence to a confirmed reset. Context alone creates no event. RSS adapters recognize explicit claims and short event labels. Unfamiliar headlines can be missed. Confirmation describes a feed's claim and does not guarantee a reset for an individual account.

The Worker hashes the source, upstream ID, provider, scope, kind, and status. RSS uses the GUID or link. Forecast and announcement IDs also include the scheduled time. An edited announcement time supersedes that report and creates a history entry, even when it moves back to a previous time. The first poll of each revision supplies its unique ID. Retries stop when no active report supports the old event. Confirmations keep their ID across timestamp corrections. D1 maps repeat reports to their first event and adds new evidence links. Reports with matching provider, scope, kind, and status merge when their effective times match. Across sources, the nearest match within ten minutes also qualifies. This can combine distinct changes close together or miss a delayed report. A status change gets its own history entry. D1 stores no post text, descriptions, or feed archives.

When an announcement changes time, it can join an existing event only if an active report gives the exact revised time. Returning to a schedule the announcement previously left creates a new correction even if another feed still supports that schedule. Exact supporting reports carry their latest evidence links to the correction. Earlier events keep their evidence.

For announced Codex resets, an Index `all` report can match a Codex feed `weekly` report within ten minutes or a Tracker `weekly` report at the exact same time. Matching uses the active reports' own scopes and times. Two weekly times from one feed stay separate even when both are close to the Index time. If the Index withdraws, the remaining weekly reports still match one another. Restoring the same Index time while the event is supported does not send another alert.

The Index gives no scope or shared announcement ID. If several promises qualify, the nearest active report wins, with ties favoring the same scope and then the earliest imported event. An earlier match can stand even when a closer report arrives later. The event keeps the first report's ID, scope and effective time, so two distinct alerts can display the same time. Separate promises from one feed with identical topic and time are indistinguishable and merge. The migration leaves existing history and deliveries intact. Previously separate active events can still appear separately in current.

New first-party adapters can add a fixed source to `src/lib.rs`, seed its row in a migration, and return the same `Event` from `src/feed.rs`.

## Webhook contract

One optional operator endpoint receives JSON by HTTPS POST. The first successful poll of each source imports history silently. If an active source reports the same new change in that five-minute window, it still triggers one alert. Predictions, repeats, and reports imported while the webhook is disabled create no deliveries. D1 updates the event, outbox, and source checkpoint in one transaction.

The payload contains the event fields above except `evidence_urls`. The Worker sends no upstream prose, account data, source IDs, or secrets in the body.

| Header | Value |
| --- | --- |
| `Idempotency-Key` | Event ID |
| `X-Reset-Radar-Timestamp` | Unix seconds for this attempt |
| `X-Reset-Radar-Signature` | `sha256=` followed by lowercase hex HMAC-SHA256 with `WEBHOOK_SECRET` |

The signed bytes are the ASCII timestamp, a literal period, and the exact UTF-8 request body. Receivers should reject old timestamps, compare signatures in constant time, verify the key matches the signed ID, and durably deduplicate by ID before acknowledging. A lost acknowledgement can cause another delivery.

Each run claims up to four jobs for two minutes. An expired claim counts as an attempt. A 2xx response completes delivery. Network errors, timeouts, 408, 425, 429, and 5xx retry after 5, 10, 20, and 40 minutes, or later if required by `Retry-After`. The fifth failed attempt is terminal. Other responses, including redirects, fail immediately.
