# Run Reset Radar

## Prepare the tools

Use stable Rust with rustfmt and Clippy. The native tests need Python 3 with SQLite 3.38 or newer and JSON support. The packaged smoke test uses Node.js 24.22 or newer.

```sh
rustup target add wasm32-unknown-unknown
cargo install worker-build --version 0.9.0 --locked
```

The first build needs access to the locked crates, Wasm Bindgen CLI, and esbuild. For offline packaging, point `WASM_BINDGEN_BIN` and `ESBUILD_BIN` at compatible local binaries.

## Verify the checkout

Run these commands from the repository root.

```sh
cargo fmt --all -- --check
python3 -B -m unittest discover -s tests -v
cargo test --locked --all-targets
cargo clippy --locked --all-targets -- -D warnings
cargo build --locked --release --target wasm32-unknown-unknown
worker-build --release --no-opt . --locked
node tests/smoke.mjs
```

The smoke test loads the built Worker in Node. It substitutes in-memory SQLite for D1 and fixture responses for network access. A warning before the RSS document keeps health at 503. The first valid import stores a week-old item silently. Expect ten signed alerts in total. Two overlapping runs deliver four. Five source failures leave the events unchanged. Recovery with partial data and two schedule edits adds four more. The final two announce a weekly reset and its revised time as Tracker and Codex agree. The test needs no account or webhook.

## Try Wrangler locally

Install Wrangler 4. Leave the placeholder database ID in `wrangler.toml` for local use. Keep both webhook secrets unset to avoid sending alerts.

Apply the SQL files in `migrations/` in numeric order. Wrangler skips migrations it has already applied. The second migration adds the `index` source and stores its ETag and polling interval. The third updates how incoming promises are matched. The fourth records schedule changes and the latest evidence per announcement from that point on. Existing event links lack report attribution and stay in history.

```sh
npx wrangler d1 migrations apply reset-radar --local
npx wrangler dev --local --test-scheduled
```

Use a second terminal. The scheduled endpoint makes real requests to the five public feeds.

```sh
curl -i http://localhost:8787/health
curl 'http://localhost:8787/cdn-cgi/handler/scheduled?cron=*/5+*+*+*+*'
curl -i http://localhost:8787/health
curl 'http://localhost:8787/v1/events?limit=2'
curl http://localhost:8787/v1/current
```

A fresh database starts with 503 health. Expect 200 after all feeds succeed. Inspect `sources` for stale feeds if any request fails. Repeat the scheduled request within the same five-minute window. Existing event IDs should stay unchanged. Stop Wrangler with Ctrl+C.

## Upgrade a populated database

Migration 0005 replaces the incoming report trigger. An unchanged Index return can keep its previous event when a compatible active report is still within ten minutes, even if a more distant report joined during withdrawal. The migration leaves existing reports, evidence, event IDs and outbox rows in place.

Migration 0006 keeps an unchanged return from reusing a schedule it previously left. When an Index correction matches both all-scope and weekly reports, it keeps their evidence separate so a later weekly report can reuse its own event. The migration replaces two triggers and leaves the existing queue intact.

Migration 0007 replaces the incoming report trigger. When the Index returns to a superseded all-scope match, it creates a correction and leaves the weekly delivery key in place. The migration preserves history and the queue without replaying missed notices.

For Codex resets, 0007 recovers earlier schedules from events created by the Index. It also recovers a separate all-scope key when both sources left their own events at the same scheduled time and now share a revision. Before 0004, an Index report that joined another source's event could leave without a record of that match. Cumulative links cannot identify which report supplied them. In that case a return can still reuse the supported event without a new alert.

Migration 0008 updates the departure trigger. When Index and Codex all-scope reports share an event but differ by up to ten minutes, the trigger remembers the Index time before either report moves. A return to that time leaves the independent weekly delivery and its retries intact. The change applies to future departures and leaves existing history and queue entries untouched.

Before upgrading from 0002, pause the trigger, wait for in-flight work to finish and record the database bookmark and Worker version. Check for a delivered announcement from either Index or weekly Codex with a pending retry from the other. Time proximity alone cannot establish that two promises are identical.

```sql
SELECT d.id AS delivered_id, p.id AS pending_id,
       d.effective_at AS delivered_time, p.effective_at AS pending_time,
       retry.attempts, retry.due_at
FROM events d JOIN outbox sent ON sent.event_id=d.id
JOIN events p ON p.effective_at BETWEEN d.effective_at-600 AND d.effective_at+600
JOIN outbox retry ON retry.event_id=p.id
WHERE sent.outcome='delivered' AND retry.outcome IS NULL
  AND ((d.source='index' AND d.topic='["codex","all","reset","announced"]'
        AND p.source='codex' AND p.topic='["codex","weekly","reset","announced"]')
    OR (d.source='codex' AND d.topic='["codex","weekly","reset","announced"]'
        AND p.source='index' AND p.topic='["codex","all","reset","announced"]'));
```

To test on disposable SQLite, seed one matching pair on 0002 and repeat after upgrading through 0008. Swap the delivered and pending outcomes. In each direction expect one row at 0, +300 and ±600 seconds with the pending job's attempts and due time. Expect none at ±601 seconds, with a different source or topic, or with a failed job instead of a pending one. The [queue queries](#resume-delivery) must still list every pending or failed job in its respective result.

Apply migrations in order and compare the IDs, evidence and queue with the pre-upgrade records. Both active events can remain in current. A supported retry from either feed keeps its original due time, attempt count, payload and key. Resuming delivery can therefore notify the receiver twice for one promise under different keys. Event-ID deduplication alone cannot prevent that. Preserve the audit records and follow the [resumption checks](#resume-delivery). A Worker rollback leaves the new trigger installed.

## Configure an operator environment

1. Create a D1 database named `reset-radar` or select an existing one. Replace the placeholder `database_id` in `wrangler.toml` with its ID. Keep the binding named `DB`.
2. Before changing an existing database, record its D1 Time Travel bookmark and the current Worker version.
3. For an authorized remote setup, run `npx wrangler d1 migrations apply reset-radar --remote`. Check the target database before confirming. Verify all migrations are applied before starting the new Worker. Older versions cannot read the `index` source row, so coordinate the migration with deployment.
4. To enable alerts, configure `WEBHOOK_URL` and `WEBHOOK_SECRET` as encrypted Worker secrets. Use one HTTPS destination without embedded credentials and a random signing secret shared with its receiver. Keep secret values out of Wrangler configuration and version control.
5. Check the [receiver contract](../README.md#webhook-contract) before enabling the five-minute trigger. There is no public registration route.

## Resume delivery

Missing or invalid webhook settings disable new alerts and pause pending deliveries. Re-enabling delivery resumes the existing queue. Before changing the destination or reactivating the webhook or trigger, including after rollback, keep delivery paused. Run the [pair query](#upgrade-a-populated-database) and review every pending and failed row below, even if no pairs match.

```sql
SELECT event_id, attempts, due_at FROM outbox WHERE outcome IS NULL;
SELECT event_id, attempts FROM outbox WHERE outcome = 'failed';
```

Resume only after the operator has reviewed the candidates with the receiver and explicitly authorized resumption.

## Roll back

1. Pause the Cron Trigger in Cloudflare. Disable the webhook if deliveries must stop. Allow in-flight requests to finish.
2. Restore the previous Worker version from the deployment history. For a first installation, leave the trigger disabled.
3. Keep the additive D1 tables and their deduplication records. A Worker rollback does not revert D1. If a database restore is necessary, review writes since the bookmark first. Restoring an older outbox can replay acknowledged alerts.
4. Verify health and event reads on the restored version if it supports them. Confirm the receiver still deduplicates by event ID. Complete the [resumption checks](#resume-delivery), including operator authorization, before reactivating the webhook or trigger.
