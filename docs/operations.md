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
cargo test --locked --all-targets
cargo clippy --locked --all-targets -- -D warnings
cargo build --locked --release --target wasm32-unknown-unknown
worker-build --release --no-opt . --locked
node tests/smoke.mjs
```

The smoke test loads the built Worker in Node. It substitutes in-memory SQLite for D1 and fixture responses for network access. A warning before the RSS document keeps health at 503. The first valid import stores a week-old item silently. Expect ten signed alerts in total. Two overlapping runs deliver four. Five source failures leave the events unchanged. Recovery with partial data and two schedule edits adds four more. The final two announce a weekly reset and its revised time as Tracker and Codex agree. The test needs no account or webhook.

## Try Wrangler locally

Install Wrangler 4. Leave the placeholder database ID in `wrangler.toml` for local use. Keep both webhook secrets unset to avoid sending alerts.

Apply the migrations in order. Wrangler skips migrations it has already applied. `migrations/0002_index.sql` adds the `index` source and stores its ETag and polling interval. `migrations/0003_index_alerts.sql` replaces the report trigger and preserves existing events, reports, and delivery records. It recovers the post for legacy deliveries and active announced reset reports across sources when the event has a single evidence link besides Index attribution and that link identifies a post. If a source has an active announced reset report without a recovered post, the migration clears that source's ETag so its next due poll requests a full snapshot.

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

## Configure an operator environment

1. Create a D1 database named `reset-radar` or select an existing one. Replace the placeholder `database_id` in `wrangler.toml` with its ID. Keep the binding named `DB`.
2. Before changing an existing database, record its D1 Time Travel bookmark and the current Worker version.
3. For an authorized remote setup, run `npx wrangler d1 migrations apply reset-radar --remote`. Check the target database before confirming. Verify the migrations are applied before starting the new Worker. Older versions cannot read the `index` source row, so coordinate the migration with deployment.
4. To enable alerts, configure `WEBHOOK_URL` and `WEBHOOK_SECRET` as encrypted Worker secrets. Use one HTTPS destination without embedded credentials and a random signing secret shared with its receiver. Keep secret values out of Wrangler configuration and version control.
5. Check the [receiver contract](../README.md#webhook-contract) before enabling the five-minute trigger. There is no public registration route.

Missing or invalid webhook settings disable new alerts and pause pending deliveries. Re-enabling delivery resumes the existing queue. Check pending jobs before changing the destination.

```sql
SELECT event_id, attempts, due_at FROM outbox WHERE outcome IS NULL;
SELECT event_id, attempts FROM outbox WHERE outcome = 'failed';
```

## Roll back

1. Pause the Cron Trigger in Cloudflare and allow in-flight requests to finish. Record the pending outbox rows with the query above.
2. Restore the previous Worker version from the deployment history and keep the current D1 database, including migration 0003 and its triggers. The outbox trigger protects a pending retry when an active report for the same promise supports it under another scope, even when the previous Worker runs its expiration query. A supported retry keeps its event ID, body, due time, and attempt count until its next claim. The five-attempt limit and terminal responses still apply.
3. If you also need a D1 restore, keep the Cron Trigger paused and disable webhook delivery while reconciling with the current outbox. A restore can lose retries queued since the bookmark and replay alerts acknowledged since then. Reapply migration 0003 if the bookmark predates it. Confirm that the restored state retains each supported pending delivery and its attempt count and due time, and reconcile acknowledged event IDs with the receiver before resuming.
4. Verify health and event reads on the restored version if it supports them. Confirm the receiver still deduplicates by event ID before resuming the trigger. For a first installation, leave the trigger disabled.
