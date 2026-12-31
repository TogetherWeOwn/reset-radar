# Reset Radar takeover

Use this repository for development and delivery. The starting point is main at 83d37f34660f6167222e30e19f69fe546ee44fc1, including [#7](https://github.com/TogetherWeOwn/reset-radar/pull/7). GitHub reported successful Rust and analysis checks there. Confirm the current branch, active PRs and deployed Worker separately. The checked-in D1 ID is a placeholder. No production version or delivery destination was verified for this handoff.

## Follow one signal

The five-minute schedule in wrangler.toml enters scheduled and run in src/runtime.rs. Each due source passes through src/feed.rs and the types in src/lib.rs. Follow src/store.rs and migrations for D1 history, current events and the delivery queue. src/webhook.rs handles signed notifications. The read API never polls upstream. See the [API and source rules](../README.md) for time windows and identity rules. An announced reset is a promise. Even confirmed feed evidence cannot establish an individual account reset. Keep account logins out of this project.

## Take the next change through release

1. Start with [duplicate alerts #9](https://github.com/TogetherWeOwn/reset-radar/issues/9) before enabling delivery. Add failing cases for withdrawal and reappearance five minutes apart and for different scopes. Replay both source orders and concurrent polls. Inspect pending deliveries and actual fixture requests, since a single current row can mask two sends. Preserve distinct changes and history. Check that retries keep the event ID, the first import stays silent and stale sources recover.
2. Reconcile [source evaluation #5](https://github.com/TogetherWeOwn/reset-radar/issues/5) against #7. Check [production errors #8](https://github.com/TogetherWeOwn/reset-radar/issues/8) separately. Keep [classifier research #6](https://github.com/TogetherWeOwn/reset-radar/issues/6) optional until fixtures demonstrate an improvement over the existing parser.
3. Follow [operations](operations.md) for pinned tools, locked tests, lint, WASM build, Node smoke tests, local D1 and rollback. Use fixture receivers only. Keep real destinations and signing material out of Git, logs and examples.
4. Open a PR with reproduction, migration impact and rollback. Preserve holds, required CI and independent review of the exact change. Compare the active Worker and database binding before applying migrations. Avoid a second scheduler. A new external notification needs separate authorization.
5. Record the version and check /health, /v1/current and paginated /v1/events before and after a due poll. Verify source success timestamps advance, history remains stable, and the outbox matches expectations. If behavior regresses, stop delivery and follow the rollback section without discarding history or replaying acknowledged events.
