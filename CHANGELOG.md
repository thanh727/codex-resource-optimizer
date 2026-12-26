# Changelog

## 0.2.5

- Serialize activation receipt writes with a bounded SQLite wait.
- Fix native Windows file flags, security token disposal and checkpoint directory traversal.
- Preserve runtime protections when a runner cannot provide the native sandbox.

## 0.2.4

- Add opt-in, bounded refresh for a missing, stale or degraded collector at Codex startup.
- Record allowlisted health reasons and count oversized and unparseable records separately.
- Share native file and lock checks across CRO private state.
- Add MIT license and platform installation guidance.

## 0.2.3

- Keep public workflow workers on Codex-managed state while requiring an ephemeral thread. Preserve isolated logs and native tool permissions.

## 0.2.2

- Add a scoped native public worker route for explicitly authorized plugin workflows. Preserve the existing scheduler, lifecycle trust and optional usage attribution.

## 0.2.1

- Add authorization-scoped context indexing, selective freshness checks and model-capacity planning for full-source dispatch.
- Add domain-approved targeted retry, optional deterministic effort hints and receipt-based weighted indicators.
- Preserve existing Observe operation, CRO-FIRST activation, isolated worker permissions and legacy request paths.

## 0.2.0

The scoped plugin-workflow candidate and BENCH-004 integration are documented in [CRO-020](docs/CRO-020.md).
