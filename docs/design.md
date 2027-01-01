# Service design

2026-11-26: Browser requests accept the shared `aiip` user JWT from the access
cookie. Cookie requests using a write method require an allowed Origin.
Authentication verifies the signature and checks the auth session key in
Dragonfly. Domain operations check project permissions separately.

Traefik routes the public API with the same rate limit as projects.
Health probes and metrics use the internal Service port. Request logs and
responses carry the trace ID, and `OTLP_ENDPOINT` enables trace export.

## Decisions

2026-12-14: Explorer and the Tempo scanner select connected sources and their
encrypted credentials in one query. A left join by owner UUID keeps sources
without credentials in the result. The scanner no longer queries each owner
separately. Loki pagination computes the canonical label sort key once per
stream; timestamp, service, message and labels still determine the order.

2026-11-17: Connectors and repositories store only public settings in their main rows.
Credentials are AES-256-GCM envelopes with the owner UUID as associated data and a key ID
for rotation. Public response schemas omit the credential field.

2026-11-17: Health checks run outside database transactions, then write status, history and
`integration.health_changed` to one transaction. Due work is claimed with `SKIP LOCKED` and
rescheduled with jitter. Outbox relay publishes events to `integrations.events`.
Since 2026-12-20 one dedicated connection per process listens on `outbox`
instead of polling an empty queue. The relay checks pending rows after
subscription, on notifications and at retry or lease deadlines.
Since 2026-12-23 the same listener watches `connector_checks` and
`topology_source`. Connector checks follow `next_check_at`, including
claim recovery. History is pruned hourly. Tempo scans start when a connected
source is available and stop when no sources remain. The scan interval
still limits upstream traffic because Tempo does not push new traces.

2026-12-31: If a check was already due at claim time but `SKIP LOCKED`
returned no rows, the scheduler waits 10 ms, doubling up to 100 ms on
consecutive misses. This catches rollbacks without notifications. Wake
and stop interrupt the wait; a successful claim resets the delay.

2026-11-17: Explorer uses a separate bounded HTTP pool, a 16-request semaphore, five-second
timeout, two-megabyte response cap and no redirects. Loki filters are constructed from UUIDs
and JSON-escaped text. Prometheus accepts only named query templates. All queries first
check `project.read`. The selected connector's encrypted bearer credential is decrypted
after the database read and supplied only to its upstream request. External clients ignore
environment proxy settings.

2026-11-17: A Tempo trace detail read validates every accepted resource against the requested
project and environment and requires a service UUID. Cross-service parent spans produce at
most 500 topology edges. The event window is the earliest and latest accepted span start;
each edge retains its latest observed time. Oversized traces are rejected instead of silently
ignoring unvalidated resources.

2026-11-17: A background worker scans connected Tempo sources every five minutes, at most ten
connectors and ten recent traces per connector per pass. It reads a five-minute window and
emits the same edge format as trace detail. A deterministic inbox key per connector and trace
deduplicates output across replicas. It advances a connector ID cursor between passes.

2026-11-17: Connector, repository and health-check lists use keyset pagination with an opaque
cursor (UUID for owners, timestamp for checks) and a 100-item page. Explorer cursors need a
separate upstream pagination policy.

2026-11-17: Loki explorer cursors retain the nanosecond timestamp and count already returned
at that timestamp. The next query overlaps the timestamp because Loki's `end` is exclusive;
the service sorts tied entries locally and skips the prior count. It fetches at most 1000 log
entries per page attempt and rejects a saturated timestamp instead of silently dropping it.
Tempo search cursors retain pending time segments. A segment returning more than 100 traces
is split until it is below the limit; a saturated one-second segment is rejected. Every
candidate is fetched by trace ID and all resource tags must match project and environment,
with at least one span from the requested service. This detail validation is required because
Tempo tag search uses case-insensitive substring matching. Tempo also returns the first N
matches in nondeterministic order, so a configured server cap below the requested 101 or
concurrent ingestion can still make a page incomplete. See
[Loki query_range](https://grafana.com/docs/loki/latest/reference/loki-http-api/) and
[Tempo search](https://grafana.com/docs/tempo/latest/api_docs/).

2026-11-17: `project.deleting` is consumed from `integrations.projects-events`. Inbox deduplication,
project-scoped deletion and the `cleanup.completed` outbox command share one transaction.
Retries listing only other participants are acknowledged without touching the database.
Events without a participant list still trigger cleanup.
Integration and repository credentials are selected by owner UUID and deleted before their
owners. Health history cascades with integrations. Prior project outbox rows are removed
before writing the acknowledgement.

## Dependencies and limits

Postgres stores service data and the transactional outbox. RabbitMQ carries events. Dragonfly
backs ACL caching. Auth provides JWKS and service tokens; projects provides ACL decisions.
The external HTTP transport resolves and validates every address immediately before opening
the TCP connection, then connects to the selected IP while preserving the original hostname
for TLS SNI and certificate verification. The deployment must also enforce egress policy as
defense in depth. Migration and connector/cleanup flows were tested with isolated
PostgreSQL and RabbitMQ containers. Synthetic Loki logs and Tempo traces passed live cursor
tests against isolated containers. No customer API or k3d verification has been performed.

## Project references and connector events (2026-12-25)

After ACL, take a read-only snapshot of `catalog_guards` for the project, kind and
requested IDs, then commit. Outside the transaction, call projects once at
`POST /internal/v1/projects/{project_id}/catalog/validate` with the user's Bearer
token (including one extracted from a validated cookie request). In the write
transaction, lock and compare the guards before changing any data. A changed guard
aborts the write with 503. Keep the locks until the binding commits.

Before deleting an object, projects calls `catalog/check-references`. After ACL,
advance its guard, run a project-scoped SQL `EXISTS` and commit both steps together.
A writer that already holds the lock finishes first, so the query sees its link.
A concurrent validation with an older snapshot must retry. Projects must also
coordinate validations that start after this check with its pending deletion.
Deploy the validation endpoint before switching writers: a missing route also
returns 404. Protection requires all writers and deleters to use this protocol.

Remove legacy service links via PATCH. Delete and recreate a connector to change its
environment; clearing it would widen scope. Whole-project deletion uses the cleanup consumer.

After inbox acceptance, cleanup advances `(project_id, 'project', project_id)` in
`catalog_guards` before selecting credential owners. The nonzero revision is a permanent
tombstone. Writers compare this key against the zero UUID under lock after any external
calls, before locking references or owners, and hold it through commit. This serializes
writes within a project. Cleanup sees earlier commits, including credentials and audit
rows. Later writes roll back even with a cached ACL grant or an empty reference list.
Health results and both topology producers follow the same rule. Scheduling only updates
existing connectors locked with `FOR UPDATE SKIP LOCKED`; cleanup deletes those rows.
All writers and cleanup consumers must use this protocol. Previously completed deletions
have no retroactive tombstone.

Connector CRUD records local audit rows. `integration.changed` had no bindings and is
no longer enqueued. `integration.health_changed` and `topology.observed` remain outbox
events. The cleanup consumer uses confirms and raises on returned mandatory publications.
