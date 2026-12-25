# AIIP integrations

This service stores external connector settings and encrypted credentials, runs health checks,
and exposes bounded Loki, Prometheus, and Tempo queries. Each public project operation uses the
`aiip-kit` ACL checker. Credentials are AES-256-GCM encrypted with the owner UUID as
associated data and never returned from public endpoints.

## Local development

Check out `../aiip-kit` alongside this repository. `make build` passes it
to Docker as a named BuildKit context.

Use Python 3.14 and `uv sync --locked`. Run `make config` to build `config.toml` from
`config.toml.example` and the infra output, then configure the database, RabbitMQ, Dragonfly,
the auth service client secret and a random 32-byte credential key in it. Run `make upgrade`,
`make check`, `make test`, then `make run` — the host targets override cluster addresses
with localhost values and do not touch config.toml.

The service client needs `projects.acl.read` for audience `projects`. Environment and
service references use the internal projects catalog API with the current user's
token and `project.read`. Before deletion, projects checks local references with
the user's `project.manage` permission; see [endpoints](docs/endpoints.md).

Set `service.allowed_origins` to the browser origins for cookie-authenticated writes,
and `tracing.otlp_endpoint` to the trace collector URL when exporting traces.

Outbound endpoints must use public HTTPS URLs. The service rejects private IP literals and
DNS answers and never follows redirects. For production, enforce matching egress network
policy as DNS can change between validation and connection.

## Deploy to local k3d

Use Docker, k3d and kubectl with the AIIP infrastructure running (`make -C ../infra up`).
The defaults are cluster `aiip`, context `k3d-aiip` and namespace `apps`.
For first-time setup run `make config` (builds `config.toml` from `config.toml.example`
and the infra output) and obtain the service client secret with
`make -C ../auth client name=integrations`, then put it into `auth.client_secret`.

The `integrations` Secret is created from `config.toml` with cluster-reachable addresses
(`postgres.infra:5432`, `rabbitmq.infra:5672` vhost `aiip`, `dragonfly.infra:6379`);
the Deployment and the migrate Job mount it as `/app/config.toml`. Set `credentials.key_id`
and `credentials.key` before the first rollout and keep them across redeployments so the
service can still decrypt stored credentials. The file is not committed to git.

```bash
make up
```

`make up` builds and imports a uniquely tagged image, updates the `integrations` Secret from
`config.toml`,
waits for the `integrations-migrate` Job, then rolls out the Deployment with the same image.
If migration fails the Deployment is not updated. If rollout fails, the command attempts to
restore the previous Deployment revision; the Secret and database schema are not rolled back.

To run the steps individually, use `make build IMAGE=...`, `make secret`,
`make migrate-job IMAGE=...` and `make deploy IMAGE=...` in that order. Use the same fresh tag
for all three `IMAGE` arguments. Run only one release of this service at a time: the migration
Job has a fixed name. Check it with `kubectl --context k3d-aiip -n apps logs job/integrations-migrate`
before the Job expires, and check pods with `kubectl --context k3d-aiip -n apps get pods -l app=integrations`.

## Scope still pending

See [requirements](docs/requirements.md), [endpoints](docs/endpoints.md), and
[design](docs/design.md) for implemented behavior and outstanding stage 1 work.
The MCP credential release contract needs agreement with its owners.
Trace detail requires project, environment, and service UUID attributes on
every Tempo resource; observed cross-service parent links produce a bounded topology event
on trace detail reads and scheduled scans.

## Версия сервиса

Версия сервиса берётся из `[project].version` в `pyproject.toml` при запуске.
Тег релиза — `v` и эта версия. Версия маршрутов `/api/v1` от неё не зависит.
