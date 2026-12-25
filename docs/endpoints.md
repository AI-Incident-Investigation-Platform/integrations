# HTTP endpoints

Public endpoints accept a user Bearer token or `access_token` cookie (allowed Origin
required for cookie writes). Project operations call the `aiip-kit` ACL checker;
missing resources return 404, denied access 403, invalid input 422 and unavailable ACL 503.
Responses never include credentials.

| Method and path | Input / output | Permission |
|---|---|---|
| GET `/api/v1/integration-types` | type descriptors | authenticated |
| GET `/api/v1/integrations` | project_id, optional environment_id and cursor → page | project.read |
| POST `/api/v1/integrations` | IntegrationWrite → Integration, 201 | integration.manage |
| GET `/api/v1/integrations/{id}` | Integration | project.read |
| PATCH `/api/v1/integrations/{id}` | IntegrationPatch → Integration | integration.manage |
| DELETE `/api/v1/integrations/{id}` | 204 | integration.manage |
| POST `/api/v1/integrations/{id}/test` | TestResult | integration.manage |
| GET `/api/v1/integrations/{id}/checks` | cursor → latest 100 checks per page | project.read |
| GET `/api/v1/repositories` | project_id, cursor → page | project.read |
| POST `/api/v1/repositories` | RepositoryWrite → Repository, 201 | repository.manage |
| GET `/api/v1/repositories/{id}` | Repository | project.read |
| PATCH `/api/v1/repositories/{id}` | RepositoryPatch → Repository | repository.manage |
| DELETE `/api/v1/repositories/{id}` | 204 | repository.manage |
| POST `/api/v1/telemetry/logs/search` | LogSearchRequest with optional cursor → LogSearchResult | project.read |
| POST `/api/v1/telemetry/metrics/query` | MetricQueryRequest → MetricQueryResult | project.read |
| GET `/api/v1/telemetry/traces` | project_id, environment_id, service_id, from, to, optional cursor → TracesPage | project.read |
| GET `/api/v1/telemetry/traces/{trace_id}` | project_id, environment_id → TraceDetail | project.read |

`POST /integrations` checks `environment_id` against the project's environments.
An environment with no services is valid. Unknown or foreign environments return 422.
Project-wide creation skips this lookup. Repository POST and PATCH validate all supplied
`service_ids` against the project's services. Both lookups use the current user's
`project.read` permission. One unknown or foreign ID rejects
the entire write (422). PATCH may omit the field to retain links or clear it with `[]`
or `null`. Integrations sends `{"kind":"service"|"environment","ids":[...]}` to
`POST /internal/v1/projects/{project_id}/catalog/validate` on projects using the user's
Bearer token. Only 204 succeeds. A 404 maps to 422; other statuses, network failures
and a changed guard return 503 `dependency_unavailable` without saving the binding.
DELETE requires the usual ACL but no reference lookup.
If cleanup has marked the project deleted after an ACL grant, the local write guard
returns 503 `dependency_unavailable` before saving any changes. This also applies to
unbound writes, credential changes, check results, trace observations and internal
reference checks. An earlier ACL failure or missing resource keeps its usual status.

## Internal catalog

Projects calls `POST /internal/v1/projects/{project_id}/catalog/check-references`
before deletion. Requires a user Bearer header and `project.manage`. Send `kind`
(`service` or `environment`) and `id` (UUID). Returns 200 `{"referenced":true}` if
any repository lists the service or any connector uses the environment in this project,
otherwise 200 `{"referenced":false}`. Both outcomes advance the guard. Errors: 401
missing or invalid Bearer, 403 forbidden, 404 unknown project, 422 invalid input,
503 unavailable authentication or ACL dependency.

## Health and pending routes

`GET /health` checks process liveness. `GET /ready` checks Postgres and cache.
The planned `/internal/v1/projects/{id}/integrations` and `/repositories` endpoints are
not exposed until their service-token and credential release contract is agreed.
