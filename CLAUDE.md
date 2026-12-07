# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## What KACE is

**KACE** (Kubernetes Artifacts Creation Engine) drives FRINK data pipelines: it receives webhooks from LakeFS (merge / tag-creation events), runs RDF/Neo4j format conversions as K8s Jobs, then deploys SPARQL endpoints (per-KG QLever, Fuseki, a federated QLever server) and an LDF aggregator on the cluster. Notifies via Slack + email.

Orchestration is **Temporal-only** — the legacy Celery stack (`src/server.py`, `src/celery_tasks/`) has been deleted. Some remnants linger (see "Stale remnants" below); don't resurrect them.

## Running locally

```bash
# 1. Backing services (Temporal server + Postgres + Temporal UI; redis service is vestigial)
docker-compose up -d         # Temporal UI: localhost:8080, Temporal gRPC: 7233

# 2. Python deps
pip install -r requirements.txt

# 3. Env
cp .env-template .env        # then fill in LakeFS creds, Slack, SMTP, etc.

# 4. Webhook server (FastAPI on :9899)
export PYTHONPATH=src
python src/temporal_server.py

# 5. Temporal worker (executes all workflows/activities; queue `frink-temporal-queue`)
python -m temporal_app.worker
```

Checks live in `tests/` — run them with `tests/run.sh` (or one at a time:
`PYTHONPATH=src python tests/test_kg_subset.py`). They are plain assert scripts,
not pytest: each is self-contained, exits non-zero on failure, and prints what it
proved. Each one exists because something broke in production, and the docstring
says which failure it prevents — read that before changing the behaviour it pins.
There is no lint config or build script; `Dockerfile` just installs
`requirements.txt` and copies `src/`. (`src/temporal_app/trigger_test.py` is a
scratch script for manually starting workflows against a Temporal server, not a
test.) Deployment is via the Helm chart in `helm-chart/kace/` (depends on the upstream `temporal` chart, disabled by default).

## High-level flow

```
LakeFS event → webhook (FastAPI) → Temporal workflow → K8s Job(s) (conversion)
                                                     ↓
                                       upload artifacts back to LakeFS
                                                     ↓
                                       tag creation → deploy SPARQL endpoint
                                                     ↓
                                       LDF aggregator sync → Slack/email canary
```

## Endpoints → workflows (`src/temporal_server.py`, port 9899)

| Endpoint | Workflow | Workflow ID |
|---|---|---|
| `POST /convert_to_hdt` | `HDTConversionWorkflow` | `hdt-{repo}` |
| `POST /convert_neo4j_to_hdt` | `Neo4jConversionWorkflow` | `neo4j-{repo}` |
| `POST /handle_tag_creation` | `QLeverDeploymentWorkflow` + kicks `LDFSyncWorkflow` | `qlever-deployment-{repo}`, `ldf-sync-{repo}` |
| `POST /sync_ldf` | `LDFSyncWorkflow` | `ldf-sync-{repo or "all"}` |
| `POST /trigger_qlever_index` | `QLeverIndexWorkflow` | `qlever-index-build` |
| `POST /trigger_qlever_federation_deploy` | `QLeverFederationDeploymentWorkflow` | `qlever-federation-deploy` |
| `POST /convert_kgf` | `KgfBuildWorkflow` | `kgf-{repo}` |
| `POST /handle_tag_creation_kgf` | `KgfDeploymentWorkflow` | `kgf-deploy-{repo}` |

Two workflows are registered in the worker but have **no HTTP trigger**: `DeploymentWorkflow` (Fuseki + LDF + spider job — legacy tag-creation path) and `FusekiDeploymentWorkflow` (download HDT + Fuseki + LDF). Start them manually via a Temporal client (see `trigger_test.py`) if needed.

## Pipeline details

**HDT conversion** (`workflows/hdt_conversion.py`, the big one): download inputs (skipped if `files_list` passed in) → `hdtc-job` (HDT create) → NT merge job (`hdtc dump | gzip`) → RIOT validation job → registry-configured augmentation steps (see below) → VOID job → append pav version/date triples to `void.nt` (version from `get_future_tag`) → per-KG QLever index job (`IndexBuilderMain`, with hardcoded per-repo grep filters for `secure-chain-kg` / `spatial-kg`) → upload hdt/nt/void/qlever artifacts to LakeFS → also upload `void.nt` to the `config.void_repo` (`okn-void:develop`) → review email to KG owners → cleanup. Jobs run via `run_k8s_job` + `watch_k8s_job_sync` pairs.

**Per-KG augmentations** (`temporal_app/augmentations.py`): additive-only, registry-configured triple generation inside the HDT conversion. KGs opt in via `frink-options.augmentations` in the okn-registry kgs.yaml — a list of `{name, params}` steps validated against `AUGMENTATION_CATALOG` (currently `map-predicate`: for every `(s, from, o)` in the built HDT emit `(s, to, o)`, e.g. `rdfs:label` from a name-like predicate; `from` may be a str or list). Each step runs as an `hdtc-job` (`hdtc search | sed | gzip`, needs the `.index.v1-1` from `create --index`) writing its own `aug/NN-name.nt.gz`; a final merge job runs `hdtc create graph.hdt <aug files> --index` (HDT inputs are supported by hdtc — dictionary reused, not reparsed) and gzip-appends the aug files to `nt/graph.nt.gz`, so VOID, the per-KG QLever index, LDF, and the federated build all pick up the new triples with no further changes. Steps can only ADD triples — destructive transformations are deliberately unsupported. New step types: add a builder + catalog entry in `augmentations.py` (pure string-building, safe to call from workflow code). Unknown names/bad params fail the workflow fast (Slack notify) before any job runs. Registry config changes alone do NOT retrigger conversion — re-fire the webhook endpoint.

**Neo4j conversion** (`workflows/neo4j_conversion.py`): export dump → JSON → RDF conversion job → then **chains into `HDTConversionWorkflow` as a child workflow**, passing `files_list=[.../nt/graph.nt.gz]` so the child skips download and converts the local NT file.

**LDF sync** (`workflows/ldf_sync.py`): per-KG — resolve latest tag/commit (`resolve_kg_ref`), compare against commit ids stored in a state ConfigMap, submit a K8s Job (`src/k8s/jobs/ldf_sync_kg.py` runs inside `config.ldf_sync_image`) to pull HDT into the shared LDF PVC, update state only on Job success. Afterwards render the LDF datasource ConfigMap (registry KGs + `config.ldf_extra_datasources`) and patch the deployment annotation for a rolling restart.

**kgf flow** (`workflows/kgf_build.py`, `workflows/kgf_deployment.py`): a SEPARATE pipeline for repos moved to kgf-rs — their two lakeFS action files are swapped to the kgf endpoints (swap, never add: both flows would race for the same `stable_vX_Y_Z` and tag). Build: `get_future_tag` → download RDF at the merged commit → `prepare_kgf_build` renders the `kgf build` config (`temporal_app/kgf_config.py`, a port of kgf-rs `tools/okn-build-config.py` `render()`; `frink-options.kgf` semantics/contents copied verbatim) as a FILE on the work PVC (not the job ConfigMap — that is shared per job type) → `kgf-build-job` (distroless kgf image, `--input` per file) → bundle to `s3://{kgf_bucket}/{shortname}/{tag}/` with NO marker → `kgf/bundle.json` pointer committed to `stable_{tag}` → `create_release_tag`. Failures up to and including the kgf build open/comment a GitHub issue @-mentioning the owners in `owner_issue_repo` (`canary/github_issues.py`); later ones are Slack-only; a good build closes the KG's open issues. Deploy (on the tag): read the pointer (none = hand tag, stop) → write `{tag}.complete` (the publication) → `wait_kgf_mirrored` execs `test -d` in the kgf server's `sync` sidecar (REMOTE, needs `pods/exec`) → `restart_kgf_server` patches the restartedAt annotation and polls `{kgf_public_url}/{shortname}/v/{tag}/manifest` for 200 → email. The lakeFS tag guard accepts a release tag when `kgf/bundle.json` names its version, else falls back to the void check. A kgf-only tag has no hdt/nt/void, so the federated build skips that KG and LDF sync fails for it.

## Federated QLever index build (QLeverIndexWorkflow)

Builds one big qlever index over ~all KGs + s2 geo-augmentation graphs. Triggered by `POST /trigger_qlever_index` (workflow id `qlever-index-build`, single-flight, cancels prior), or automatically by a **Temporal Schedule** (`qlever_index_schedule_id`, default `qlever-index-weekly`) that `worker.py` upserts on boot via `temporal_app/schedules.py`. Default cron `0 18 * * 5` UTC (Friday 18:00 — the ~1d17h build finishes before Sunday night); overlap policy `SKIP` so a fire never stacks on an in-flight build. Toggle/retime with `qlever_index_schedule_{enabled,cron,timezone}` (config + values.yaml `app_config`). The schedule fires the same `qlever-index-build` workflow id, so it shares single-flight with the manual endpoint.

Layout:

- **Source files** on the existing `kace-local-pvc` (RWX), under `{config.qlever_source_path}` (default `/shared/qlever-source/`). One file per KG at `{repo}/graph.nt.gz`. s2 graphs at `s2/{file}`. Persistent across runs — change detection reuses them.
- **Output index** on a NEW per-build PVC `kace-qlever-index-{YYYYMMDD-HHMMSS}` (RWO, `premium-rwo`, default 3Ti). PVC is keyed by `build_id = workflow.info().start_time.strftime(...)` — deterministic across replays.
- **State ConfigMap** `kace-qlever-state`: `build_id_serving`, `build_id_previous`, `previous_marked_at`, `source_commits.json`, `image`. Used for both change-detect and GC.

Workflow phases (`src/temporal_app/workflows/qlever_index.py`):
1. Read state + GC output PVCs (orphans always; previous after `qlever_index_previous_ttl_hours`, default 24h).
2. `resolve_qlever_refs` — latest semver tag (fallback `main`) per repo + s2-builds tag. Wikidata always `main`. `PER_REPO_LAKEFS_OVERRIDES` in `activities.py` carries the per-repo exceptions.
3. Change-detect: if `current_commits == state.source_commits` and image unchanged and no `only_kg`, skip rebuild.
4. Create per-build output PVC.
5. Download every source file in parallel, pinned to resolved ref (no latest-tag resolution inside the activity once refs are computed).
6. Submit `qlever-index-{build_id}` Job. `JobMan.run_job` accepts `image=` (overrides template), `extra_pvcs=[{name,claim,mount_path,read_only}]` (mounts the per-build output PVC at `/index`), `read_only_default_mount=True` (source PVC mounted read-only).
7. `watch_k8s_job_sync` heartbeats every poll; workflow side sets `heartbeat_timeout=5min` + `start_to_close_timeout=7d` so the multi-day build survives worker restarts.
8. Write new state (`previous = old_serving`, `previous_marked_at = workflow.now()`), Slack canary.

The workflow does NOT do server rollover — it ends at "PVC populated + state updated".

**okn-void release cycle** (phase 0b + rollover): every KG conversion pushes its `void.nt` into `okn-void`'s `stable_vX_Y_Z` branch (the repo's *next* tag). The weekly build's phase 0b (`sync_void_repo`) merges that branch into `main`, which fires okn-void's own lakeFS post-merge action → `/convert_to_hdt`; `wait_void_artifacts` then polls until `void/void.nt` on the stable branch carries `pav:version "vX.Y.Z"` (the same condition okn-void's pre-create-tag lua hook enforces), and the run pins okn-void to that untagged stable branch via `resolve_qlever_refs(only_kg, ref_overrides)`. The release **tag** is created by `tag_void_build` at the end of a *serving* federation rollover — not by the build — so the void endpoint and the federated index start serving the same voids together. Every part is non-fatal (Slack warning, build continues on the previous void release), skipped for `only_kg` subset builds, and okn-void is excluded from phase-2 change detection so metadata-only churn never costs a 1.7-day rebuild.

Per-repo input filters (gunzip pipe suffixes) and per-repo lakefs overrides (alternate remote path / ref) live as module-level dicts in `activities.py` (`PER_REPO_INPUT_FILTERS`, `PER_REPO_LAKEFS_OVERRIDES`). Add an entry there rather than special-casing inside `prepare_qlever_job_specs`.

## Federation server rollover (QLeverFederationDeploymentWorkflow)

Consumes the index build's state: `resolve_qlever_federation_build_id` picks the PVC to serve — default `build_id_serving`, `use_previous=true` for n-1 rollback, explicit `build_id=` wins over both. `deploy_qlever_federation` then renders `templates/qlever-federation/*.j2` (via `qlever_federation_server_manager`) mounting that PVC into a qlever-server Deployment exposed at `/{config.qlever_federation_prefix}` (default `/federation`). Slack notified at start/success/failure.

## Two-cluster mode (`src/k8s/clients.py`)

KACE can run batch work on one cluster and manage the serving layer on another. Every k8s
call passes a `cluster`: `clients.LOCAL` (shares a PVC with the worker process — conversion
Jobs, the federated index build, `qlever_state`) or `clients.REMOTE` (what users query — the
four `server_man*` managers, the per-KG qlever fetch Job, LDF, the serving index PVC).
`clients.effective()` folds REMOTE into LOCAL whenever `REMOTE_KUBECONFIG` is unset, so
single-cluster installs behave exactly as before — **always gate behavior on `effective()`,
never on the raw argument**. `JobMan(cluster=...)` also drops the default `local_pvc_name`
mount for remote Jobs. Activities `run_k8s_job` / `watch_k8s_job_sync` take `cluster` as
their LAST parameter (workflows pass positionally; appending keeps histories replayable) —
the watcher must be given the same value the submitter used.

Grep gate after touching this layer: `grep -rn 'client\.\(Core\|Apps\|Batch\|Custom\|Networking\)[A-Za-z]*Api()' src`
must return nothing. A missed site keeps working locally and fails only after cutover.

**Index transfer**: an RWO PVC cannot span clusters, so `submit_qlever_index_upload` (build
side, phase 6.5 of QLeverIndexWorkflow) pushes the finished index to `qlever_index_bucket`
with a `{build_id}.complete` marker, and `submit_qlever_index_download` (serving side, inside
QLeverFederationDeploymentWorkflow) pulls it onto the serving PVC before rollover. Both
return `""` and are skipped when no bucket is configured. Remote PVC GC runs only when the
deploy source is `serving` — GCing after a rollback would delete the PVC just mounted.

Unsupported after a split: the Fuseki path (`download_hdt_files_activity` stages a PVC from
inside the worker) and `_ldf_sync_image` pod introspection (set `ldf_sync_image`).

## Throttle proxy (optional, gateway mode)

`throttle_enabled` (env `THROTTLE_ENABLED`, default false) points the per-KG and
federation HTTPRoutes at the `frink-throttle` nginx Service instead of the KEDA
interceptor / federation Service, and drops their URLRewrite (nginx does the path
rewrite and sets the per-KG `Host`). The proxy is **not rendered by KACE**: it is the
`frink-throttle` chart in the sibling `helm-charts` repo (per-client request/bandwidth/
connection limits, gzip clients ×10, plus the Cloud Armor attachment). Deploy it
before flipping the flag; `scripts/repoint_routes_to_throttle.py` patches live routes
(`--revert` undoes). Keep `qlever/httproute.j2` and the chart's nginx rewrite in sync.

## Webhook auth

All endpoints sit behind `require_token` (`temporal_server.py`), an app-wide FastAPI
dependency checking `X-KACE-Token` against `config.webhook_token` with
`secrets.compare_digest`. No token configured = 503 for everything (fail closed). lakeFS
sends it via `properties.headers` in the action yaml, reading `{{ ENV.LAKEFSACTIONS_KACE_TOKEN }}`
— lakeFS blocks env vars without that prefix. New endpoints inherit the check automatically;
do not add routes to a separate app or router without it.

## Key building blocks

- **`src/k8s/`** — the only place that talks to the cluster. `podman.JobMan` submits Jobs from templates in `src/k8s/templates/*.yaml`; the `job_type` string passed to `run_k8s_job` selects the template via the `mapping` dict at the top of `podman.py` (`hdtc-job`, `nt-merge-job`, `qlever-index-job`, `neo4j-rdf-job`, `neo4j-json-job`, `spider-job`, `void-job`, `documentation-job`, `okn-tools-job`). Four deployment managers render Deployment/Service/Ingress/PVC manifests from Jinja dirs resolved in `src/k8s/__init__.py`: `server_man.py` (Fuseki — also reused for the old Fuseki-federation templates in `templates/federation/`), `server_man_ldf.py` (LDF aggregator), `server_man_qlever.py` (per-KG QLever), `server_man_qlever_federation.py` (federated QLever, `templates/qlever-federation/`). `qlever_state.py` (ConfigMap-backed state) and `qlever_pvc.py` (per-build output PVC lifecycle) backstop the federated index build.
- **`src/temporal_app/`** — `activities.py` holds ALL activity implementations (~1000 lines); workflows in `workflows/*.py` are thin orchestrations over them. `worker.py` registers every workflow AND every activity.
- **`src/lakefs_util/io_util.py`** — wraps LakeFS client for download/upload, branch/tag creation, `clean_up_files(repo_id)`. `semver_util.py` handles tag ordering.
- **`src/models/`** — Pydantic models. `lakefs_models.py` defines webhook payloads (`LakefsMergeActionModel`, `LakefTagCreationModel`). `kg_metadata.py` defines `KGConfig` / `KG`, loaded from the okn-registry kgs.yaml at `config.kg_config_url` via `KGConfig.from_git()`.
- **`src/canary/`** — `slack.py` (`slack_canary.notify_event` / `send_slack_message` / `@slack_notify_on_failure` decorator) and `mail.py` (`mail_canary.send_review_email`).
- **`src/config.py`** — single `Config` pydantic singleton built from env vars.
- **`ToolsDocker/`** — Dockerfiles for conversion containers (`neo4j-json`, `neo4j-nt`, `spider-integration`). Job templates in `src/k8s/templates/` reference these images.

## Adding a new workflow (the pattern)

1. Implement activities in `temporal_app/activities.py` — all side effects (LakeFS, K8s, HTTP, fs) live there.
2. Create `temporal_app/workflows/<name>.py`; import activities under `with workflow.unsafe.imports_passed_through():`; call them with `workflow.execute_activity(..., start_to_close_timeout=..., retry_policy=...)`. For long K8s jobs pair `run_k8s_job` with `watch_k8s_job_sync` and set a `heartbeat_timeout`.
3. Export from `workflows/__init__.py` (import + `__all__`).
4. Register in `worker.py` — the workflow class AND every new activity. Temporal rejects unregistered activities at runtime; this is the most common miss.
5. Add an endpoint in `temporal_server.py`: deterministic workflow id, `cancel_existing_workflow()` before `start_workflow()` (preserves at-most-one-in-flight), task queue `frink-temporal-queue`.
6. New config: env var in `.env-template` + field in `src/config.py` + lowercase key in `helm-chart/kace/values.yaml` `app_config:` (keys are uppercased into container env by the `kace.env_variables` helper in `_helpers.tpl`).
7. New K8s resource kinds need an entry in the worker ServiceAccount Role (`helm-chart/kace/templates/role.yaml` — currently configmaps, PVCs, pods (+ pods/log, pods/exec), jobs, deployments, services, secrets, ingresses, httproutes, healthcheckpolicies) and, for serving-cluster calls, in `deploy/gke-remote-rbac.yaml`.

## Conventions worth knowing

- **Per-repo workflow IDs + cancellation**: the webhook cancels any existing workflow with the same deterministic ID before starting a new one (`cancel_existing_workflow` in `temporal_server.py`) — this is how at-most-one-in-flight is enforced. Preserve this when adding new workflows.
- **Memory sizes**: webhook params take K8s style (`28Gi`); JVM/qlever flags want raw (`28G`). `temporal_server.py` strips the `i` before passing to workflows — replicate that pattern.
- **K8s templates are Jinja, not pure YAML**: `*.j2` files render in the server managers (Job templates `*.yaml` are plain YAML loaded by `JobMan`). Don't expect kubectl to lint the `.j2` ones.
- **Skipping repos**: `config.conversion_skip_repos` (comma-separated env) blocks certain LakeFS repos from auto-conversion.
- **`KGConfig.from_git()`** pulls live from GitHub on every call — cache it locally if you'd call it repeatedly in one workflow.
- **`download_file_lakefs(repo, remote_path, local_path, ref=None)`** — `ref=None` resolves latest tag inside the activity; passing an explicit ref pins the download. Workflows that want all parts of a single run pinned to one snapshot should resolve refs once up front (see `resolve_qlever_refs`).
- **`workflow.info().start_time` / `workflow.now()`** — only sources of time inside a workflow. Both deterministic across replays. Don't use `datetime.now()` / `time.time()` in workflow code; OK inside activities.

## Stale remnants / gotchas

- **Helm chart defaults are broken post-Celery-removal**: `values.yaml` ships `workerMode: "celery"` and `command.entry: "server:app"` — both reference deleted code. Real deployments must set `workerMode: "temporal"` and `command.entry: "temporal_server:app"`. The celery-worker + redis sidecar containers in `templates/deployment.yaml` are dead branches gated on `workerMode: celery`.
- **Port mismatch**: the chart's web-server container runs uvicorn on **9898**; running `python src/temporal_server.py` locally uses **9899** (its `__main__` block).
- `requirements.txt` still pins `celery` + `redis`, and `docker-compose.yaml` still starts a redis service — none of the code uses them.
- `.env-template` lags behind `src/config.py` (missing the LDF_*/QLEVER_* vars); the helm `app_config:` block is the complete mapping.
- `config.py` passes `slack_webhook_url=` to `Config(...)` but the model has no such field — pydantic silently ignores it; the Slack canary uses `slack_token`/`slack_channel`.
