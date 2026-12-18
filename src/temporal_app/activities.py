from temporalio import activity
from temporalio.exceptions import ApplicationError
from k8s.podman import JobMan
from k8s import clients
from k8s import fuseki_server_manager, ldf_server_manager
from lakefs_util.io_util import resolve_commit, download_file_from_latest_tag, download_files, upload_files, clean_up_files, resolve_future_tag, get_lakefs_prefix_size, download_hdt_files, get_latest_commit, get_latest_tag, download_file_at_ref, object_exists, get_object_size, list_branches, list_tags, refs_differ, merge_branch, create_tag, read_object_text
from canary.slack import slack_canary
from canary.mail import mail_canary
from models.lakefs_models import LakefsMergeActionModel, LakefTagCreationModel
from models.kg_metadata import KGConfig, KG
from config import config
import asyncio
import os
import re
import threading
from log_util import LoggingUtil
from config import config as app_config
from canary.github_issues import issue_title, issue_body, open_or_comment, close_resolved
from . import kgf_config
from datetime import datetime, timezone
from kubernetes.stream import stream as k8s_stream
import html
import httpx
import json
import yaml

logger = LoggingUtil.init_logging(__name__)


def _memory_str_to_mib(s: str) -> int:
    """Parse k8s/QLever memory string (e.g. '8Gi', '4096M') to integer MiB."""
    m = re.fullmatch(r'(\d+(?:\.\d+)?)\s*(Gi?|Mi?|Ki?|Ti?)?', str(s).strip(), re.IGNORECASE)
    if not m:
        raise ValueError(f"Cannot parse memory string: {s!r}")
    val = float(m.group(1))
    unit = (m.group(2) or 'M').upper().rstrip('I')
    return int(val * {'G': 1024, 'M': 1, 'K': 1 / 1024, 'T': 1024 * 1024}.get(unit, 1))

@activity.defn
async def run_k8s_job(job_type: str, job_name: str, repo: str, branch: str,
                      command: list = None, args: list = None,
                      resources: dict = None, env_vars: dict = None,
                      additional_volume_mounts: list = None,
                      image: str = None, extra_pvcs: list = None,
                      read_only_default_mount: bool = False,
                      pod_security_context: dict = None,
                      configmap_overrides: dict = None,
                      cluster: str = "local") -> str:
    logger.info(f"Starting K8s job: {job_name} ({job_type})")
    # Inject GH_TOKEN from config if not explicitly provided.
    # This keeps secrets out of Temporal workflow history.
    if env_vars is None:
        env_vars = {}
    if "GH_TOKEN" not in env_vars and config.gh_token:
        env_vars["GH_TOKEN"] = config.gh_token
    job_man = JobMan(cluster=cluster)
    job_man.run_job(
        job_type=job_type,
        job_name=job_name,
        repo=repo,
        branch=branch,
        command=command,
        args=args,
        resources=resources,
        env_vars=env_vars,
        additional_volume_mounts=additional_volume_mounts,
        image=image,
        extra_pvcs=extra_pvcs,
        read_only_default_mount=read_only_default_mount,
        pod_security_context=pod_security_context,
        configmap_overrides=configmap_overrides,
    )
    return job_name

@activity.defn
async def watch_k8s_job_sync(job_name: str, poll_interval: int = 5, cluster: str = "local") -> None:
    """Poll a K8s Job until terminal. Heartbeats Temporal every poll so the
    activity can outlive worker restarts (paired with `heartbeat_timeout` on
    the workflow side) and won't be killed by start_to_close_timeout when the
    underlying Job legitimately runs for days.

    The kubernetes client is sync; calls are offloaded with asyncio.to_thread
    so the event loop stays responsive when multiple watchers run alongside
    other activities (downloads, conversions) on the same worker.
    """
    from kubernetes import client as k8s_client
    import asyncio as _asyncio
    logger.info(f"Watching K8s job: {job_name} (cluster={cluster})")
    job_man = JobMan(cluster=cluster)
    batch_v1 = clients.batch_v1(cluster)
    while True:
        try:
            job = await _asyncio.to_thread(
                batch_v1.read_namespaced_job,
                name=job_name,
                namespace=job_man.namespace,
            )
        except k8s_client.exceptions.ApiException as e:
            # Non-retryable: re-running the watcher will not conjure the Job.
            raise ApplicationError(
                f"Failed to fetch Job '{job_name}': {e}, likely the job was never created.",
                non_retryable=True,
            )
        succeeded     = job.status.succeeded or 0
        failed        = job.status.failed or 0
        backoff_limit = job.spec.backoff_limit if job.spec.backoff_limit is not None else 6
        activity.heartbeat({
            "job_name":  job_name,
            "succeeded": succeeded,
            "failed":    failed,
        })
        if succeeded > 0:
            logger.info(f"Job '{job_name}' completed successfully.")
            return
        if failed > backoff_limit:
            pod_info = await _asyncio.to_thread(job_man._get_pod_logs_for_job, job_name)
            # The Job itself failed -- a terminal fact about the work, not a
            # transient problem with watching it. Retrying would just re-read
            # the same failure.
            raise ApplicationError(
                f"Job '{job_name}' failed after {failed} attempts.\n{pod_info}",
                non_retryable=True,
            )
        await _asyncio.sleep(poll_interval)


@activity.defn
async def deploy_fuseki(kg_config: dict, lakefs_action: dict, cpu: str = None, memory: str = "28Gi") -> None:
    kg_config_obj = KG(**kg_config)
    lakefs_action_obj = LakefTagCreationModel(**lakefs_action)
    
    kg_name = kg_config_obj.shortname
    annotations = {
        "kg-name": kg_name,
        "version": lakefs_action_obj.tag_id,
        "lakefs-repository": lakefs_action_obj.repository_id,
        "commit": lakefs_action_obj.commit_id
    }
    resources = {
        "requests": {"memory": memory},
        "limits": {"memory": memory}
    }
    if cpu:
        resources["limits"]["cpu"] = cpu

    logger.info(f"Deploying Fuseki for {kg_name}")
    fuseki_server_manager.create_all(
        parameters={"kg_name": kg_name},
        annotations=annotations,
        resources=resources
    )

    retries = 10
    # ensure wait_for_services is called appropriately (it sleeps/retries)
    server_up = fuseki_server_manager.wait_for_services_to_be_running(
        parameters={"kg_name": kg_name},
        annotations=annotations,
        max_retries=retries
    )
    if not server_up:
        raise Exception(f"Fuseki deployment for {kg_name} failed check.")

@activity.defn
async def deploy_ldf(kg_config: dict, lakefs_action: dict) -> None:
    kg_config_obj = KG(**kg_config)
    lakefs_action_obj = LakefTagCreationModel(**lakefs_action)
    kg_name = kg_config_obj.shortname
    
    annotations = {
        "kg-name": kg_name,
        "version": lakefs_action_obj.tag_id,
        "lakefs-repository": lakefs_action_obj.repository_id,
        "commit": lakefs_action_obj.commit_id
    }

    logger.info(f"Deploying LDF for {kg_name}")
    ldf_server_manager.create_all(
        parameters={
            "kg_name": kg_name,
            "host_name": config.frink_address,
        },
        annotations=annotations,
        resources=None
    )


def _qlever_names(kg_config: dict, lakefs_action: dict):
    """(kg_name, version, pvc_name) — one place, used by both the index-fetch
    Job and the Deployment so they always agree on the PVC."""
    kg_name = KG(**kg_config).shortname
    action = LakefTagCreationModel(**lakefs_action)
    version = action.tag_id or (action.commit_id[:7] if action.commit_id else None)
    sanitized_version = str(version).replace('.', '-').replace('_', '-')
    return kg_name, version, f"frink-{kg_name}-qlever-pvc-{sanitized_version}"


@activity.defn
async def submit_qlever_index_fetch(kg_config: dict, lakefs_action: dict,
                                    pvc_storage_size: str = "2Gi") -> str:
    """Populate the QLever PVC with the index via a one-shot Job.

    This used to be an initContainer in server-deployment.j2. It moved out so
    the serving pod is a single container: no re-download on every restart, and
    the init container's (larger) resource request stops being billed for the
    pod's whole life. See the comment at the top of server-deployment.j2.

    Returns the Job name to watch, or "" when there is nothing to fetch.
    """
    from k8s import qlever_server_manager
    from kubernetes.client.rest import ApiException

    kg_name, version, pvc_name = _qlever_names(kg_config, lakefs_action)
    ns = clients.namespace(clients.REMOTE)
    action = LakefTagCreationModel(**lakefs_action)
    branch = action.tag_id or action.commit_id
    deployment_name = f"frink-{kg_name}-qlever-server"
    apps = clients.apps_v1(clients.REMOTE)

    try:
        dep = apps.read_namespaced_deployment(name=deployment_name, namespace=ns)
    except ApiException:
        dep = None

    if dep and (dep.metadata.labels or {}).get("version") == str(version) \
            and (dep.status.available_replicas or 0) > 0:
        logger.info(f"{deployment_name} already serving {version}; skipping index fetch")
        return ""

    if dep and qlever_server_manager.use_private_pvc:
        claims = {v.persistent_volume_claim.claim_name
                  for v in (dep.spec.template.spec.volumes or [])
                  if v.persistent_volume_claim}
        if pvc_name in claims:
            # RWO: an unhealthy pod still holding this volume would keep the Job
            # Pending forever. Free it first, deploy_qlever scales back up.
            logger.info(f"Scaling {deployment_name} to 0 to release {pvc_name}")
            apps.patch_namespaced_deployment_scale(
                name=deployment_name, namespace=ns,
                body={"spec": {"replicas": 0}})
            core = clients.core_v1(clients.REMOTE)
            for _ in range(60):
                pods = core.list_namespaced_pod(
                    namespace=ns,
                    label_selector=f"app={deployment_name}")
                if not pods.items:
                    break
                await asyncio.sleep(5)

    qlever_server_manager.create_or_update_pvc(
        parameters={
            "kg_name": kg_name,
            "pvc_name": pvc_name,
            "pvc_storage_size": pvc_storage_size,
            "qlever_storage_class": config.qlever_storage_class,
        },
        annotations={"kg-name": kg_name, "version": str(version)},
    )

    # `.fetch-complete` makes a re-run of the same version a no-op instead of a
    # full re-download.
    script = (
        f"set -e\n"
        f"mkdir -p /data/{kg_name}\n"
        f"if [ -f /data/{kg_name}/.fetch-complete ]; then echo 'index already present'; exit 0; fi\n"
        f"/s5cmd --endpoint-url \"$LAKEFS_URL\" cp "
        f"\"s3://{action.repository_id}/{branch}/qlever/*\" /data/{kg_name}/\n"
        f"chmod -R 777 /data/{kg_name}\n"
        f"touch /data/{kg_name}/.fetch-complete\n"
    )

    job_name = f"qlever-fetch-{pvc_name}"[:63].rstrip("-")
    JobMan(cluster=clients.REMOTE).run_job(
        job_type="qlever-fetch-job",
        job_name=job_name,
        repo=action.repository_id,
        branch=branch,
        command=["/bin/sh", "-c", script],
        resources={"requests": {"cpu": "1", "memory": "1Gi"},
                   "limits": {"cpu": "1", "memory": "1Gi"}},
        env_vars={
            "LAKEFS_URL": config.lakefs_url,
            "AWS_ACCESS_KEY_ID": config.lakefs_access_key,
            "AWS_SECRET_ACCESS_KEY": config.lakefs_secret_key,
        },
        extra_pvcs=[{"name": "index", "claim": pvc_name, "mount_path": "/data"}],
    )
    logger.info(f"Submitted index fetch job {job_name} for {kg_name}@{version}")
    return job_name


@activity.defn
async def deploy_qlever(kg_config: dict, lakefs_action: dict, cpu: str = "1", memory: str = "2G", mem_size: str = None, pvc_storage_size: str = "2Gi", qlever_args: list = None) -> None:
    from k8s import qlever_server_manager
    kg_config_obj = KG(**kg_config)
    lakefs_action_obj = LakefTagCreationModel(**lakefs_action)
    
    kg_name, version, pvc_name = _qlever_names(kg_config, lakefs_action)
    
    annotations = {
        "kg-name": kg_name,
        "version": version,
        "lakefs-repository": lakefs_action_obj.repository_id,
        "commit": lakefs_action_obj.commit_id
    }
    resources = {
        "requests": {"memory": memory},
        "limits": {"memory": memory}
    }
    if cpu:
        resources["limits"]["cpu"] = cpu
        resources["requests"]["cpu"] = cpu

    logger.info(f"Deploying QLever for {kg_name} version {version}")
    
    # Ensure standard env mappings for the template:
    mem_size = mem_size or "10G"

    if not qlever_args:
        # -c ≈ 70% of pod memory limit
        # -e (per-entry cache cap) = -c / 4 so 4+ large results can coexist
        #    without any single one evicting everything else
        total_mib = _memory_str_to_mib(memory)
        cache_mib = int(total_mib * 0.70)
        entry_mib = cache_mib // 4
        # -s: qlever's own default-query-timeout is 30s, short enough to cut off
        #     legitimate joins. 300s is the ceiling the KEDA interceptor allows
        #     anyway (KEDA_HTTP_RESPONSE_HEADER_TIMEOUT, 300s since http-add-on
        #     0.14 and 500ms before it) -- raising past this needs that raised too.
        qlever_args = ["-j", "8", "-m", f"{cache_mib}M", "-c", f"{cache_mib}M", "-e", f"{entry_mib}M",
                       "-s", "300s"]

    parameters = {
        "kg_name": kg_name,
        "version": version,
        "pvc_name": pvc_name,
        "lakefs_url": config.lakefs_url.replace("https://", "s3://").replace("http://", "s3://"),  # s5cmd s3 url
        "lakefs_access_key": config.lakefs_access_key,
        "lakefs_secret_key": config.lakefs_secret_key,
        "repository_id": lakefs_action_obj.repository_id,
        "branch_id": lakefs_action_obj.tag_id if lakefs_action_obj.tag_id else lakefs_action_obj.commit_id,
        "host_name": config.frink_address,
        "throttle_enabled": config.throttle_enabled,
        "throttle_service": config.throttle_service,
        "throttle_port": config.throttle_port,
        "pvc_storage_size": pvc_storage_size,
        "qlever_storage_class": config.qlever_storage_class,
        "qlever_image": config.qlever_server_image,
        "mem_size": mem_size,
        "cpu": cpu,
        "memory": memory,
        "qlever_args": qlever_args or [],
    }
    
    # Needs a real S3 endpoint URL for s5cmd: 
    # Example: if lakefs_url is https://frink-lakefs.apps.renci.org
    parameters['lakefs_url'] = config.lakefs_url
    
    qlever_server_manager.create_all(
        parameters=parameters,
        annotations=annotations,
        resources=resources
    )

    retries = 10
    # ensure wait_for_services is called appropriately (it sleeps/retries)
    server_up = qlever_server_manager.wait_for_services_to_be_running(
        parameters=parameters,
        annotations=annotations,
        max_retries=retries
    )
    
    if not server_up:
        raise Exception(f"QLever deployment for {kg_name} failed check.")
        
    logger.info(f"QLever deployment verified healthy for {kg_name}. Pruning older deployments...")
    qlever_server_manager.prune_old_deployments(kg_name=kg_name, keep_version=version)

@activity.defn
async def notify_slack(message: str, channel: str = None) -> None:
    # Uses slack_canary global instance
    logger.info(f"Sending Slack message: {message}")
    slack_canary.send_message(message)

@activity.defn
async def notify_email_deployed(kg_name: str, version: str, recipient_email: str,
                                kg_slug: str = "") -> None:
    """kg_slug (registry shortname) is appended last so existing workflow
    histories replay unchanged."""
    logger.info(f"Sending deployment email for {kg_name} {version} to {recipient_email}")
    mail_canary.send_deployed_email(
        kg_name=kg_name,
        version=version,
        recipient_email=recipient_email,
        kg_slug=kg_slug,
    )

@activity.defn
async def resolve_commit_details(repo: str, commit_id: str) -> dict:
    # resolve_commit returns an object, we'll convert to dict for safety
    commit_data = resolve_commit(repo, commit_id)
    return {
        "committer": commit_data.committer,
        "message": commit_data.message,
        "id": commit_data.id,
        "creation_date": commit_data.creation_date.isoformat() if commit_data.creation_date else None
    }

@activity.defn
async def download_hdt_files_activity(repo: str, branch: str, kg_name: str, hdt_path: str = 'hdt') -> None:
    """Stage HDT files onto the shared PVC for the (legacy) Fuseki path.

    This writes a PVC from inside the worker process, so it only works while the
    worker and the server mounting that PVC share a cluster. The Fuseki path has
    no HTTP trigger and is effectively retired; reviving it against a remote
    serving cluster means turning this into a Job there, like ldf_sync_kg.py.
    """
    if not app_config.shared_data_dir:
        raise RuntimeError(
            "download_hdt_files_activity needs a local shared PVC (SHARED_DATA_DIR); "
            "the Fuseki path is unsupported when serving runs on a remote cluster."
        )
    logger.info(f"Downloading HDT files for {kg_name} from {repo}@{branch}")
    await download_hdt_files(repo, branch, kg_name, hdt_path)

@activity.defn
async def download_file_lakefs(repo: str, remote_path: str, local_path: str, ref: str = None) -> None:
    # Watchdog heartbeat on a real OS thread, NOT the asyncio loop. Under heavy
    # fan-out (many concurrent multi-part downloads stalled on a saturated
    # lakefs) the event loop itself starves, so an asyncio-based heartbeat never
    # runs and the activity heartbeat-times-out despite being alive. A plain
    # thread is immune to loop starvation; activity.heartbeat() is thread-safe.
    # ponytail: 30s tick; raise if heartbeat_timeout ever drops below ~2min.
    stop = threading.Event()

    def _watchdog():
        while not stop.wait(30):
            try:
                activity.heartbeat({"file": remote_path, "watchdog": True})
            except Exception:
                pass

    hb = threading.Thread(target=_watchdog, daemon=True)
    hb.start()
    try:
        # this function in io_util is async
        if ref:
            await download_file_at_ref(repo, ref, remote_path, local_path)
        else:
            await download_file_from_latest_tag(repo, remote_path, local_path)
    finally:
        stop.set()
    if not os.path.exists(local_path):
        raise Exception(
            f"Download produced no file at {local_path} for "
            f"{repo}@{ref or 'latest-tag'}:{remote_path}."
        )
    nominal = os.path.getsize(local_path)
    if nominal == 0:
        raise Exception(
            f"Download produced empty file at {local_path} for "
            f"{repo}@{ref or 'latest-tag'}:{remote_path}."
        )
    # Detect sparse / partial parallel downloads. ftruncate sets the nominal
    # size up front; unwritten ranges show up as holes (st_blocks*512 < size).
    # Comparing against the LakeFS-reported object size catches both sparse
    # writes and short-stream truncations that getsize() alone misses.
    if ref:
        expected = await get_object_size(repo, ref, remote_path)
        if expected is not None:
            if nominal != expected:
                raise Exception(
                    f"Download size mismatch for {repo}@{ref}:{remote_path} -> {local_path}: "
                    f"local nominal={nominal}, lakefs={expected}."
                )
            allocated_bytes = os.stat(local_path).st_blocks * 512
            # Allow a small slack for filesystems that report blocks loosely
            # (eg compression, alignment) — sparse-partial files are far below
            # this threshold (~80% range on the failing geoconnex run).
            if allocated_bytes < int(expected * 0.99):
                raise Exception(
                    f"Sparse / partial download for {repo}@{ref}:{remote_path} -> {local_path}: "
                    f"only {allocated_bytes} of {expected} bytes written. "
                    f"One or more byte-range parts did not complete."
                )


@activity.defn
async def resolve_latest_tag(repo: str) -> str:
    """Return the highest semver tag for `repo`. Raises if repo has no tags."""
    tag = await get_latest_tag(repo)
    if not tag:
        raise Exception(f"No tags found on lakefs repo '{repo}'")
    return tag

@activity.defn
async def get_kg_config_from_git(repo_id: str) -> dict:
    # logic from celery.py: kg_config = asyncio.run(KGConfig.from_git()).get_by_repo(lakefs_payload.repository_id)
    # KGConfig.from_git() is async
    kg_config_full = await KGConfig.from_git()
    kg_config = kg_config_full.get_by_repo(repo_id)
    return kg_config.dict()

@activity.defn
async def download_input_files(repo: str, branch: str, extensions: list = None,
                               exclude_files: list = None,
                               exclude_known_extension: list = None,
                               delete_all_files: bool = True,
                               exclude_prefixes: list = None) -> list[str]:
    """Download input files from LakeFS. Returns list of downloaded file paths."""
    logger.info(f"Downloading input files from {repo}@{branch}")
    files = await download_files(
        repo=repo,
        branch=branch,
        extensions=extensions,
        exclude_files=exclude_files,
        exclude_known_extension=exclude_known_extension,
        delete_all_files=delete_all_files,
        exclude_prefixes=exclude_prefixes
    )
    logger.info(f"Downloaded {len(files)} files from {repo}@{branch}")
    return files

@activity.defn
async def upload_output_files(repo: str, root_branch: str,
                              local_files: list[list[str]]) -> dict:
    """Upload output files to LakeFS. Creates a stable branch and commits.
    
    Args:
        repo: LakeFS repository name
        root_branch: Branch to create stable branch from
        local_files: List of [local_path, remote_dir] pairs
    
    Returns:
        {stable_branch_name: str, future_tag: str}
    """
    logger.info(f"Uploading {len(local_files)} files to {repo}@{root_branch}")
    # Convert list-of-lists back to list-of-tuples (JSON serialization)
    file_tuples = [(f[0], f[1]) for f in local_files]
    result = await upload_files(
        repo=repo,
        root_branch=root_branch,
        local_files=file_tuples
    )
    logger.info(f"Uploaded to branch={result['stable_branch_name']}, tag={result['future_tag']}")
    return result

@activity.defn
async def cleanup_local_files(repo: str) -> None:
    """Remove local working directory for a repo after upload."""
    logger.info(f"Cleaning up local files for {repo}")
    clean_up_files(repo)

@activity.defn
async def send_review_email(recipient_email: str, branch_name: str, version: str,
                            repository_name: str, github_pr: str = "",
                            github_branch: str = "") -> None:
    """Send a review email after conversion is complete."""
    logger.info(f"Sending review email for {repository_name} to {recipient_email}")
    mail_canary.send_review_email(
        recipient_email=recipient_email,
        branch_name=branch_name,
        version=version,
        repository_name=repository_name,
        github_pr=github_pr,
        github_branch=github_branch
    )

# s2-builds lakefs repo: extra graphs that ride along with each qlever-index rebuild.
# All files live at the root of the s2-builds repo and are pinned to the highest
# semver tag at workflow start.
S2_LAKEFS_REPO = "s2-builds"
S2_GRAPHS = [
    # (filename in s2-builds, base kg shortname for only_kg filtering, target graph IRI)
    ("sockg-geo.nt.gz",         "sockg",      "https://purl.org/okn/frink/kg/sockg#s2"),
    ("hydrologykg-geo.nt.gz",   "hydrologykg","https://purl.org/okn/frink/kg/hydrologykg#s2"),
    ("ufokn-geo.nt.gz",         "ufokn",      "https://purl.org/okn/frink/kg/ufokn#s2"),
    ("spatialkg-geo.nt.gz",     "spatialkg",  "https://purl.org/okn/frink/kg/spatialkg#s2"),
    ("geoconnex-geo.nt.gz",     "geoconnex",  "https://purl.org/okn/frink/kg/geoconnex#s2"),
    ("sudokn-geosparql.nt.gz",  "sudokn",     "https://purl.org/okn/frink/kg/sudokn#geosparql"),
]

# Drops triples that declare a decimal value (e.g. "311119.0") as xsd:integer.
# qlever's IndexBuilderMain refuses to parse these. The SUDOKN NAICS data has
# them, and any KG that ingests SUDOKN nodes (e.g. secure-chain) inherits them.
_DROP_DECIMAL_AS_INTEGER = r"""| grep -Ev '\.[0-9]+"\^\^<http://www\.w3\.org/2001/XMLSchema#integer>'"""

# Per-shortname pipe suffix appended after `gunzip -c <file>` in the build command.
# Required to match the reference qlever-index invocation.
PER_REPO_INPUT_FILTERS = {
    "spatialkg":          '| grep -v "<http://stko-kwg.geog.ucsb.edu/lod/ontology/cellID>"',
    # "biobricks-aopwiki":  '| tail -n +28',
    # "biobricks-mesh":     '| tail -n +28',
    "sudokn":             _DROP_DECIMAL_AS_INTEGER,
    "securechainkg":      _DROP_DECIMAL_AS_INTEGER,
}

# Overrides for where the source nt file lives in lakefs. Keys may be either
# a kg shortname OR a lakefs repo name — the resolver checks both. Default
# behavior (no override): remote_path="nt/graph.nt.gz", ref=latest semver tag.
# wikidata: file at repo root and we always pull from main (no semver tags).
PER_REPO_LAKEFS_OVERRIDES = {
    "wikidata": {"remote_path": "graph.nt.gz", "ref": "main"},
}


@activity.defn
async def prepare_qlever_job_specs(
    kg_refs: dict,
    s2_tag: str,
    only_kg: list = None,
    state: dict = None,
    s2_commit: str = None,
) -> dict:
    """Build the qlever IndexBuilderMain command + download manifest.

    Refs and tags are resolved by the workflow (resolve_qlever_refs) and
    passed in so every artifact in this build is pinned to a single, known
    snapshot. This function does not hit the network.

    Args:
        kg_refs: {repo_id: {"shortname", "ref", "commit", "remote_path"}}
                 — produced by resolve_qlever_refs.
        s2_tag:  semver tag of the s2-builds repo (e.g. "v0.0.1").
                 Required (s2 graphs always participate).
        only_kg: optional subset of kg shortnames to keep (already applied in
                 kg_refs; passed in only to filter the s2 block).
        state:   qlever state dict (read_qlever_state) — used for per-repo
                 change detection. A repo's file is left off the download
                 manifest when its commit matches state["source_commits"] AND
                 the local file from the last successful build is still on
                 the shared PVC. Whole-build change detection (workflow phase
                 2) only skips the ENTIRE build when nothing anywhere
                 changed; most runs do have some KG change, so without this,
                 every run re-pulled every repo's file regardless of whether
                 that repo changed.
        s2_commit: latest commit of the s2-builds repo at s2_tag, for the
                 same per-repo skip on the s2 graph files.

    Returns:
      - downloads:     [{repo, remote_path, local_path, ref}]
      - build_command: shell string for IndexBuilderMain (writes to /index/)
      - stxxl_memory:  string for --stxxl-memory (already part of build_command)
    """
    import json as _json

    source_root  = app_config.qlever_source_path                  # /shared/qlever-source
    s2_local_dir = f"{source_root}/s2"
    index_dir    = "/index"                                       # mount of per-build output PVC
    stxxl_memory = app_config.qlever_indexer_stxxl_memory
    settings_path = "/qlever/frink-qlever.settings.json"          # configmap mount in qlever-index-job.yaml

    # The settings file is delivered via the job's configmap. We override its
    # content (see configmap_overrides in the workflow) so num-triples-per-batch
    # is config-driven. Too-small a batch on a multi-billion-triple build
    # produces tens of thousands of partial vocabularies; merging that many
    # exhausts fds/threads ("Resource temporarily unavailable"). Bigger
    # batches → far fewer partial vocabs.
    settings_json = _json.dumps({
        "ascii-prefixes-only": False,
        "num-triples-per-batch": app_config.qlever_num_triples_per_batch,
        "parser-integer-overflow-behavior": "overflowing-integers-become-doubles",
    })

    source_commits = (state or {}).get("source_commits", {})

    def _unchanged(repo: str, commit: str, local_path: str) -> bool:
        # ponytail: commit match + file present/non-empty, no checksum. Good
        # enough because state is only written after a build fully succeeds
        # (qlever_index.py phase 7), so a commit match implies the file on
        # the shared PVC is the one that commit produced. Upgrade to a
        # checksum if the PVC ever gets manual/partial edits between runs.
        return (
            commit is not None
            and source_commits.get(repo) == commit
            and os.path.exists(local_path)
            and os.path.getsize(local_path) > 0
        )

    downloads = []
    for repo, meta in kg_refs.items():
        local_path = f"{source_root}/{repo}/graph.nt.gz"
        if not _unchanged(repo, meta["commit"], local_path):
            downloads.append({
                "repo":        repo,
                "remote_path": meta["remote_path"],
                "local_path":  local_path,
                "ref":         meta["ref"],
            })

    for fname, base_shortname, _iri in S2_GRAPHS:
        if only_kg and base_shortname not in only_kg:
            continue
        local_path = f"{s2_local_dir}/{fname}"
        if not _unchanged(S2_LAKEFS_REPO, s2_commit, local_path):
            downloads.append({
                "repo":        S2_LAKEFS_REPO,
                "remote_path": fname,
                "local_path":  local_path,
                "ref":         s2_tag,
            })

    build_cmd_parts = [
        # Raise fd limit (-n) and process/thread limit (-u) before the build:
        # the partial-vocab merge step opens many files and spawns many
        # threads at once. `|| true` so a capped hard-limit doesn't abort.
        f'ulimit -Sn 1048576 || true; ulimit -Su unlimited 2>/dev/null || true; '
        f'mkdir -p {index_dir} && cd {index_dir} && '
        f'IndexBuilderMain -i frink -s {settings_path}'
    ]

    for repo, meta in kg_refs.items():
        shortname = meta["shortname"]
        file_path = f'{source_root}/{repo}/graph.nt.gz'
        pipe_filter = PER_REPO_INPUT_FILTERS.get(shortname, '')
        gunzip_body = f'gunzip -c {file_path}'
        if pipe_filter:
            gunzip_body = f'{gunzip_body} {pipe_filter}'
        build_cmd_parts.append(
            f'-f <({gunzip_body}) -g https://purl.org/okn/frink/kg/{shortname} -F nt'
        )

    for fname, base_shortname, iri in S2_GRAPHS:
        if only_kg and base_shortname not in only_kg:
            continue
        build_cmd_parts.append(
            f'-f <(gunzip -c {s2_local_dir}/{fname}) -g {iri} -F nt'
        )

    build_cmd_parts.append(f'--stxxl-memory {stxxl_memory}')
    return {
        "downloads": downloads,
        "build_command": ' '.join(build_cmd_parts),
        "stxxl_memory": stxxl_memory,
        # Workflow feeds this to run_k8s_job as configmap_overrides so the
        # qlever settings file (mounted from the job configmap) carries the
        # config-driven num-triples-per-batch.
        "configmap_overrides": {settings_path: settings_json},
    }

@activity.defn
async def get_spider_config() -> dict:
    return {
        "ip": config.spider_ip,
        "port": config.spider_port
    }

@activity.defn
async def create_local_dir(dir_path: str, chmod_777: bool = False) -> None:
    """Create a local directory on the worker if it does not exist."""
    logger.info(f"Creating local directory: {dir_path}")
    os.makedirs(dir_path, exist_ok=True)
    if chmod_777:
        os.chmod(dir_path, 0o777)


@activity.defn
async def create_local_file(file_path: str, content: str, append=False) -> None:
    """Create a local file on the worker with the given content."""
    logger.info(f"Creating local file: {file_path}")
    if not append:
        with open(file_path, "w") as f:
            f.write(content)
    else:
        with open(file_path, "a") as f:
            f.write(content)


@activity.defn
async def get_qlever_index_files(qlever_location: str) -> list[list[str]]:
    """Get the generated Qlever index files from the local directory."""
    logger.info(f"Getting Qlever files from: {qlever_location}")
    result = []
    if os.path.exists(qlever_location):
        for f in os.listdir(qlever_location):
            if os.path.isfile(os.path.join(qlever_location, f)):
                result.append([os.path.join(qlever_location, f), "qlever"])
    return result

@activity.defn
async def get_future_tag(repo: str) -> str:
    """Get the next version tag for a repository from LakeFS."""
    logger.info(f"Getting future tag for {repo}")
    return await resolve_future_tag(repo)

@activity.defn
async def get_qlever_storage_size(repo: str, branch: str) -> str:
    """
    Query LakeFS for the size of the QLever directory, add a 10% buffer,
    and return a PVC storage size string (e.g., '15Gi').
    Minimum size is set to 5Gi.
    """
    logger.info(f"Calculating QLever storage size for {repo}@{branch}")
    # Size of the qlever directory in bytes
    size_bytes = await get_lakefs_prefix_size(repo, branch, "qlever/")
    
    # Add 10% buffer
    buffered_size_bytes = size_bytes * 1.10
    
    # Convert to GiB
    size_gib = buffered_size_bytes / (1024**3)
    
    # Ensure minimum 2Gi and round up to next integer
    final_size_gib = max(2, int(size_gib) + 1)

    result = f"{final_size_gib}Gi"
    logger.info(f"Calculated PVC storage size: {result}")
    return result


# ---------------------------------------------------------------------------
# LDF aggregator activities
# ---------------------------------------------------------------------------

def _ldf_sync_image() -> str:
    """Image used by the per-KG sync Job. Falls back to the kace pod image
    if LDF_SYNC_IMAGE is not configured. Reads kace-temporal-worker pod's
    own image at runtime to stay aligned with the deployed kace version."""
    if app_config.ldf_sync_image:
        return app_config.ldf_sync_image
    # Try to read this pod's own image so the sync Job runs the same kace code.
    # This pod is always local; the Job it names runs on the serving cluster, which
    # is fine because the value is just a registry reference. Prefer setting
    # LDF_SYNC_IMAGE explicitly -- introspection degrades silently to :latest.
    try:
        pod_name = os.environ.get("HOSTNAME")
        if pod_name:
            api = clients.core_v1(clients.LOCAL)
            pod = api.read_namespaced_pod(name=pod_name, namespace=clients.namespace(clients.LOCAL))
            return pod.spec.containers[0].image
    except Exception as e:
        logger.warning(f"Could not auto-detect kace image, using fallback: {e}")
    return "containers.renci.org/frink/kace:latest"


def _ldf_sync_env() -> list[dict]:
    """Env vars passed to the sync Job — needs lakefs creds + URL."""
    return [
        {"name": "LAKEFS_URL", "value": app_config.lakefs_url},
        {"name": "LAKEFS_ACCESS_KEY", "value": app_config.lakefs_access_key},
        {"name": "LAKEFS_SECRET_KEY", "value": app_config.lakefs_secret_key},
        {"name": "PYTHONPATH", "value": "/apps/src"},
        {"name": "LOCAL_DATA_DIR", "value": "/tmp"},
        {"name": "K8S_NAMESPACE", "value": clients.namespace(clients.REMOTE)},
    ]


@activity.defn
async def fetch_all_kgs() -> list[dict]:
    """Returns list of {repo, shortname, hdt_path} for every registry KG with
    a lakefs repo."""
    kg_config = await KGConfig.from_git()
    out = []
    for kg in kg_config.kgs:
        if not kg.frink_options or not kg.frink_options.lakefs_repo or not kg.shortname:
            continue
        out.append({
            "repo": kg.frink_options.lakefs_repo,
            "shortname": kg.shortname,
            "hdt_path": "hdt",
        })
    return out


@activity.defn
async def get_lakefs_latest_commit_activity(repo: str, ref: str = "main") -> str:
    return await get_latest_commit(repo, ref)


@activity.defn
async def resolve_kg_ref(repo: str) -> dict:
    """Pick the ref to sync from. Prefer the highest existing tag for a stable
    snapshot; fall back to main HEAD if no tags. Always also returns the
    underlying commit ID for change-detection."""
    tag = await get_latest_tag(repo)
    ref = tag if tag else "main"
    commit = await get_latest_commit(repo, ref)
    return {"ref": ref, "tag": tag, "commit": commit}


def kg_selected(shortname: str, repo: str, only_kg: list = None) -> bool:
    """Does this KG match an `only_kg` subset filter?

    Accepts EITHER the registry shortname or the lakeFS repo id, because the two
    differ for several KGs (dreamkg / dream-kg, spoke-genelab-kg / ...) and the
    caller has no way to know which one this code wanted. Matching only one of
    them silently selected nothing, and the build then ran an indexer with no
    input files -- which fails deep inside QLever with an assertion rather than
    saying "your filter matched nothing".
    """
    if not only_kg:
        return True
    wanted = {str(k).strip().lower() for k in only_kg}
    return (shortname or "").lower() in wanted or (repo or "").lower() in wanted


@activity.defn
async def resolve_qlever_refs(only_kg: list = None, ref_overrides: dict = None) -> dict:
    """Resolve the ref+commit for every lakefs repo that feeds the federated
    qlever index. Each KG uses its latest semver tag (falling back to 'main'
    if no tags), except wikidata which always tracks 'main' (override). The
    s2-builds repo is always pinned to its latest semver tag.

    For every KG, an `objects/stat` pre-flight is performed against the
    chosen ref + remote_path. KGs whose source object is missing are dropped
    from `kg_refs` and accumulated in `skipped` so the workflow can Slack-
    report them without failing the build.

    Returns:
      {
        "kg_refs":  {repo_id: {"shortname", "ref", "commit", "remote_path"}},
        "skipped":  [{"repo", "shortname", "ref", "remote_path", "reason"}],
        "s2_repo":  str,
        "s2_tag":   str,
        "s2_commit": str,
      }
    """
    kg_config = await KGConfig.from_git()
    skip_repos = {'semopenalex'}
    # ref_overrides is the caller's per-run pin (the weekly build points
    # okn-void at its freshly-built, not-yet-tagged stable branch); it wins
    # over the static table.
    overrides = {**PER_REPO_LAKEFS_OVERRIDES, **(ref_overrides or {})}

    kg_refs: dict = {}
    skipped: list = []
    for kg in kg_config.kgs:
        if not (kg.frink_options and kg.frink_options.lakefs_repo and kg.shortname):
            continue
        if kg.shortname in skip_repos:
            continue
        repo_id = kg.frink_options.lakefs_repo
        if not kg_selected(kg.shortname, repo_id, only_kg):
            continue
        repo = repo_id
        # Override lookup tries shortname first, then lakefs_repo. Lets the
        # dict be keyed however a future contributor finds clearest.
        override = overrides.get(kg.shortname) or overrides.get(repo) or {}
        if "ref" in override:
            ref = override["ref"]
        else:
            tag = await get_latest_tag(repo)
            ref = tag if tag else "main"
        remote_path = override.get("remote_path", "nt/graph.nt.gz")

        # Pre-flight: skip (don't fail) if the source file is missing.
        try:
            exists = await object_exists(repo, ref, remote_path)
        except Exception as e:
            exists = False
            reason = f"stat failed: {e}"
        else:
            reason = "object not found"

        if not exists:
            logger.warning(f"Skipping {kg.shortname} ({repo}@{ref}:{remote_path}) — {reason}")
            skipped.append({
                "repo":        repo,
                "shortname":   kg.shortname,
                "ref":         ref,
                "remote_path": remote_path,
                "reason":      reason,
            })
            continue

        commit = await get_latest_commit(repo, ref)
        kg_refs[repo] = {
            "shortname":   kg.shortname,
            "ref":         ref,
            "commit":      commit,
            "remote_path": remote_path,
        }

    # Wikidata is not in okn-registry kgs.yaml with frink-options (entry has
    # no `frink-options` block), so the loop above drops it. Inject it
    # explicitly using the same path/ref defaults as PER_REPO_LAKEFS_OVERRIDES
    # so the federated index always covers it.
    wikidata_repo = "wikidata"
    wikidata_shortname = "wikidata"
    if kg_selected(wikidata_shortname, wikidata_repo, only_kg):
        wd_override = PER_REPO_LAKEFS_OVERRIDES.get(wikidata_shortname) or {}
        wd_ref = wd_override.get("ref", "main")
        wd_remote_path = wd_override.get("remote_path", "graph.nt.gz")
        try:
            wd_exists = await object_exists(wikidata_repo, wd_ref, wd_remote_path)
        except Exception as e:
            wd_exists = False
            wd_reason = f"stat failed: {e}"
        else:
            wd_reason = "object not found"
        if wd_exists:
            wd_commit = await get_latest_commit(wikidata_repo, wd_ref)
            kg_refs[wikidata_repo] = {
                "shortname":   wikidata_shortname,
                "ref":         wd_ref,
                "commit":      wd_commit,
                "remote_path": wd_remote_path,
            }
        else:
            logger.warning(f"Skipping {wikidata_shortname} ({wikidata_repo}@{wd_ref}:{wd_remote_path}) — {wd_reason}")
            skipped.append({
                "repo":        wikidata_repo,
                "shortname":   wikidata_shortname,
                "ref":         wd_ref,
                "remote_path": wd_remote_path,
                "reason":      wd_reason,
            })

    s2_tag = await get_latest_tag(S2_LAKEFS_REPO)
    if not s2_tag:
        raise Exception(f"No tags on '{S2_LAKEFS_REPO}' repo; cannot pin s2 sources")
    s2_commit = await get_latest_commit(S2_LAKEFS_REPO, s2_tag)
    return {
        "kg_refs":   kg_refs,
        "skipped":   skipped,
        "s2_repo":   S2_LAKEFS_REPO,
        "s2_tag":    s2_tag,
        "s2_commit": s2_commit,
    }


@activity.defn
async def read_qlever_state() -> dict:
    from k8s import qlever_state
    return qlever_state.read_state()


@activity.defn
async def write_qlever_state(state: dict) -> None:
    from k8s import qlever_state
    qlever_state.write_state(state)


@activity.defn
async def create_qlever_index_pvc(build_id: str, image: str, cluster: str = "local") -> str:
    from k8s import qlever_pvc
    remote = clients.effective(cluster) == clients.REMOTE
    storage_class = (app_config.qlever_index_serving_storage_class if remote
                     else app_config.qlever_index_pvc_storage_class)
    size = (app_config.qlever_index_serving_pvc_size if remote else "") or app_config.qlever_index_pvc_size
    return qlever_pvc.create_index_pvc(build_id, image, cluster=cluster,
                                       storage_class=storage_class, size=size)


def _index_bucket_env() -> dict:
    """s5cmd talks to the transfer bucket over the S3 API (GCS supports it with
    HMAC keys), so the same three vars work in both directions."""
    return {
        "BUCKET_ENDPOINT": app_config.qlever_index_bucket_endpoint,
        "AWS_ACCESS_KEY_ID": app_config.qlever_index_bucket_access_key,
        "AWS_SECRET_ACCESS_KEY": app_config.qlever_index_bucket_secret_key,
    }


@activity.defn
async def submit_qlever_index_upload(build_id: str, pvc_name: str) -> str:
    """Ship a finished index off the build cluster into the transfer bucket.

    The index is built where compute is cheap and served where the endpoint is,
    which are no longer the same cluster. An RWO PVC cannot span clusters, so the
    bytes travel through object storage: upload here, download on the serving
    side (`submit_qlever_index_download`). Returns "" when no bucket is
    configured, i.e. single-cluster mode, where the build PVC *is* the serving
    PVC and nothing needs to move.
    """
    if not app_config.qlever_index_bucket:
        logger.info("No qlever_index_bucket configured; skipping index upload (single-cluster mode).")
        return ""

    dest = f"s3://{app_config.qlever_index_bucket}/{build_id}/"
    # --sp preserves nothing we need; a plain recursive cp of the index dir is
    # enough, and s5cmd retries transport errors on its own.
    script = (
        "set -e\n"
        f'/s5cmd --endpoint-url "$BUCKET_ENDPOINT" cp "/index/*" "{dest}"\n'
        f'echo "{build_id}" > /tmp/done\n'
        f'/s5cmd --endpoint-url "$BUCKET_ENDPOINT" cp /tmp/done "s3://{app_config.qlever_index_bucket}/{build_id}.complete"\n'
    )
    job_name = f"qlever-index-upload-{build_id}"[:63].rstrip("-")
    JobMan(cluster=clients.LOCAL).run_job(
        job_type="qlever-fetch-job",
        job_name=job_name,
        repo="qlever-index",
        branch=build_id,
        command=["/bin/sh", "-c", script],
        resources={"requests": {"cpu": "2", "memory": "2Gi"},
                   "limits": {"cpu": "2", "memory": "2Gi"}},
        env_vars=_index_bucket_env(),
        extra_pvcs=[{"name": "index", "claim": pvc_name, "mount_path": "/index", "read_only": True}],
    )
    logger.info(f"Submitted index upload job {job_name} -> {dest}")
    return job_name


@activity.defn
async def submit_qlever_index_download(build_id: str, pvc_name: str) -> str:
    """Pull a build out of the transfer bucket onto the serving cluster's PVC.

    Mirror of `submit_qlever_index_upload`. The `.complete` marker written by the
    uploader is checked first so a half-finished upload can never be served, and
    a local marker makes a repeat run (e.g. rollback to a build already on disk)
    finish in seconds instead of re-pulling terabytes.
    """
    if not app_config.qlever_index_bucket:
        logger.info("No qlever_index_bucket configured; skipping index download (single-cluster mode).")
        return ""

    bucket = app_config.qlever_index_bucket
    script = (
        "set -e\n"
        "if [ -f /index/.fetch-complete ]; then echo 'index already present'; exit 0; fi\n"
        f'/s5cmd --endpoint-url "$BUCKET_ENDPOINT" cat "s3://{bucket}/{build_id}.complete" > /dev/null\n'
        f'/s5cmd --endpoint-url "$BUCKET_ENDPOINT" cp "s3://{bucket}/{build_id}/*" /index/\n'
        "chmod -R 777 /index\n"
        "touch /index/.fetch-complete\n"
    )
    job_name = f"qlever-index-download-{build_id}"[:63].rstrip("-")
    JobMan(cluster=clients.REMOTE).run_job(
        job_type="qlever-fetch-job",
        job_name=job_name,
        repo="qlever-index",
        branch=build_id,
        command=["/bin/sh", "-c", script],
        resources={"requests": {"cpu": "2", "memory": "2Gi"},
                   "limits": {"cpu": "2", "memory": "2Gi"}},
        env_vars=_index_bucket_env(),
        extra_pvcs=[{"name": "index", "claim": pvc_name, "mount_path": "/index"}],
    )
    logger.info(f"Submitted index download job {job_name} for build {build_id}")
    return job_name


@activity.defn
async def gc_qlever_index_pvcs(state: dict, now_iso: str, cluster: str = "local") -> dict:
    from k8s import qlever_pvc
    return qlever_pvc.gc_index_pvcs(state, now_iso, cluster=cluster)


@activity.defn
async def read_ldf_state() -> dict:
    return ldf_server_manager.read_state_configmap()


@activity.defn
async def write_ldf_state(commits: dict) -> None:
    ldf_server_manager.apply_state_configmap(commits)


@activity.defn
async def ensure_ldf_pvc() -> None:
    ldf_server_manager.apply_pvc()


@activity.defn
async def submit_ldf_sync_job(repo: str, ref: str, shortname: str, hdt_path: str = "hdt") -> str:
    image = _ldf_sync_image()
    env = _ldf_sync_env()
    return ldf_server_manager.submit_sync_job(
        repo=repo, ref=ref, shortname=shortname,
        image=image, env_pairs=env, hdt_path=hdt_path,
    )


@activity.defn
async def wait_ldf_sync_job(job_name: str, timeout_seconds: int = 7200) -> bool:
    # Run the blocking watch in a thread to avoid blocking the asyncio loop.
    return await asyncio.to_thread(
        ldf_server_manager.wait_for_job, job_name, timeout_seconds
    )


@activity.defn
async def apply_ldf_config_and_rollout() -> str:
    """Renders the LDF config-map (datasource list) from current registry +
    extras, applies it, and patches the deployment annotation to trigger a
    rolling restart. Returns the new config hash."""
    kg_config = await KGConfig.from_git()
    datasources = ldf_server_manager.build_datasources(kg_config)
    config_hash = ldf_server_manager.compute_config_hash(datasources)
    # Apply config-map
    ldf_server_manager.create_or_update_configmap_k8s({
        "kg_name": "all",
        "host_name": app_config.ldf_host_name,
        "kg_config": kg_config,
    })
    # Apply / create deployment with current hash
    ldf_server_manager.create_or_update_deployment({
        "config_hash": config_hash,
        "host_name": app_config.ldf_host_name,
    })
    # Apply service if not present
    try:
        ldf_server_manager.create_or_update_service({})
    except Exception as e:
        logger.warning(f"LDF service apply skipped: {e}")
    # Apply route (gateway HTTPRoute + HealthCheckPolicy, or Ingress)
    route_params = {"host_name": app_config.ldf_host_name}
    if app_config.networking_mode == "gateway":
        ldf_server_manager.create_or_update_httproute(route_params)
        ldf_server_manager.create_or_update_healthcheck(route_params)
    else:
        ldf_server_manager.create_or_update_ingress(route_params)
    # Force a rolling restart by re-patching annotation (idempotent)
    ldf_server_manager.rolling_restart(config_hash)
    return config_hash


# ── QLever federation server (/federation) ────────────────────────────────
@activity.defn
async def resolve_qlever_federation_build_id(use_previous: bool = False, build_id: str = None) -> dict:
    """Pick which index PVC to mount at /federation.

    Precedence:
      1. explicit `build_id` arg if non-empty
      2. `build_id_previous` if `use_previous=True`
      3. `build_id_serving`

    Returns {"build_id", "pvc_name", "image", "source": "explicit|previous|serving"}.
    Raises if the chosen build_id is empty or its PVC does not exist.
    """
    from k8s import qlever_state, qlever_pvc
    from kubernetes import client
    from kubernetes.client.rest import ApiException

    state = qlever_state.read_state()
    if build_id:
        source = "explicit"
        chosen = build_id
    elif use_previous:
        source = "previous"
        chosen = state.get("build_id_previous")
    else:
        source = "serving"
        chosen = state.get("build_id_serving")
    if not chosen:
        raise RuntimeError(
            f"No build_id available for federation deploy (source={source}, state={state})."
        )
    pvc_name = qlever_pvc.pvc_name(chosen)
    # With a transfer bucket configured the serving PVC does not exist yet -- the
    # staging step downstream creates and fills it. Only demand it up front in
    # single-cluster mode, where build and serving PVC are the same object.
    if not app_config.qlever_index_bucket:
        api = clients.core_v1(clients.REMOTE)
        try:
            api.read_namespaced_persistent_volume_claim(
                name=pvc_name, namespace=clients.namespace(clients.REMOTE))
        except ApiException as e:
            if e.status == 404:
                raise RuntimeError(f"Build PVC {pvc_name} not found for build_id={chosen}.")
            raise
    image = state.get("image") or app_config.qlever_image
    return {
        "build_id":          chosen,
        "pvc_name":          pvc_name,
        "image":             image,
        "source":            source,
        "federation_prefix": app_config.qlever_federation_prefix,
    }


@activity.defn
async def deploy_qlever_federation(build_id: str, pvc_name: str, image: str) -> dict:
    """Apply the federated qlever-server Deployment/Service/HTTPRoute/HealthCheck/BackendPolicy.

    The Deployment uses `strategy: Recreate` so the old pod releases the prior
    PVC before the new pod tries to mount it (RWO PVC = at-most-one-pod).
    Service + HTTPRoute names are stable across rollovers, so external clients
    never see the backendRef change.
    """
    from k8s import qlever_federation_server_manager

    memory = app_config.qlever_federation_memory
    cpu = app_config.qlever_federation_cpu

    total_mib = _memory_str_to_mib(memory)
    cache_mib = int(total_mib * app_config.qlever_federation_cache_pct)
    entry_mib = max(cache_mib // 4, 1)
    # -m is the query-processing budget, not the cache: it was previously tied to
    # cache_pct, which sized the federated server's working memory off a number
    # meant for the result cache. Clamped to the pod limit so a smaller
    # qlever_federation_memory cannot promise qlever more than the cgroup allows.
    mem_max_mib = min(_memory_str_to_mib(app_config.qlever_federation_mem_max), total_mib)
    # -s: see deploy_qlever. Federation is not behind the KEDA interceptor, so
    #     only the GCPBackendPolicy 3600s sits above it. Do not also put -s or -m
    #     in qlever_federation_extra_args -- boost rejects a repeated option.
    qlever_args = ["-m", f"{mem_max_mib}M", "-c", f"{cache_mib}M", "-e", f"{entry_mib}M", "-s", "300s"]
    if app_config.qlever_federation_extra_args:
        qlever_args.extend(app_config.qlever_federation_extra_args)

    parameters = {
        "build_id":           build_id,
        "pvc_name":           pvc_name,
        "qlever_image":       image,
        "index_basename":     app_config.qlever_federation_index_basename,
        "federation_prefix":  app_config.qlever_federation_prefix,
        "host_name":          app_config.frink_address.replace("https://", "").replace("http://", "").rstrip("/"),
        "throttle_enabled":   app_config.throttle_enabled,
        "throttle_service":   app_config.throttle_service,
        "throttle_port":      app_config.throttle_port,
        "cpu":                cpu,
        "memory":             memory,
        "qlever_args":        qlever_args,
    }
    annotations = {
        "kace.frink/build-id":  build_id,
        "kace.frink/index-pvc": pvc_name,
    }
    resources = {
        "requests": {"cpu": cpu, "memory": memory},
        "limits":   {"cpu": cpu, "memory": memory},
    }

    logger.info(f"Deploying federated qlever-server build_id={build_id} pvc={pvc_name}")
    qlever_federation_server_manager.create_all(
        parameters=parameters,
        annotations=annotations,
        resources=resources,
    )

    server_up = qlever_federation_server_manager.wait_for_services_to_be_running(
        parameters=parameters,
        annotations=annotations,
        max_retries=12,
        initial_delay=5.0,
    )
    if not server_up:
        raise Exception(f"Federation qlever-server did not become healthy (build_id={build_id}).")

    return {"build_id": build_id, "pvc": pvc_name, "deployment": "frink-federation-qlever-server"}


# ── okn-void release cycle ──────────────────────────────────────────────────
# Every KG conversion pushes its void.nt into okn-void's stable_vX_Y_Z branch
# (the repo's *next* tag). Getting those voids served takes three steps that
# used to be manual: merge that branch to main (fires okn-void's own
# post-merge action -> /convert_to_hdt), wait for the build, tag it (fires
# post-create-tag -> /handle_tag_creation, which deploys the void endpoint).
# The weekly federated build drives the first two so its index carries fresh
# voids; the federation rollover drives the tag, so the void endpoint flips at
# the same moment the federated index does.

# okn-void's lakefs-action-hdt.yaml triggers on post-merge to `main`.
VOID_MAIN_BRANCH = "main"
_STABLE_BRANCH_RE = re.compile(r'^stable_v(\d+)_(\d+)_(\d+)$')


def void_stable_version(branch: str) -> str:
    """'stable_v0_0_15' -> 'v0.0.15'. Empty string for any other branch."""
    m = _STABLE_BRANCH_RE.fullmatch((branch or '').strip())
    return f"v{m.group(1)}.{m.group(2)}.{m.group(3)}" if m else ''


def newest_void_stable(branches: list) -> tuple:
    """Highest-versioned stable_v* branch as (branch, version), or ('', '')."""
    pairs = [(b, void_stable_version(b)) for b in branches or []]
    pairs = [p for p in pairs if p[1]]
    if not pairs:
        return '', ''
    return max(pairs, key=lambda p: tuple(int(n) for n in p[1].lstrip('v').split('.')))


def void_build_ready(void_nt_text: str, version: str) -> bool:
    """True iff void/void.nt was built for `version`.

    Same condition okn-void's pre-create-tag lua hook enforces, checked here so
    a tag we create can never be rejected by it. The stable branch is cut from
    main, which still carries the *previous* release's void/void.nt -- so
    presence alone proves nothing; the pav:version triple is the proof.
    """
    return bool(void_nt_text) and f'<http://purl.org/pav/version> "{version}"' in void_nt_text


@activity.defn
async def sync_void_repo() -> dict:
    """Merge okn-void's newest stable_v* branch into main.

    The merge is what starts the void conversion: lakeFS fires okn-void's
    post-merge webhook at /convert_to_hdt, which rebuilds hdt/nt/qlever from
    every KG's void.nt and commits the artifacts back onto that same stable
    branch (its version is not tagged yet, so upload_files reuses it).

    Returns {} when there is nothing to sync -- no stable branch, or its
    version is already tagged (i.e. released).
    """
    repo = app_config.void_repo.split(':')[0]
    branch, version = newest_void_stable(await list_branches(repo))
    if not branch:
        logger.info(f"{repo}: no stable_v* branch; nothing to sync")
        return {}
    if version in await list_tags(repo):
        logger.info(f"{repo}: {version} already tagged; nothing to sync")
        return {}

    merged = None
    if await refs_differ(repo, VOID_MAIN_BRANCH, branch):
        merged = await merge_branch(repo, branch, VOID_MAIN_BRANCH)
        logger.info(f"{repo}: merged {branch} into {VOID_MAIN_BRANCH} ({merged})")
    else:
        # Already merged (a re-run, or a human did it). The conversion it
        # triggered may still be running, so we still wait for artifacts.
        logger.info(f"{repo}: {branch} already in {VOID_MAIN_BRANCH}; skipping merge")

    return {"repo": repo, "stable_branch": branch, "version": version, "merge_commit": merged or ''}


@activity.defn
async def wait_void_artifacts(sync: dict, timeout_seconds: int = 14400, poll_seconds: int = 60) -> bool:
    """Poll until okn-void's conversion has committed artifacts for this
    version onto its stable branch. False on timeout (caller warns and builds
    the federated index against the previous void release).
    """
    repo, branch, version = sync["repo"], sync["stable_branch"], sync["version"]
    deadline = asyncio.get_event_loop().time() + timeout_seconds
    while True:
        text = await read_object_text(repo, branch, "void/void.nt")
        if void_build_ready(text, version):
            logger.info(f"{repo}@{branch}: artifacts for {version} are ready")
            return True
        if asyncio.get_event_loop().time() >= deadline:
            logger.warning(f"{repo}@{branch}: no {version} artifacts after {timeout_seconds}s")
            return False
        activity.heartbeat({"repo": repo, "branch": branch, "version": version})
        await asyncio.sleep(poll_seconds)


@activity.defn
async def tag_void_build() -> str:
    """Tag okn-void's newest built stable branch, which fires its
    post-create-tag action -> /handle_tag_creation (void endpoint + LDF).

    Idempotent and self-guarding: returns "" when there is no stable branch,
    when the version is already tagged, or when the branch does not carry
    artifacts built for that version.
    """
    repo = app_config.void_repo.split(':')[0]
    branch, version = newest_void_stable(await list_branches(repo))
    if not branch:
        return ''
    if version in await list_tags(repo):
        logger.info(f"{repo}: {version} already tagged")
        return ''
    if not void_build_ready(await read_object_text(repo, branch, "void/void.nt"), version):
        logger.warning(f"{repo}@{branch}: not built for {version}; refusing to tag")
        return ''
    if not await create_tag(repo, version, branch):
        return ''
    logger.info(f"{repo}: tagged {version} at {branch}")
    return version


# ---------------------------------------------------------------------------
# kgf-rs bundle flow: KgfBuildWorkflow (/convert_kgf) and
# KgfDeploymentWorkflow (/handle_tag_creation_kgf).
#
# The bucket follows kgf-rs deploy/gke/publish.sh: a version lives at
# {shortname}/{tag}/ and is published by a {shortname}/{tag}.complete marker
# written last. The server pod's sync sidecar mirrors only marked versions into
# /bundles, and the server never rescans, so a new version needs a restart
# once the mirror has landed.
# ---------------------------------------------------------------------------
KGF_BUNDLE_ROOT = "/bundles"          # the sidecar's mirror inside the server pod
KGF_SYNC_CONTAINER = "sync"
KGF_SMALL_JOB = {"requests": {"cpu": "1", "memory": "1Gi"},
                 "limits": {"cpu": "2", "memory": "2Gi"}}
# The kgf image's USER. It writes data.hdt 0600, and the work PVC squashes root
# to nobody, so only this uid can read the bundle back for the upload.
KGF_IMAGE_USER = {"run_as_user": 10001, "run_as_group": 999}


def _kgf_bucket_job(job_name: str, repo: str, ref: str, script: str) -> str:
    """An s5cmd Job on the build cluster, which mounts the work PVC at /mnt/repo.
    Same s5cmd image as the qlever index transfer, with KACE's kgf writer key."""
    if not (app_config.kgf_bucket_access_key and app_config.kgf_bucket_secret_key):
        # Without a key s5cmd hunts for cloud credentials and hangs instead of failing.
        raise ApplicationError("no kgf bucket writer key: set KGF_BUCKET_ACCESS_KEY / "
                               "KGF_BUCKET_SECRET_KEY (helm kgfBucket.secretName)",
                               non_retryable=True)
    JobMan(cluster=clients.LOCAL).run_job(
        job_type="qlever-fetch-job",
        job_name=job_name,
        repo=repo,
        branch=ref,
        command=["/bin/sh", "-c", script],
        resources=KGF_SMALL_JOB,
        env_vars={
            "BUCKET_ENDPOINT": app_config.kgf_bucket_endpoint,
            "AWS_ACCESS_KEY_ID": app_config.kgf_bucket_access_key,
            "AWS_SECRET_ACCESS_KEY": app_config.kgf_bucket_secret_key,
        },
        pod_security_context=KGF_IMAGE_USER,
    )
    logger.info(f"Submitted {job_name}")
    return job_name


@activity.defn
async def prepare_kgf_build(kg: dict, repo: str, commit: str, tag: str, inputs: list,
                            local_dir: str, working_dir: str, memory_limit: str) -> list:
    """Write the `kgf build` config onto the work PVC; return the Job args.

    `local_dir` and `working_dir` are the same directory as the worker and the
    Job pod see it. The config is a file there rather than the job template's
    ConfigMap because JobMan names that ConfigMap per job TYPE: two KGs building
    at once would overwrite each other's config before their pods start.

    A registry entry kgf-rs refuses fails here, before any Job runs.
    """
    try:
        doc = kgf_config.render(kg, f"{working_dir}/kgf/prefixes.yaml",
                                {"memory_limit": memory_limit,
                                 "temp_dir": f"{working_dir}/kgf/tmp"})
    except ValueError as e:
        raise ApplicationError(str(e), non_retryable=True)

    async with httpx.AsyncClient(timeout=60, follow_redirects=True) as http:
        r = await http.get(app_config.kgf_prefixes_url)
        r.raise_for_status()
        prefixes = r.text

    shortname = kg["shortname"]
    kgf_dir = f"{local_dir}/kgf"
    for d in (kgf_dir, f"{kgf_dir}/tmp", f"{kgf_dir}/out", f"{kgf_dir}/out/{shortname}"):
        os.makedirs(d, exist_ok=True)
        # The kgf image runs as uid 10001, not as the worker that made these.
        os.chmod(d, 0o777)
    with open(f"{kgf_dir}/prefixes.yaml", "w") as f:
        f.write(prefixes)
    with open(f"{kgf_dir}/build.yaml", "w") as f:
        yaml.safe_dump(doc, f, sort_keys=False)

    return kgf_config.build_args(
        config_path=f"{working_dir}/kgf/build.yaml",
        out=f"{working_dir}/kgf/out/{shortname}/{tag}",
        inputs=inputs,
        version=tag,
        source_url=f"lakefs://{repo}/{commit}",
        builder_image=app_config.kgf_image,
    )


@activity.defn
async def submit_kgf_bundle_upload(repo: str, commit: str, shortname: str, tag: str,
                                   bundle_dir: str) -> str:
    """Copy a built bundle to s3://{kgf_bucket}/{shortname}/{tag}/ WITHOUT the
    marker: nothing is served until the tag's deploy writes it. Refuses a
    version that is already published (published versions are immutable)."""
    dest = f"s3://{app_config.kgf_bucket}/{shortname}/{tag}"
    script = (
        "set -e\n"
        f'if /s5cmd --endpoint-url "$BUCKET_ENDPOINT" ls "{dest}.complete" >/dev/null 2>&1; then\n'
        f'  echo "{shortname}/{tag} is already published; refusing to overwrite it" >&2; exit 1\n'
        "fi\n"
        f'/s5cmd --endpoint-url "$BUCKET_ENDPOINT" cp "{bundle_dir}/*" "{dest}/"\n'
    )
    return _kgf_bucket_job(kgf_config.job_name("kgf-upload", repo, tag), repo, commit, script)


@activity.defn
async def write_kgf_pointer(repo: str, commit: str, tag: str, shortname: str,
                            local_bundle_dir: str, local_dir: str) -> dict:
    """Commit kgf/bundle.json to stable_{tag}, cut from the built commit.

    The tag guard checks its `version`; the deploy reads its `location`.
    Returns upload_files' {stable_branch_name, future_tag}.

    ponytail: if stable_{tag} already exists (a run that failed before tagging),
    upload_files reuses it, so the tag's lakeFS snapshot is that older cut. The
    pointer's `source` still names the commit the bundle was built from; reset
    the branch first if the snapshot itself must match.
    """
    with open(f"{local_bundle_dir}/manifest.json") as f:
        manifest = json.load(f)
    if (manifest.get("id"), manifest.get("version")) != (shortname, tag):
        raise ApplicationError(
            f"bundle manifest says {manifest.get('id')} {manifest.get('version')}, "
            f"expected {shortname} {tag}", non_retryable=True)
    # upload_files re-resolves the version; if someone tagged meanwhile it would
    # land on a different stable branch than the bundle was built for.
    now = await resolve_future_tag(repo)
    if now != tag:
        raise ApplicationError(
            f"{repo}: next version moved from {tag} to {now} during the build "
            f"(tagged by hand meanwhile?); not publishing", non_retryable=True)

    doc = kgf_config.pointer(shortname, tag, app_config.kgf_bucket,
                             f"lakefs://{repo}/{commit}", app_config.kgf_image, manifest)
    path = f"{local_dir}/kgf/bundle.json"
    with open(path, "w") as f:
        json.dump(doc, f, indent=2)
    result = await upload_files(repo=repo, root_branch=commit,
                                local_files=[(path, os.path.dirname(kgf_config.POINTER_PATH))])
    if result["future_tag"] != tag:
        raise ApplicationError(f"{repo}: uploaded to {result['stable_branch_name']}, "
                               f"expected the branch for {tag}", non_retryable=True)
    return result


@activity.defn
async def create_release_tag(repo: str, tag: str, ref: str) -> str:
    """Tag `ref`. lakeFS runs the pre-create-tag guard (which refuses a commit
    without a matching kgf/bundle.json or void.nt) and then the post-create-tag
    action that deploys."""
    if not await create_tag(repo, tag, ref):
        raise ApplicationError(f"{repo}: tag {tag} already exists; not re-tagging",
                               non_retryable=True)
    logger.info(f"{repo}: tagged {tag} at {ref}")
    return tag


@activity.defn
async def notify_owners_github(repo: str, shortname: str, handles: list, commit: str,
                               step: str, error_text: str, workflow_id: str) -> str:
    """Open (or comment on) a GitHub issue @-mentioning the KG's owners.
    Returns the issue URL, or "" when there is nobody or no token to do it with."""
    if not (handles and app_config.gh_token and app_config.owner_issue_repo):
        logger.info(f"{repo}: no GitHub handles/token/repo; owner issue skipped")
        return ""
    title = issue_title(shortname, step)
    body = issue_body(handles, repo, commit, step, error_text, workflow_id)
    url = await asyncio.to_thread(
        _with_github, lambda http: open_or_comment(http, app_config.owner_issue_repo, title, body))
    logger.info(f"{repo}: owners notified at {url}")
    return url


@activity.defn
async def close_owner_issues(shortname: str, tag: str) -> list:
    """A good build closes the KG's open failure issues, so owners see their fix
    worked. Returns the closed issue URLs."""
    if not (app_config.gh_token and app_config.owner_issue_repo):
        return []
    comment = f"Fixed: {shortname} {tag} built and tagged. Closing."
    closed = await asyncio.to_thread(
        _with_github, lambda http: close_resolved(http, app_config.owner_issue_repo, shortname, comment))
    if closed:
        logger.info(f"{shortname}: closed {closed}")
    return closed


def _with_github(fn):
    with httpx.Client(timeout=30, headers={
        "Authorization": f"Bearer {app_config.gh_token}",
        "Accept": "application/vnd.github+json",
    }) as http:
        return fn(http)


@activity.defn
async def read_kgf_pointer(repo: str, tag: str) -> dict:
    """kgf/bundle.json at the tag. Missing means the tag was not made by the
    kgf build (a hand tag, or the HDT flow), so there is nothing to deploy."""
    text = await read_object_text(repo, tag, kgf_config.POINTER_PATH)
    if text is None:
        raise ApplicationError(
            f"{repo}@{tag} has no {kgf_config.POINTER_PATH}: not a kgf build "
            f"(tagged by hand, or by the HDT flow?); nothing deployed", non_retryable=True)
    doc = json.loads(text)
    if doc.get("version") != tag:
        raise ApplicationError(f"{repo}@{tag}: {kgf_config.POINTER_PATH} is for "
                               f"{doc.get('version')}", non_retryable=True)
    return doc


@activity.defn
async def submit_kgf_publish_marker(shortname: str, tag: str) -> str:
    """Write {shortname}/{tag}.complete, after checking the bundle's manifest is
    in the bucket. This marker IS the publication: the sidecar starts mirroring."""
    base = f"s3://{app_config.kgf_bucket}/{shortname}/{tag}"
    script = (
        "set -e\n"
        f'/s5cmd --endpoint-url "$BUCKET_ENDPOINT" ls "{base}/manifest.json"\n'
        f'echo "{tag}" > /tmp/done\n'
        f'/s5cmd --endpoint-url "$BUCKET_ENDPOINT" cp /tmp/done "{base}.complete"\n'
    )
    return _kgf_bucket_job(kgf_config.job_name("kgf-publish", shortname, tag), shortname, tag, script)


def _kgf_server_pod(cluster: str) -> str:
    ns = clients.namespace(cluster)
    dep = clients.apps_v1(cluster).read_namespaced_deployment(app_config.kgf_deployment, ns)
    selector = ",".join(f"{k}={v}" for k, v in dep.spec.selector.match_labels.items())
    for pod in clients.core_v1(cluster).list_namespaced_pod(ns, label_selector=selector).items:
        if pod.status.phase == "Running" and not pod.metadata.deletion_timestamp:
            return pod.metadata.name
    return ""


def _kgf_on_disk(cluster: str, pod: str, path: str) -> bool:
    """`test -d` in the sync sidecar, as publish.sh does. The sidecar renames a
    version into place only once its copy completes, so existing == complete."""
    resp = k8s_stream(clients.core_v1(cluster).connect_get_namespaced_pod_exec,
                      pod, clients.namespace(cluster), container=KGF_SYNC_CONTAINER,
                      command=["test", "-d", path], stdout=True, stderr=True,
                      stdin=False, tty=False, _preload_content=False)
    try:
        resp.run_forever(timeout=30)
        return resp.returncode == 0
    finally:
        resp.close()


@activity.defn
async def wait_kgf_mirrored(shortname: str, tag: str, timeout_seconds: int = 5400,
                            poll_seconds: int = 15) -> None:
    """Block until the server pod's sidecar has mirrored the version. Restarting
    before that would put the server in front of a fetch it cannot see the end
    of. Default timeout matches publish.sh's KGF_WAIT_TIMEOUT."""
    cluster = clients.REMOTE
    path = f"{KGF_BUNDLE_ROOT}/{shortname}/{tag}"
    deadline = asyncio.get_event_loop().time() + timeout_seconds
    last_error = ""
    while True:
        try:
            pod = _kgf_server_pod(cluster)
            if pod and _kgf_on_disk(cluster, pod, path):
                logger.info(f"{path} is on disk in {pod}")
                return
        except Exception as e:   # pod restarting, exec refused: keep polling, report at timeout
            last_error = f"{type(e).__name__}: {e}"
        if asyncio.get_event_loop().time() >= deadline:
            raise ApplicationError(
                f"{path} not mirrored after {timeout_seconds}s; not restarting. "
                f"Check: kubectl -n {clients.namespace(cluster)} logs deploy/"
                f"{app_config.kgf_deployment} -c {KGF_SYNC_CONTAINER}"
                + (f" (last error: {last_error})" if last_error else ""),
                non_retryable=True)
        activity.heartbeat({"path": path})
        await asyncio.sleep(poll_seconds)


@activity.defn
async def restart_kgf_server(shortname: str, tag: str, timeout_seconds: int = 1800,
                             poll_seconds: int = 15) -> str:
    """`kubectl rollout restart` the kgf server, then wait until the new version
    answers. Only a restarted server knows the version, so its manifest URL
    returning 200 proves both the rollout and the scan. Returns that URL.

    ponytail: one restart per tag; batch if many tags land together.
    """
    cluster = clients.REMOTE
    clients.apps_v1(cluster).patch_namespaced_deployment(
        app_config.kgf_deployment, clients.namespace(cluster),
        {"spec": {"template": {"metadata": {"annotations": {
            "kubectl.kubernetes.io/restartedAt": datetime.now(timezone.utc).isoformat()}}}}})
    url = f"{app_config.kgf_public_url.rstrip('/')}/{shortname}/v/{tag}/manifest"
    deadline = asyncio.get_event_loop().time() + timeout_seconds
    status = "no response"
    async with httpx.AsyncClient(timeout=30) as http:
        while True:
            try:
                status = (await http.get(url)).status_code
                if status == 200:
                    return url
            except httpx.HTTPError as e:
                status = type(e).__name__
            if asyncio.get_event_loop().time() >= deadline:
                raise ApplicationError(f"{url} still {status} {timeout_seconds}s after restart",
                                       non_retryable=True)
            activity.heartbeat({"url": url, "status": str(status)})
            await asyncio.sleep(poll_seconds)


@activity.defn
async def notify_kgf_deployed(title: str, tag: str, recipient_email: str, url: str) -> None:
    body = (f"<p>{html.escape(title)} {html.escape(tag)} is now served by FRINK's "
            f"KGF server.</p><p>Manifest: <a href=\"{url}\">{url}</a></p>")
    mail_canary.send_email(recipient_email, f"{title} {tag} deployed (KGF)", body)
