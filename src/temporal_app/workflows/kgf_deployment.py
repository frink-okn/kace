"""Release tag -> kgf bundle served. Started by the repo's post-create-tag action.

What kgf-rs deploy/gke/publish.sh --restart does by hand, in order:
    1. read kgf/bundle.json at the tag (no pointer = not a kgf build: stop)
    2. write {shortname}/{tag}.complete in the bucket (the publication)
    3. wait until the server pod's sync sidecar has mirrored the version
    4. restart the server (it scans bundles only at startup), probe the manifest
    5. email the owners

No QLever, no LDF: those stay with /handle_tag_creation for repos not migrated.
"""
from datetime import timedelta

from temporalio import workflow
from temporalio.common import RetryPolicy

with workflow.unsafe.imports_passed_through():
    from ..activities import (
        KG,
        get_kg_config_from_git,
        notify_kgf_deployed,
        notify_slack,
        read_kgf_pointer,
        restart_kgf_server,
        submit_kgf_publish_marker,
        wait_kgf_mirrored,
        watch_k8s_job_sync,
    )
    from .hdt_conversion import WATCH_RETRY

NO_RETRY = RetryPolicy(maximum_attempts=1)


@workflow.defn
class KgfDeploymentWorkflow:
    @workflow.run
    async def run(self, lakefs_action: dict) -> str:
        repo, tag = lakefs_action["repository_id"], lakefs_action["tag_id"]
        kg = KG(**await workflow.execute_activity(
            get_kg_config_from_git, repo,
            start_to_close_timeout=timedelta(minutes=5), retry_policy=NO_RETRY))

        bundle = await workflow.execute_activity(
            read_kgf_pointer, args=[repo, tag],
            start_to_close_timeout=timedelta(minutes=5), retry_policy=NO_RETRY)
        shortname = bundle["shortname"]

        marker_job = await workflow.execute_activity(
            submit_kgf_publish_marker, args=[shortname, tag],
            start_to_close_timeout=timedelta(minutes=10), retry_policy=NO_RETRY)
        await workflow.execute_activity(
            watch_k8s_job_sync, args=[marker_job],
            start_to_close_timeout=timedelta(hours=1),
            heartbeat_timeout=timedelta(minutes=5), retry_policy=WATCH_RETRY)

        # Pure polling, so a worker restart may re-attach (as for Job watchers).
        await workflow.execute_activity(
            wait_kgf_mirrored, args=[shortname, tag],
            start_to_close_timeout=timedelta(hours=2),
            heartbeat_timeout=timedelta(minutes=5), retry_policy=WATCH_RETRY)

        # Not retried: each attempt is another restart of a server others are using.
        url = await workflow.execute_activity(
            restart_kgf_server, args=[shortname, tag],
            start_to_close_timeout=timedelta(hours=1),
            heartbeat_timeout=timedelta(minutes=5), retry_policy=NO_RETRY)

        await workflow.execute_activity(
            notify_slack, f"✅ kgf {shortname} {tag} is served: {url}",
            start_to_close_timeout=timedelta(minutes=1), retry_policy=NO_RETRY)
        if kg.emails:
            await workflow.execute_activity(
                notify_kgf_deployed,
                args=[kg.title or shortname, tag, ",".join(kg.emails), url],
                start_to_close_timeout=timedelta(minutes=2), retry_policy=NO_RETRY)
        return url
