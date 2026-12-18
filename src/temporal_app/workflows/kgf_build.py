"""Merge to main -> kgf bundle in the bucket -> release tag. No HDT pipeline.

The kgf flow is separate from HDTConversionWorkflow on purpose: a repo moved to
kgf has its lakeFS actions swapped to /convert_kgf and /handle_tag_creation_kgf.
Running both on one repo races them for the same stable_vX_Y_Z branch and tag.

    1. resolve the next version (vX.Y.Z)        \
    2. download the merged RDF                   |  owner-fixable: a failure here
    3. render the kgf build config               |  opens a GitHub issue to the
    4. `kgf build --input ...` Job               /   KG's owners (and Slack)
    5. copy the bundle to the bucket, no marker  \
    6. commit kgf/bundle.json to stable_vX_Y_Z    |  infrastructure: Slack only
    7. create the tag -> lakeFS guard -> deploy   /

The tag's post-create-tag action starts KgfDeploymentWorkflow, which writes
the marker that actually publishes the bundle.
"""
from dataclasses import dataclass
from datetime import timedelta

from temporalio import workflow
from temporalio.common import RetryPolicy
from temporalio.exceptions import ApplicationError, FailureError, is_cancelled_exception

with workflow.unsafe.imports_passed_through():
    from ..activities import (
        KG,
        app_config,
        cleanup_local_files,
        close_owner_issues,
        create_release_tag,
        download_input_files,
        get_future_tag,
        get_kg_config_from_git,
        notify_owners_github,
        notify_slack,
        prepare_kgf_build,
        run_k8s_job,
        submit_kgf_bundle_upload,
        watch_k8s_job_sync,
        write_kgf_pointer,
    )
    from ..kgf_config import job_name
    from ..interceptors import root_cause
    from .hdt_conversion import OUTPUT_PREFIXES, WATCH_RETRY

NO_RETRY = RetryPolicy(maximum_attempts=1)
# kgf/ holds the pointer, and bundle.json would be read as JSON-LD input.
EXCLUDE_PREFIXES = OUTPUT_PREFIXES + ["kgf/"]


@dataclass
class KgfBuildInput:
    action_payload: dict
    cpu: int
    pod_memory: str
    ephemeral: str
    # hdtc's soft buffer budget, derived from pod_memory by the endpoint.
    program_memory: str
    exclude_files: list | None = None
    exclude_known_extension: list | None = None


@workflow.defn
class KgfBuildWorkflow:
    @workflow.run
    async def run(self, input: KgfBuildInput) -> str:
        payload = input.action_payload
        self.repo = payload["repository_id"]
        # Everything is pinned to the merged commit: the download, the bundle's
        # recorded source, and the stable branch the tag is cut from.
        self.commit = payload["commit_id"]
        working_dir = f"/mnt/repo/{self.repo}/{self.commit}"
        local_dir = f"/{app_config.local_data_dir.strip('/')}/{self.repo}/{self.commit}"

        self.kg = KG(**await workflow.execute_activity(
            get_kg_config_from_git, self.repo,
            start_to_close_timeout=timedelta(minutes=5), retry_policy=NO_RETRY))
        shortname = self.kg.shortname

        # --- prep: failures the KG's owners can fix ---------------------------
        self.step = "version"
        try:
            tag = await workflow.execute_activity(
                get_future_tag, self.repo,
                start_to_close_timeout=timedelta(minutes=5), retry_policy=NO_RETRY)

            self.step = "download"
            files = await workflow.execute_activity(
                download_input_files,
                args=[self.repo, self.commit, None, input.exclude_files,
                      input.exclude_known_extension, True, EXCLUDE_PREFIXES],
                start_to_close_timeout=timedelta(hours=24),
                heartbeat_timeout=timedelta(minutes=15),
                retry_policy=NO_RETRY)
            if not files:
                raise ApplicationError(f"no RDF files on {self.repo}@{self.commit}")

            self.step = "kgf config"
            args = await workflow.execute_activity(
                prepare_kgf_build,
                args=[self.kg.dict(), self.repo, self.commit, tag,
                      [f"{working_dir}/{f}" for f in files], local_dir, working_dir,
                      input.program_memory],
                start_to_close_timeout=timedelta(minutes=5), retry_policy=NO_RETRY)

            self.step = "kgf build"
            resources = {"cpu": str(input.cpu), "memory": input.pod_memory,
                         "ephemeral-storage": input.ephemeral}
            await self._job_and_wait(
                job_name("kgf-build", self.repo, self.commit[:10]),
                "kgf-build-job", args, {"requests": resources, "limits": resources},
                app_config.kgf_image, timedelta(days=7))
        except FailureError as err:
            if not is_cancelled_exception(err):
                await self._tell_owners(shortname, err)
            raise

        # --- publish: infrastructure, Slack only (the interceptor) ------------
        bundle = f"kgf/out/{shortname}/{tag}"
        upload_job = await workflow.execute_activity(
            submit_kgf_bundle_upload,
            args=[self.repo, self.commit, shortname, tag, f"{working_dir}/{bundle}"],
            start_to_close_timeout=timedelta(minutes=10), retry_policy=NO_RETRY)
        await self._watch(upload_job, timedelta(hours=24))

        uploaded = await workflow.execute_activity(
            write_kgf_pointer,
            args=[self.repo, self.commit, tag, shortname, f"{local_dir}/{bundle}", local_dir],
            start_to_close_timeout=timedelta(minutes=30), retry_policy=NO_RETRY)

        await workflow.execute_activity(
            create_release_tag, args=[self.repo, tag, uploaded["stable_branch_name"]],
            start_to_close_timeout=timedelta(minutes=5), retry_policy=NO_RETRY)

        await workflow.execute_activity(
            notify_slack,
            f"🏷️ kgf bundle {shortname} {tag} built from `{self.repo}@{self.commit[:10]}`, "
            f"uploaded to gs://{app_config.kgf_bucket}/{shortname}/{tag}/ and tagged; "
            f"deploy starts from the tag action.",
            start_to_close_timeout=timedelta(minutes=1), retry_policy=NO_RETRY)
        try:
            await workflow.execute_activity(
                close_owner_issues, args=[shortname, tag],
                start_to_close_timeout=timedelta(minutes=2),
                retry_policy=RetryPolicy(maximum_attempts=3))
        except FailureError:
            workflow.logger.warning(f"{self.repo}: could not close owner issues")
        await workflow.execute_activity(
            cleanup_local_files, self.repo,
            start_to_close_timeout=timedelta(minutes=30), retry_policy=NO_RETRY)
        return tag

    async def _job_and_wait(self, job_name, job_type, args, resources, image, timeout):
        # run_k8s_job is positional: (job_type, job_name, repo, branch, command,
        # args, resources, env_vars, additional_volume_mounts, image)
        await workflow.execute_activity(
            run_k8s_job,
            args=[job_type, job_name, self.repo, self.commit, None, args, resources,
                  None, None, image],
            start_to_close_timeout=timedelta(minutes=10), retry_policy=NO_RETRY)
        await self._watch(job_name, timeout)

    async def _watch(self, job_name, timeout):
        await workflow.execute_activity(
            watch_k8s_job_sync, args=[job_name],
            start_to_close_timeout=timeout,
            heartbeat_timeout=timedelta(minutes=5), retry_policy=WATCH_RETRY)

    async def _tell_owners(self, shortname, err):
        """Best effort: a GitHub outage must not replace the build's own error."""
        cause = root_cause(err)
        try:
            await workflow.execute_activity(
                notify_owners_github,
                args=[self.repo, shortname, self.kg.github_handles, self.commit, self.step,
                      f"{type(cause).__name__}: {cause}", workflow.info().workflow_id],
                start_to_close_timeout=timedelta(minutes=2),
                retry_policy=RetryPolicy(maximum_attempts=3))
        except Exception:
            workflow.logger.warning(f"{self.repo}: could not open the owner issue")
