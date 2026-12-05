from temporalio import workflow
from datetime import timedelta
import re
from dataclasses import dataclass
with workflow.unsafe.imports_passed_through():
    import memory_sizing
    from ..activities import (
        run_k8s_job,
        watch_k8s_job_sync,
        get_kg_config_from_git,
        download_input_files,
        upload_output_files,
        cleanup_local_files,
        send_review_email,
        create_local_dir,
        create_local_file,
        get_qlever_index_files,
        notify_slack,
        get_future_tag,
        KG,
        app_config
    )
    from ..augmentations import build_augmentation_jobs, build_merge_command

# Default timeouts
ACTIVITY_TIMEOUT = timedelta(minutes=60*2) # 2 hours
LONG_RUNNING_JOB_TIMEOUT = timedelta(hours=42)

# Fail immediately on first error, no retries
from temporalio.common import RetryPolicy
from temporalio.exceptions import ApplicationError
# Uploading conversion output back to lakeFS. Sized for a cross-WAN transfer of
# a multi-GB HDT; the heartbeat is what actually detects a stuck worker.
UPLOAD_TIMEOUT = timedelta(hours=24)
UPLOAD_HEARTBEAT_TIMEOUT = timedelta(minutes=10)
# Job watchers poll every 5s and heartbeat each time.
WATCH_HEARTBEAT_TIMEOUT = timedelta(minutes=5)

NO_RETRY = RetryPolicy(maximum_attempts=1)
# Watching a K8s Job is pure polling, so it is safe to re-attach. This matters
# because the watcher heartbeats precisely so a multi-day build can outlive a
# worker restart -- but with maximum_attempts=1 a heartbeat timeout is terminal,
# and a routine `rollout restart` kills the workflow instead. Terminal outcomes
# (Job failed, Job missing) are raised non-retryable by the activity, so this
# only retries the act of watching.
WATCH_RETRY = RetryPolicy(
    initial_interval=timedelta(seconds=10),
    backoff_coefficient=2.0,
    maximum_interval=timedelta(minutes=1),
    maximum_attempts=20,
)

# Skip output directories from previous runs to avoid re-merging them
OUTPUT_PREFIXES = ['qlever/', 'hdt/', 'nt/', 'void/']


@dataclass
class HDTConversionInput:
    action_payload: dict
    doc_path: str
    cpu: int
    pod_memory: str
    ephemeral: str
    java_opts: str
    program_memory: str
    convert_to_hdt: bool
    hdt_path: str
    exclude_files: list | None = None
    exclude_known_extension: list | None = None
    files_list: list | None = None
    # QLever's sort buffer. Separate from program_memory because the two size
    # different things: program_memory bounds hdtc's buffers, this bounds the
    # index build's external sorter. Both are derived from pod_memory by the
    # endpoint; empty here means "derive it" for direct starts.
    stxxl_memory: str = ""


@workflow.defn
class HDTConversionWorkflow:
    @workflow.run
    async def run(self, input: HDTConversionInput) -> None:
        # All run inputs live on self.input; derived values are computed onto self below.
        self.input = input
        action_payload = input.action_payload
        # Derived here too: the workflow can be started directly (trigger_test,
        # or the neo4j parent) without passing through the endpoint that
        # normally computes it. Pod memory is the only input.
        self.stxxl_memory = input.stxxl_memory or memory_sizing.stxxl_budget(input.pod_memory)

        self.repo_id = action_payload['repository_id']
        self.branch_id = action_payload['branch_id']
        self.job_name = f"{action_payload['hook_id']}-{self.repo_id[:10]}-{self.branch_id.replace('_','-')[:10]}-{action_payload['commit_id'][:10]}"
        self.working_dir = f"/mnt/repo/{self.repo_id}/{self.branch_id}"
        self.local_dir = f"/{app_config.local_data_dir.lstrip('/').rstrip('/')}/{self.repo_id}/{self.branch_id}"

        # Fetch KG config, then derive the shared state every phase reads.
        kg_config = await workflow.execute_activity(
            get_kg_config_from_git,
            self.repo_id,
            start_to_close_timeout=timedelta(minutes=5),
            retry_policy=NO_RETRY,
        )
        self.kg_config: KG = KG(**kg_config)
        self.kg_title = self.kg_config.shortname
        workflow.logger.info(f"Starting HDTConversionWorkflow for {self.kg_title}")

        # Resources + env reused by every K8s job in this run.
        self.resources = {
            "requests": {"cpu": str(input.cpu), "memory": input.pod_memory, "ephemeral-storage": input.ephemeral},
            "limits": {"cpu": str(input.cpu), "memory": input.pod_memory, "ephemeral-storage": input.ephemeral},
        }
        self.env_base = {
            "GH_HANDLES": ",".join(self.kg_config.github_handles),
            "WORKING_DIR": self.working_dir,
            "REPO_NAME": self.repo_id,
            "COMMIT_ID": action_payload['source_ref'],
            "KG_NAME": self.kg_title,
        }
        self.dataset_uri = f"https://purl.org/okn/frink/kg/{self.kg_title}"

        # 2. Download input files (skipped if files_list already provided)
        file_list = await self._download_inputs(input.files_list, input.exclude_files, input.exclude_known_extension)

        # 3. Run HDT and NT conversion jobs
        await self._run_hdt_convert(file_list)
        await self._run_nt_merge()
        await self._run_riot_validate()

        # 3b. Registry-configured augmentations (additive-only), merged into
        # hdt/ and nt/ before VOID/qlever so every artifact sees the new triples
        await self._run_augmentations()

        # 4. VOID job and build-version TTL
        await self._run_void()
        await self._run_void_labels()
        await self._write_build_version()

        # 5. QLever index job
        await self._run_qlever_index()

        # 6. Documentation job
        # await self._run_documentation(self.input.doc_path)

        # 7. Upload
        upload_result, upload_void, void_repo = await self._upload_outputs()

        # 8. Notify
        await self._notify_and_email(upload_result, upload_void, void_repo)

        # 9. Cleanup local files
        await self._cleanup()

    async def _run_job_and_wait(self, *, job_type, job_name, command, args,
                                env_vars, watch_timeout, resources=None,
                                image=None) -> None:
        """
        Submit a K8s Job and block until it reaches a terminal state.

        `run_k8s_job` returns as soon as the Job is submitted; `watch_k8s_job_sync`
        heartbeats while polling so the (potentially multi-hour) Job survives worker
        restarts.
        """
        await workflow.execute_activity(
            run_k8s_job,
            # Positional: run_k8s_job's signature is
            # (job_type, job_name, repo, branch, command, args, resources,
            #  env_vars, additional_volume_mounts, image, ...)
            args=[job_type, job_name, self.repo_id, self.branch_id,
                  command, args, resources or self.resources, env_vars,
                  None, image],
            start_to_close_timeout=timedelta(minutes=10),
            retry_policy=NO_RETRY,
        )
        await workflow.execute_activity(
            watch_k8s_job_sync,
            args=[job_name],
            start_to_close_timeout=watch_timeout,
            # Without this, a worker that dies mid-watch is only noticed when
            # start_to_close expires -- up to 42h for a conversion job. The
            # watcher heartbeats every poll, so minutes is the right scale.
            heartbeat_timeout=WATCH_HEARTBEAT_TIMEOUT,
            retry_policy=WATCH_RETRY,
        )

    async def _download_inputs(self, files_list, exclude_files, exclude_known_extension) -> list[str]:
        if files_list:
            workflow.logger.info(f"Using provided files_list ({len(files_list)} files) — skipping download")
            return [x.replace('/local/', '/mnt/repo/') for x in files_list]

        if self.input.convert_to_hdt:
            files_list = await workflow.execute_activity(
                download_input_files,
                args=[self.repo_id, self.branch_id, None, exclude_files, exclude_known_extension, True, OUTPUT_PREFIXES],
                start_to_close_timeout=timedelta(hours=24),
                retry_policy=NO_RETRY,
            )
        else:
            files_list = await workflow.execute_activity(
                download_input_files,
                args=[self.repo_id, self.branch_id, ['hdt'], exclude_files, exclude_known_extension, True, OUTPUT_PREFIXES],
                start_to_close_timeout=timedelta(hours=24),
                heartbeat_timeout=timedelta(minutes=15),
                retry_policy=NO_RETRY,
            )
        return [self.working_dir + '/' + x for x in files_list]

    async def _run_hdt_convert(self, file_list) -> None:
        hdt_convert_args = ['create'] + file_list + [
            '--temp-dir',
            self.working_dir + '/hdt-tmp/',
            '--dataset-uri',
            self.dataset_uri,
            '--index',
            '--memory-limit',
            self.input.program_memory,
            '-v',
            '--output',
            self.working_dir + '/hdt/graph.hdt',
        ]

        await workflow.execute_activity(
            create_local_dir,
            args=[self.local_dir + '/hdt'],
            start_to_close_timeout=timedelta(minutes=1),
            retry_policy=NO_RETRY,
        )
        await workflow.execute_activity(
            create_local_dir,
            args=[self.local_dir + '/nt'],
            start_to_close_timeout=timedelta(minutes=1),
            retry_policy=NO_RETRY,
        )

        await self._run_job_and_wait(
            job_type="hdtc-job",
            job_name=self.job_name,
            command=None,
            args=hdt_convert_args,
            env_vars={**self.env_base, "JAVA_OPTIONS": self.input.java_opts, "MEM_SIZE": self.input.program_memory},
            watch_timeout=LONG_RUNNING_JOB_TIMEOUT,
        )

    async def _run_nt_merge(self) -> None:
        nt_job_name = f"{self.job_name}-nt"
        nt_convert_args = ["-c", f"hdtc dump {self.working_dir}/hdt/graph.hdt | gzip > {self.working_dir}/nt/graph.nt.gz"]
        await self._run_job_and_wait(
            job_type="hdtc-job",
            job_name=nt_job_name,
            command=["/bin/sh"],
            args=nt_convert_args,
            env_vars={**self.env_base, "JAVA_OPTIONS": self.input.java_opts},
            watch_timeout=LONG_RUNNING_JOB_TIMEOUT,
        )

    async def _run_riot_validate(self) -> None:
        riot_job_name = f"{self.job_name}-riot-validate"
        await self._run_job_and_wait(
            job_type="nt-merge-job",
            job_name=riot_job_name,
            command=["/bin/validate-nt.sh"],
            args=None,
            env_vars=dict(self.env_base),
            watch_timeout=LONG_RUNNING_JOB_TIMEOUT,
        )

    async def _run_augmentations(self) -> None:
        """Run the KG's `frink-options.augmentations` steps from the registry
        (catalog: temporal_app/augmentations.py). Each step emits new triples
        from the built HDT into its own aug file; the merge job folds them into
        graph.hdt (+index) and appends them to nt/graph.nt.gz. Additive-only by
        construction. No-op when the registry configures nothing."""
        opts = self.kg_config.frink_options
        steps = opts.augmentations if opts else None
        if not steps:
            return

        real_hdt_path = f"{self.working_dir}/hdt" if self.input.convert_to_hdt else f"{self.working_dir}/{self.input.hdt_path}"
        hdt_file = f"{real_hdt_path}/graph.hdt"
        try:
            aug_jobs = build_augmentation_jobs(steps, hdt_file, f"{self.working_dir}/aug")
            merge_cmd = build_merge_command(
                hdt_file=hdt_file,
                nt_file=f"{self.working_dir}/nt/graph.nt.gz",
                aug_files=[out_file for _, out_file, _ in aug_jobs],
                temp_dir=f"{self.working_dir}/hdt-tmp/",
                memory_limit=self.input.program_memory,
            )
        except ValueError as err:
            await workflow.execute_activity(
                notify_slack,
                f"⚠️ {self.repo_id}: invalid `augmentations` config in the registry — {err}",
                start_to_close_timeout=timedelta(minutes=1),
                retry_policy=NO_RETRY,
            )
            raise ApplicationError(f"Invalid augmentations config for {self.repo_id}: {err}",
                                   non_retryable=True)

        workflow.logger.info(f"Running {len(aug_jobs)} augmentation step(s) for {self.kg_title}")
        await workflow.execute_activity(
            create_local_dir,
            args=[self.local_dir + '/aug', True],
            start_to_close_timeout=timedelta(minutes=1),
            retry_policy=NO_RETRY,
        )
        for job_suffix, _, aug_cmd in aug_jobs:
            await self._run_job_and_wait(
                job_type="hdtc-job",
                job_name=f"{self.job_name}-{job_suffix}",
                command=["/bin/bash"],
                args=["-c", aug_cmd],
                env_vars=dict(self.env_base),
                watch_timeout=timedelta(hours=6),
            )
        await self._run_job_and_wait(
            job_type="hdtc-job",
            job_name=f"{self.job_name}-aug-merge",
            command=["/bin/bash"],
            args=["-c", merge_cmd],
            env_vars={**self.env_base, "JAVA_OPTIONS": self.input.java_opts, "MEM_SIZE": self.input.program_memory},
            watch_timeout=LONG_RUNNING_JOB_TIMEOUT,
        )

    async def _run_void(self) -> None:
        real_hdt_path = f"{self.working_dir}/hdt" if self.input.convert_to_hdt else f"{self.working_dir}/{self.input.hdt_path}"
        void_job_name = f"{self.job_name}-void"
        void_input = f"{real_hdt_path}/graph.hdt"
        void_output = f"{real_hdt_path}/void.nt.pre"
        await self._run_job_and_wait(
            job_type="hdtc-job",
            job_name=void_job_name,
            command=None,
            args=["void", void_input, "--dataset-uri", self.dataset_uri, "-o", void_output],
            env_vars=None,
            watch_timeout=timedelta(hours=6),
        )

    async def _run_void_labels(self) -> None:
        real_hdt_path = f"{self.working_dir}/hdt" if self.input.convert_to_hdt else f"{self.working_dir}/{self.input.hdt_path}"
        real_hdt = f"{real_hdt_path}/graph.hdt"
        void_job_name = f"{self.job_name}-void-labels"
        void_input = f"{real_hdt_path}/void.nt.pre"
        void_output = f"{real_hdt_path}/void.nt"
        await self._run_job_and_wait(
            job_type="hdtc-job",
            job_name=void_job_name,
            command=None,
            args=["python", "void_add_labels_descriptions.py", "--input", void_input, "--output", void_output, real_hdt],
            env_vars=None,
            watch_timeout=timedelta(hours=6),
        )

    async def _write_build_version(self) -> None:
        if self.input.action_payload.get('commit_id'):
            version = self.input.action_payload['commit_id'][:7]
        else:
            version = "NA"

        now_dt = workflow.now()
        timestamp_str = now_dt.isoformat()
        month_year_str = now_dt.strftime("%b %Y")  # e.g., "Nov 2025"

        pav_ttl_path = f"{self.local_dir}/hdt/void.nt"

        version_tag = await workflow.execute_activity(
            get_future_tag,
            args=[self.repo_id],
            start_to_close_timeout=timedelta(minutes=2),
            retry_policy=NO_RETRY,
        )
        nt_content = (
            f"<{self.dataset_uri}> <http://purl.org/pav/version> \"{version_tag}\" .\n"
            f"<{self.dataset_uri}> <http://purl.org/pav/lastUpdatedOn> \"{timestamp_str}\"^^<http://www.w3.org/2001/XMLSchema#dateTime> .\n"
            f"<{self.dataset_uri}> <http://purl.org/dc/terms/modified> \"{month_year_str}\" .\n"
        )

        await workflow.execute_activity(
            create_local_file,
            # file path, content, append
            args=[pav_ttl_path, nt_content, True],
            start_to_close_timeout=timedelta(minutes=1),
            retry_policy=NO_RETRY,
        )

    async def _run_qlever_index(self) -> None:
        unzip_stream = f"-f <(gunzip -c {self.working_dir}/nt/graph.nt.gz) "
        if self.repo_id == "secure-chain-kg":
            unzip_stream = f"-f <(gunzip -c {self.working_dir}/nt/graph.nt.gz | grep -v hasNAICSCodeValue) "
        if self.repo_id == "spatial-kg":
            unzip_stream = f"-f <(gunzip -c {self.working_dir}/nt/graph.nt.gz | grep -v '<http://stko-kwg.geog.ucsb.edu/lod/ontology/cellID>') "

        qlever_job_name = f"{self.job_name}-qlever"
        qlever_cmd = (
            f"ulimit -Sn 1048576; "
            f"mkdir -p {self.working_dir}/qlever; "
            f"cd {self.working_dir}/qlever; "
            f"IndexBuilderMain -i {self.kg_title} -s /qlever/frink-qlever.settings.json "
            f"{unzip_stream}"
            f"-g {self.dataset_uri} -F nt "
            f"-f {self.working_dir}/hdt/void.nt "
            f"-g {self.dataset_uri}#void -F nt  --stxxl-memory {self.stxxl_memory} "
        )

        await workflow.execute_activity(
            create_local_dir,
            args=[self.local_dir + '/qlever', True],
            start_to_close_timeout=timedelta(minutes=1),
            retry_policy=NO_RETRY,
        )

        await self._run_job_and_wait(
            job_type="qlever-index-job",
            job_name=qlever_job_name,
            command=["bash"],
            args=["-c", qlever_cmd],
            env_vars={"STXXL_MEMORY": f"{self.stxxl_memory}"},
            watch_timeout=LONG_RUNNING_JOB_TIMEOUT,
            # Same knob the federated build uses. Without it this job took the
            # literal baked into qlever-index-job.yaml, so the indexer version
            # was only configurable on one of the two index paths -- and the
            # per-KG indexes are exactly the ones whose format has to stay in
            # step with the per-KG servers.
            image=app_config.qlever_image,
        )

    # 6. Documentation job — disabled. Re-enable by uncommenting this method and its
    # call in run() (between _run_qlever_index and _upload_outputs). NOTE: the original
    # inline version was submit-only; _run_job_and_wait also watches the job to terminal,
    # which is almost certainly the desired behavior on re-enable.
    # async def _run_documentation(self, doc_path) -> None:
    #     real_hdt_path = f"{self.working_dir}/hdt" if self.input.convert_to_hdt else f"{self.working_dir}/{self.input.hdt_path}"
    #     await self._run_job_and_wait(
    #         job_type="documentation-job",
    #         job_name=f"{self.job_name}-doc",
    #         command=None,
    #         args=[doc_path, real_hdt_path, self.kg_title, f"{self.kg_title}-documentation-update"],
    #         env_vars={"WORKING_DIR": self.working_dir},
    #         watch_timeout=LONG_RUNNING_JOB_TIMEOUT,
    #     )

    async def _upload_outputs(self):
        hdt_location = f"{self.local_dir}/hdt"
        nt_location = f"{self.local_dir}/nt"
        qlever_location = f"{self.local_dir}/qlever"
        local_files = [
            [f"{hdt_location}/graph.hdt", "hdt"],
            [f"{hdt_location}/graph.hdt.index.v1-1", "hdt"],
            [f"{nt_location}/graph.nt.gz", "nt"],
            [f"{hdt_location}/void.nt", "void"]
        ]

        qlever_files = await workflow.execute_activity(
            get_qlever_index_files,
            args=[qlever_location],
            start_to_close_timeout=timedelta(minutes=1),
            retry_policy=NO_RETRY,
        )
        if qlever_files:
            local_files.extend(qlever_files)

        upload_result = await workflow.execute_activity(
            upload_output_files,
            args=[self.repo_id, self.branch_id, local_files],
            # lakeFS may be across a WAN, so a multi-GB graph.hdt can take far
            # longer than the old 2h cap allowed. The activity heartbeats per
            # chunk, so a dead worker is still caught in minutes.
            start_to_close_timeout=UPLOAD_TIMEOUT,
            heartbeat_timeout=UPLOAD_HEARTBEAT_TIMEOUT,
            retry_policy=NO_RETRY,
        )

        void_repo, void_branch = app_config.void_repo.split(':')
        files = [
            [f"{hdt_location}/void.nt", f"{self.repo_id}"]
        ]
        upload_void = await workflow.execute_activity(
            upload_output_files,
            args=[void_repo, self.branch_id, files],
            start_to_close_timeout=UPLOAD_TIMEOUT,
            heartbeat_timeout=UPLOAD_HEARTBEAT_TIMEOUT,
            retry_policy=NO_RETRY,
        )

        return upload_result, upload_void, void_repo

    async def _notify_and_email(self, upload_result, upload_void, void_repo) -> None:
        await workflow.execute_activity(
            notify_slack,
            f"✔️ HDT & NT files uploaded for: {app_config.lakefs_public_url}repositories/{self.repo_id}/objects?ref={upload_result['stable_branch_name']}"
            f"Void uploaded to {app_config.lakefs_public_url}repositories/{void_repo}/objects?ref={upload_void['stable_branch_name']}",
            start_to_close_timeout=timedelta(minutes=1),
            retry_policy=NO_RETRY,
        )

        if self.kg_config.emails:
            email_to = ",".join(self.kg_config.emails)
            await workflow.execute_activity(
                send_review_email,
                args=[
                    email_to,
                    upload_result['stable_branch_name'],
                    upload_result['future_tag'],
                    self.repo_id
                ],
                start_to_close_timeout=timedelta(minutes=2),
                retry_policy=NO_RETRY,
            )

    async def _cleanup(self) -> None:
        await workflow.execute_activity(
            cleanup_local_files,
            self.repo_id,
            start_to_close_timeout=timedelta(minutes=5),
            retry_policy=NO_RETRY,
        )
