"""The kgf workflows' routing. Run: PYTHONPATH=src python tests/test_kgf_flow.py

Prevents the three ways this flow can quietly do the wrong thing:
  - a broken build that still gets TAGGED (a tag is a release: the deploy
    fires from it, and nobody reviews it first);
  - an owner-fixable failure (bad RDF, bad registry block) that reaches only
    Slack, or an infrastructure failure that pages owners who cannot fix it;
  - a tag without kgf/bundle.json (a hand tag) that restarts the shared server.

Proves, with every activity faked and the workflows in Temporal's real sandbox:
  - success: upload -> pointer -> tag on the pointer's stable branch -> owner
    issues closed; no owner issue opened;
  - kgf build fails: one owner issue naming the step and carrying the Job's
    error; no upload, no tag;
  - bucket upload fails: no owner issue, no tag (Slack only, via interceptor);
  - deploy: pointer -> marker -> mirror wait -> restart -> email; a tag with no
    pointer stops before the marker and never restarts the server.

Starts Temporal's time-skipping test server (downloaded on first run).
"""
import asyncio
import uuid

from temporalio import activity
from temporalio.client import WorkflowFailureError
from temporalio.exceptions import ApplicationError
from temporalio.testing import WorkflowEnvironment
from temporalio.worker import Worker

from temporal_app.workflows.kgf_build import KgfBuildInput, KgfBuildWorkflow
from temporal_app.workflows.kgf_deployment import KgfDeploymentWorkflow

calls = []
fail = set()   # names of steps that should fail in the current case

KG = {"shortname": "rural-kg", "title": "Rural KG", "description": "d",
      "contacts": [{"label": "O", "email": ["o@example.org"], "github": ["owner-one"]}],
      "frink_options": {"lakefs_repo": "rural-kg"}}


def rec(name, *args):
    calls.append((name, args))
    if name in fail:
        raise ApplicationError(f"{name} broke: hdtc: data.nt line 3: bad IRI", non_retryable=True)


@activity.defn(name="get_kg_config_from_git")
async def f_kg(repo: str) -> dict:
    return KG

@activity.defn(name="get_future_tag")
async def f_tag(repo: str) -> str:
    return "v0.0.4"

@activity.defn(name="download_input_files")
async def f_download(repo: str, branch: str, extensions: list, exclude_files: list,
                     exclude_known_extension: list, delete_all_files: bool,
                     exclude_prefixes: list) -> list:
    rec("download", branch, exclude_prefixes)
    return ["data/a.nt.gz"]

@activity.defn(name="prepare_kgf_build")
async def f_prepare(kg: dict, repo: str, commit: str, tag: str, inputs: list,
                    local_dir: str, working_dir: str, memory_limit: str) -> list:
    rec("prepare", inputs, tag)
    return ["build", "--config", "x"]

@activity.defn(name="run_k8s_job")
async def f_run(job_type: str, job_name: str, repo: str, branch: str, command: list = None,
                args: list = None, resources: dict = None, env_vars: dict = None,
                additional_volume_mounts: list = None, image: str = None) -> str:
    rec("run_k8s_job", job_type, job_name)
    return job_name

@activity.defn(name="watch_k8s_job_sync")
async def f_watch(job_name: str, poll_interval: int = 5, cluster: str = "local") -> None:
    rec("watch:" + job_name.split("-")[1], job_name)

@activity.defn(name="submit_kgf_bundle_upload")
async def f_upload(repo: str, commit: str, shortname: str, tag: str, bundle_dir: str) -> str:
    rec("upload", bundle_dir)
    return "kgf-upload-rural-kg-v0-0-4"

@activity.defn(name="write_kgf_pointer")
async def f_pointer(repo: str, commit: str, tag: str, shortname: str,
                    local_bundle_dir: str, local_dir: str) -> dict:
    rec("pointer", tag)
    return {"stable_branch_name": "stable_v0_0_4", "future_tag": "v0.0.4"}

@activity.defn(name="create_release_tag")
async def f_create_tag(repo: str, tag: str, ref: str) -> str:
    rec("tag", repo, tag, ref)
    return tag

@activity.defn(name="notify_owners_github")
async def f_owners(repo: str, shortname: str, handles: list, commit: str, step: str,
                   error_text: str, workflow_id: str) -> str:
    rec("owners", step, error_text, handles)
    return "https://github.com/x/y/issues/1"

@activity.defn(name="close_owner_issues")
async def f_close(shortname: str, tag: str) -> list:
    rec("close", shortname, tag)
    return []

@activity.defn(name="cleanup_local_files")
async def f_cleanup(repo: str) -> None:
    rec("cleanup")

@activity.defn(name="notify_slack")
async def f_slack(message: str) -> None:
    calls.append(("slack", (message,)))

@activity.defn(name="read_kgf_pointer")
async def f_read(repo: str, tag: str) -> dict:
    rec("read_pointer", tag)
    return {"shortname": "rural-kg", "version": tag}

@activity.defn(name="submit_kgf_publish_marker")
async def f_marker(shortname: str, tag: str) -> str:
    rec("marker", shortname, tag)
    return "kgf-publish-rural-kg-v0-0-4"

@activity.defn(name="wait_kgf_mirrored")
async def f_mirror(shortname: str, tag: str) -> None:
    rec("mirrored")

@activity.defn(name="restart_kgf_server")
async def f_restart(shortname: str, tag: str) -> str:
    rec("restart")
    return f"https://apps.okn.us/kgf/{shortname}/v/{tag}/manifest"

@activity.defn(name="notify_kgf_deployed")
async def f_deployed(title: str, tag: str, recipient_email: str, url: str) -> None:
    rec("email", recipient_email, url)


ACTIVITIES = [f_kg, f_tag, f_download, f_prepare, f_run, f_watch, f_upload, f_pointer,
              f_create_tag, f_owners, f_close, f_cleanup, f_slack, f_read, f_marker,
              f_mirror, f_restart, f_deployed]
PAYLOAD = {"repository_id": "rural-kg", "commit_id": "c0ffee1234567890", "branch_id": "main",
           "hook_id": "h", "source_ref": "main"}


def names():
    return [c[0] for c in calls]


async def run(env, wf, arg, failing=()):
    calls.clear()
    fail.clear()
    fail.update(failing)
    h = await env.client.start_workflow(wf, arg, id=str(uuid.uuid4()), task_queue="kgf")
    try:
        await h.result()
        return True
    except WorkflowFailureError:
        return False


async def main():
    build_input = KgfBuildInput(action_payload=PAYLOAD, cpu=2, pod_memory="8Gi",
                                ephemeral="1Gi", program_memory="6G")
    async with await WorkflowEnvironment.start_time_skipping() as env:
        async with Worker(env.client, task_queue="kgf", activities=ACTIVITIES,
                          workflows=[KgfBuildWorkflow, KgfDeploymentWorkflow]):
            # success
            assert await run(env, KgfBuildWorkflow.run, build_input), calls
            n = names()
            assert n.index("watch:build") < n.index("upload") < n.index("pointer") < n.index("tag"), n
            assert ("tag", ("rural-kg", "v0.0.4", "stable_v0_0_4")) in calls, calls
            assert "close" in n and "owners" not in n, n
            dl = next(c for c in calls if c[0] == "download")
            assert dl[1][0] == "c0ffee1234567890", "download must be pinned to the merged commit"
            assert "kgf/" in dl[1][1], "kgf/bundle.json must not be read back as JSON-LD input"
            prep = next(c for c in calls if c[0] == "prepare")
            assert prep[1][0] == ["/mnt/repo/rural-kg/c0ffee1234567890/data/a.nt.gz"], prep

            # the kgf build Job fails: owners hear, nothing is published
            assert not await run(env, KgfBuildWorkflow.run, build_input, {"watch:build"})
            owners = [c for c in calls if c[0] == "owners"]
            assert len(owners) == 1, calls
            step, error, handles = owners[0][1]
            assert step == "kgf build" and "bad IRI" in error and handles == ["owner-one"], owners
            assert not {"upload", "pointer", "tag", "close"} & set(names()), names()

            # the bucket upload fails: infrastructure, so Slack only
            assert not await run(env, KgfBuildWorkflow.run, build_input, {"upload"})
            assert "owners" not in names() and "tag" not in names(), names()

            # deploy
            assert await run(env, KgfDeploymentWorkflow.run,
                             {"repository_id": "rural-kg", "tag_id": "v0.0.4"})
            n = names()
            assert n == ["read_pointer", "marker", "watch:publish", "mirrored", "restart",
                         "slack", "email"], n
            assert not await run(env, KgfDeploymentWorkflow.run,
                                 {"repository_id": "rural-kg", "tag_id": "v9.9.9"}, {"read_pointer"})
            assert names() == ["read_pointer"], names()


def bucket_job_checks():
    """Seen live on sterling: with no writer key s5cmd hung looking for cloud
    credentials, and as root (squashed to nobody on the work PVC) it could not
    read kgf's 0600 data.hdt."""
    from temporal_app import activities as a
    sub = []

    class FakeJobMan:
        def __init__(self, cluster):
            pass

        def run_job(self, **kw):
            sub.append(kw)

    a.JobMan = FakeJobMan
    a.app_config.kgf_bucket_access_key = a.app_config.kgf_bucket_secret_key = ""
    try:
        a._kgf_bucket_job("j", "r", "c", "true")
        raise AssertionError("ran a bucket Job with no key")
    except ApplicationError as e:
        assert e.non_retryable and not sub
    a.app_config.kgf_bucket_access_key = a.app_config.kgf_bucket_secret_key = "x"
    a._kgf_bucket_job("j", "r", "c", "true")
    assert sub[0]["pod_security_context"]["run_as_user"] == 10001, sub


if __name__ == "__main__":
    asyncio.run(main())
    bucket_job_checks()
    print("kgf flow checks passed (tag only after a good build; owners vs Slack; deploy order; "
          "bucket Jobs need a key and run as the kgf uid)")
