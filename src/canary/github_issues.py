"""Tell KG owners their build failed, as a GitHub issue that @-mentions them.

Slack reaches the FRINK team; owners are not in that channel. A failure they
can fix (bad RDF, a bad `frink-options.kgf` block) needs to reach them, and an
issue with their handles notifies them through GitHub without new mail plumbing.

One open issue per (KG, step): a re-fire that fails the same way comments on
the existing issue rather than opening another, and the KG's next good build
closes whatever is still open. Issues go where the RIOT validation Job files
its own (frink-okn/graph-coordination, label graph-validation), so owners see
every build failure in one place.
"""
from __future__ import annotations

API = "https://api.github.com"
# Enough for an hdtc parse error plus the pod log tail KACE already attaches;
# GitHub's body limit is 65536 chars.
ERROR_CHARS = 6000
LABEL = "graph-validation"


def title_prefix(shortname: str) -> str:
    return f"[KACE] {shortname}: "


def issue_title(shortname: str, step: str) -> str:
    return f"{title_prefix(shortname)}{step} failed"


def issue_body(handles: list[str], repo: str, commit: str, step: str,
               error_text: str, workflow_id: str) -> str:
    mentions = " ".join(f"@{h.strip().lstrip('@')}" for h in handles if h.strip())
    error = error_text if len(error_text) <= ERROR_CHARS else "…" + error_text[-ERROR_CHARS:]
    return (
        f"{mentions}\n\n"
        f"The kgf build for lakeFS repo `{repo}` failed at **{step}**, so no release "
        f"was tagged and nothing was deployed.\n\n"
        f"- commit: `{commit}`\n"
        f"- workflow: `{workflow_id}`\n\n"
        f"```\n{error}\n```\n\n"
        f"Fix the data or the registry entry and merge to `main` again to retry. "
        f"This issue gets a comment if the same step fails again, and is closed "
        f"by the next build that succeeds."
    )


def _open_issues(http, gh_repo: str, title_text: str) -> list:
    found = http.get(f"{API}/search/issues", params={
        "q": f'repo:{gh_repo} is:issue is:open in:title "{title_text}"', "per_page": 50,
    })
    found.raise_for_status()
    return found.json().get("items", [])


def open_or_comment(http, gh_repo: str, title: str, body: str) -> str:
    """Comment on the open issue with this exact title, else open one.

    `http` is an httpx.Client carrying the auth header (a fake in tests).
    Returns the issue's html_url. The search index can lag a few seconds, so two
    failures in quick succession may still open two issues; that is acceptable.
    """
    for item in _open_issues(http, gh_repo, title):
        if item.get("title") == title:   # search is fuzzy; match exactly
            r = http.post(f"{API}/repos/{gh_repo}/issues/{item['number']}/comments",
                          json={"body": body})
            r.raise_for_status()
            return item["html_url"]
    r = http.post(f"{API}/repos/{gh_repo}/issues",
                  json={"title": title, "body": body, "labels": [LABEL]})
    r.raise_for_status()
    return r.json()["html_url"]


def close_resolved(http, gh_repo: str, shortname: str, comment: str) -> list:
    """Comment on and close every open KACE issue for this KG. Returns their URLs."""
    closed = []
    prefix = title_prefix(shortname)
    for item in _open_issues(http, gh_repo, prefix.strip()):
        if not item.get("title", "").startswith(prefix):
            continue
        url = f"{API}/repos/{gh_repo}/issues/{item['number']}"
        http.post(f"{url}/comments", json={"body": comment}).raise_for_status()
        http.patch(url, json={"state": "closed", "state_reason": "completed"}).raise_for_status()
        closed.append(item["html_url"])
    return closed
