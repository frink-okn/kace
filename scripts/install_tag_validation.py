#!/usr/bin/env python3
"""Install (or remove) the pre-create-tag validation hook on every KACE-managed lakeFS repo.

The hook itself lives in scripts/lakefs_hooks/validate-release-tag.yaml and is
copied verbatim to `_lakefs_actions/validate-release-tag.yaml` on each repo's
default branch. lakeFS loads actions from the ref being tagged, so putting it on
main is what makes "someone tagged main" fail immediately; stable_* branches cut
from main afterwards inherit it.

Repo list comes from the okn-registry kgs.yaml (frink-options.lakefs-repo), minus
CONVERSION_SKIP_REPOS -- a repo that never runs conversion has no void/void.nt and
would be blocked forever.

    python3 scripts/install_tag_validation.py                  # dry run: show plan
    python3 scripts/install_tag_validation.py --apply
    python3 scripts/install_tag_validation.py --check           # verify the rule against live state
    python3 scripts/install_tag_validation.py --uninstall --apply
    python3 scripts/install_tag_validation.py --repos rural-kg,dream-kg --apply

Credentials: LAKEFS_URL / LAKEFS_ACCESS_KEY / LAKEFS_SECRET_KEY (a .env in the
repo root is read if present).
"""
import argparse
import os
import re
import sys
from pathlib import Path

import requests
import yaml

HOOK_PATH = "_lakefs_actions/validate-release-tag.yaml"
HOOK_FILE = Path(__file__).parent / "lakefs_hooks" / "validate-release-tag.yaml"
COMMIT_MSG = "KACE: pre-create-tag validation hook"
UNINSTALL_MSG = "KACE: remove pre-create-tag validation hook"
DEFAULT_REGISTRY = "https://raw.githubusercontent.com/frink-okn/okn-registry/refs/heads/main/docs/registry/kgs.yaml"
SEMVER = re.compile(r"^v(\d+)\.(\d+)\.(\d+)$")
PAV = re.compile(r'<http://purl\.org/pav/version>\s+"([^"]+)"')


def load_dotenv(path=Path(__file__).parent.parent / ".env"):
    if not path.exists():
        return
    for line in path.read_text().splitlines():
        line = line.strip()
        if line and not line.startswith("#") and "=" in line:
            k, v = line.split("=", 1)
            os.environ.setdefault(k.strip(), v.strip().strip('"').strip("'"))


class LakeFS:
    def __init__(self, url, key, secret):
        self.url = url.rstrip("/") + "/api/v1"
        self.s = requests.Session()
        self.s.auth = (key, secret)

    def _r(self, method, path, **kw):
        kw.setdefault("timeout", 60)
        return self.s.request(method, self.url + path, **kw)

    def default_branch(self, repo):
        r = self._r("GET", f"/repositories/{repo}")
        return r.json().get("default_branch") if r.status_code == 200 else None

    def get_object(self, repo, ref, path):
        r = self._r("GET", f"/repositories/{repo}/refs/{ref}/objects", params={"path": path})
        return r.status_code, r.text

    def uncommitted(self, repo, branch):
        r = self._r("GET", f"/repositories/{repo}/branches/{branch}/diff", params={"amount": 1})
        if r.status_code != 200:
            return None
        return len(r.json().get("results", []))

    def put_object(self, repo, branch, path, content):
        # lakeFS treats a non-multipart body as the object content (same as io_util's uploader).
        return self._r("POST", f"/repositories/{repo}/branches/{branch}/objects",
                       params={"path": path}, data=content.encode(),
                       headers={"Content-Type": "application/octet-stream"})

    def delete_object(self, repo, branch, path):
        return self._r("DELETE", f"/repositories/{repo}/branches/{branch}/objects", params={"path": path})

    def commit(self, repo, branch, message):
        return self._r("POST", f"/repositories/{repo}/branches/{branch}/commits", json={"message": message})

    def branch_head(self, repo, branch):
        r = self._r("GET", f"/repositories/{repo}/branches/{branch}")
        return r.json().get("commit_id") if r.status_code == 200 else None

    def semver_tags(self, repo):
        out, after = [], ""
        while True:
            r = self._r("GET", f"/repositories/{repo}/tags", params={"amount": 1000, "after": after})
            if r.status_code != 200:
                return []
            body = r.json()
            out += [(t["id"], t["commit_id"]) for t in body["results"] if SEMVER.match(t["id"])]
            if not body["pagination"]["has_more"]:
                break
            after = body["pagination"]["next_offset"]
        return sorted(out, key=lambda t: tuple(int(x) for x in SEMVER.match(t[0]).groups()))


def registry_repos(registry_url, skip):
    kgs = yaml.safe_load(requests.get(registry_url, timeout=60).text)["kgs"]
    repos = []
    for kg in kgs:
        repo = (kg.get("frink-options") or {}).get("lakefs-repo")
        short = kg.get("shortname")
        if not repo or repo in skip or short in skip:
            continue
        if repo not in repos:
            repos.append(repo)
    return sorted(repos)


def install(lf, repo, desired, apply, uninstall, branch=None):
    """Returns a one-line status string."""
    branch = branch or lf.default_branch(repo)
    if not branch:
        return "SKIP   repo not found in lakeFS"

    code, current = lf.get_object(repo, branch, HOOK_PATH)
    present = code == 200
    if code not in (200, 404):
        return f"ERROR  reading {HOOK_PATH} on {branch}: HTTP {code}"

    if uninstall:
        if not present:
            return f"OK     nothing to remove on {branch}"
        action = f"delete {HOOK_PATH} + commit on {branch}"
        msg = UNINSTALL_MSG
    else:
        if present and current == desired:
            return f"OK     already current on {branch}"
        action = f"{'update' if present else 'add'} {HOOK_PATH} + commit on {branch}"
        msg = COMMIT_MSG

    dirty = lf.uncommitted(repo, branch)
    if dirty is None:
        return f"ERROR  cannot read uncommitted changes on {branch}"
    if dirty:
        return f"SKIP   {branch} has uncommitted changes - refusing to fold them into our commit"

    if not apply:
        return f"WOULD  {action}"

    r = lf.delete_object(repo, branch, HOOK_PATH) if uninstall else lf.put_object(repo, branch, HOOK_PATH, desired)
    if r.status_code not in (200, 201, 204):
        return f"ERROR  write failed: HTTP {r.status_code} {r.text[:120]}"
    r = lf.commit(repo, branch, msg)
    if r.status_code not in (200, 201):
        return f"ERROR  commit failed: HTTP {r.status_code} {r.text[:120]}"
    return f"DONE   {action}"


def rule(lf, repo, ref, tag):
    """Python mirror of the lua hook, for --check."""
    if not SEMVER.match(tag):
        return "SKIP", "not a release tag"
    code, body = lf.get_object(repo, ref, "kgf/bundle.json")
    if code == 200 and f'"version": "{tag}"' in body:
        return "PASS", "kgf/bundle.json matches tag"
    code, body = lf.get_object(repo, ref, "void/void.nt")
    if code == 404:
        return "FAIL", "no void/void.nt"
    if code != 200:
        return "FAIL", f"HTTP {code}"
    if f'<http://purl.org/pav/version> "{tag}"' not in body:
        m = PAV.search(body)
        return "FAIL", f"built for {m.group(1) if m else 'unknown version'}"
    return "PASS", "void.nt matches tag"


def check(lf, repo):
    """Latest real tag should PASS; tagging the default branch head should FAIL."""
    tags = lf.semver_tags(repo)
    branch = lf.default_branch(repo)
    latest = f"{tags[-1][0]} -> %s (%s)" % rule(lf, repo, tags[-1][1], tags[-1][0]) if tags else "no release tags"
    head = lf.branch_head(repo, branch) if branch else None
    if head:
        if tags:
            maj, minor, patch = SEMVER.match(tags[-1][0]).groups()
            nxt = f"v{maj}.{minor}.{int(patch) + 1}"
        else:
            nxt = "v0.0.1"
        headline = f"{branch} as {nxt} -> %s (%s)" % rule(lf, repo, head, nxt)
    else:
        headline = "no default branch"
    ok = (not tags or "-> PASS" in latest) and "-> FAIL" in headline
    return ok, f"{'ok  ' if ok else 'LOOK'} {repo:42s} {latest:48s} | {headline}"


def main():
    load_dotenv()
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--apply", action="store_true", help="actually write (default is a dry run)")
    p.add_argument("--uninstall", action="store_true", help="remove the hook instead of installing it")
    p.add_argument("--check", action="store_true", help="only simulate the rule against live state")
    p.add_argument("--repos", help="comma-separated repo list, overriding the registry")
    p.add_argument("--branch", help="branch to write to (default: each repo's default branch). "
                                    "The hook only runs for tags created on commits that contain it, "
                                    "so main is what blocks tag-on-main; develop reaches main on the next merge.")
    p.add_argument("--url", default=os.environ.get("LAKEFS_URL"))
    p.add_argument("--registry", default=os.environ.get("KG_CONFIG_URL", DEFAULT_REGISTRY))
    p.add_argument("--skip", default=os.environ.get("CONVERSION_SKIP_REPOS", "wikidata"),
                   help="comma-separated repos/shortnames to leave alone (default: wikidata)")
    args = p.parse_args()

    key, secret = os.environ.get("LAKEFS_ACCESS_KEY"), os.environ.get("LAKEFS_SECRET_KEY")
    if not (args.url and key and secret):
        sys.exit("need LAKEFS_URL, LAKEFS_ACCESS_KEY, LAKEFS_SECRET_KEY (env or .env)")

    skip = {s.strip() for s in args.skip.split(",") if s.strip()}
    lf = LakeFS(args.url, key, secret)
    repos = [r.strip() for r in args.repos.split(",")] if args.repos else registry_repos(args.registry, skip)
    print(f"{args.url}  {len(repos)} repos  skip={sorted(skip) or 'none'}\n")

    if args.check:
        results = [check(lf, r) for r in repos]
        for _, line in results:
            print(line)
        bad = [r for r, (ok, _) in zip(repos, results) if not ok]
        print(f"\n{len(repos) - len(bad)}/{len(repos)} as expected" + (f"; look at: {bad}" if bad else ""))
        return

    desired = HOOK_FILE.read_text()
    for repo in repos:
        print(f"{repo:42s} {install(lf, repo, desired, args.apply, args.uninstall, args.branch)}")
    if not args.apply:
        print("\ndry run - re-run with --apply")


if __name__ == "__main__":
    main()
