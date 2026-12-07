"""Owner failure issues. Run: PYTHONPATH=src python tests/test_owner_issue.py

Prevents: owners never hearing that their build failed (before the kgf flow,
only RIOT failures reached them; everything else went to a Slack channel they
are not in), and the opposite failure, an issue storm, where every re-fire of a
still-broken build opens another issue.

Proves:
  - the title is stable per (KG, step) and the body @-mentions every handle
    (with or without a leading @) and keeps the END of a long error, where
    the pod log tail and the actual parse error are;
  - an open issue with the same title gets a comment, not a sibling;
  - a fuzzy search hit with a different title does not count as a match;
  - a new issue carries the RIOT label, so owners filter one place;
  - a good build closes only this KG's open KACE issues.
"""
from canary import github_issues as gi


class Resp:
    def __init__(self, data=None):
        self.data = data or {}

    def raise_for_status(self):
        pass

    def json(self):
        return self.data


class FakeGitHub:
    def __init__(self, open_items):
        self.open_items = open_items
        self.calls = []

    def get(self, url, params=None):
        self.calls.append(("GET", url, params))
        return Resp({"items": self.open_items})

    def post(self, url, json=None):
        self.calls.append(("POST", url, json))
        return Resp({"html_url": "https://github.com/o/r/issues/99"})

    def patch(self, url, json=None):
        self.calls.append(("PATCH", url, json))
        return Resp()


def check_text():
    title = gi.issue_title("rural-kg", "kgf build")
    assert title == "[KACE] rural-kg: kgf build failed"
    body = gi.issue_body(["owner-one", "@owner-two", " "], "rural-kg", "abc123", "kgf build",
                         "x" * 10000 + "THE PARSE ERROR", "kgf-rural-kg")
    assert body.startswith("@owner-one @owner-two\n"), body[:40]
    assert "THE PARSE ERROR" in body and "abc123" in body and "kgf-rural-kg" in body
    assert len(body) < gi.ERROR_CHARS + 1000


def check_comment_or_create():
    title = gi.issue_title("rural-kg", "kgf build")
    gh = FakeGitHub([{"title": title + " (old)", "number": 1, "html_url": "u1"},
                     {"title": title, "number": 7, "html_url": "u7"}])
    assert gi.open_or_comment(gh, "o/r", title, "body") == "u7"
    assert gh.calls[-1] == ("POST", f"{gi.API}/repos/o/r/issues/7/comments", {"body": "body"})

    gh = FakeGitHub([{"title": title + " (old)", "number": 1, "html_url": "u1"}])
    assert gi.open_or_comment(gh, "o/r", title, "body") == "https://github.com/o/r/issues/99"
    method, url, payload = gh.calls[-1]
    assert (method, url) == ("POST", f"{gi.API}/repos/o/r/issues")
    assert payload == {"title": title, "body": "body", "labels": [gi.LABEL]}, payload


def check_close():
    gh = FakeGitHub([
        {"title": "[KACE] rural-kg: kgf build failed", "number": 3, "html_url": "u3"},
        {"title": "[KACE] rural-kg: download failed", "number": 4, "html_url": "u4"},
        {"title": "[KACE] rural-kg-extra: kgf build failed", "number": 5, "html_url": "u5"},
        {"title": "Validation failed for rural-kg", "number": 6, "html_url": "u6"},
    ])
    assert gi.close_resolved(gh, "o/r", "rural-kg", "fixed") == ["u3", "u4"]
    patched = [c for c in gh.calls if c[0] == "PATCH"]
    assert [c[1] for c in patched] == [f"{gi.API}/repos/o/r/issues/3", f"{gi.API}/repos/o/r/issues/4"]
    assert all(c[2]["state"] == "closed" for c in patched)


if __name__ == "__main__":
    check_text()
    check_comment_or_create()
    check_close()
    print("owner issue checks passed (text, comment-or-create, close on success)")
