"""The registry -> `kgf build` mapping. Run: PYTHONPATH=src python tests/test_kgf_config.py

Prevents: a kgf bundle built from the wrong config. kgf_config.render() is a
port of kgf-rs tools/okn-build-config.py render(); if the two drift, KACE's
bundles stop matching what `--all --check` validates in registry CI. Also pins
the two KACE-only parts: the prefix table and resources are injected by the
build (never taken from the registry), and `--input` repeats once per file
(clap reads one value per occurrence, so `--input a b` would build only `a`).

Proves:
  - dataset is derived from registry fields; blanks are dropped; publisher is
    the first named contact with its first email;
  - frink-options.kgf semantics/contents are copied verbatim, through the real
    KG model (alias `frink-options` -> `frink_options`);
  - prefix_tables and resources are injected; None resources dropped;
  - any other kgf section, and an owner-set prefix_tables, are refused;
  - build args, pointer, and Job names have the shapes the Job and guard need.
"""
from models.kg_metadata import KG
from temporal_app import kgf_config

ENTRY = {
    "shortname": "rural-kg",
    "title": "Rural KG",
    "description": "  Rural resilience data  ",
    "homepage": "",
    "license": "https://creativecommons.org/licenses/by/4.0/",
    "contacts": [
        {"label": "", "email": "nobody@example.org"},
        {"label": "Owner One", "email": "one@example.org, two@example.org", "github": "owner-one"},
    ],
    "frink-options": {
        "lakefs-repo": "rural-kg",
        "kgf": {
            "semantics": {"prefixes": {"rk": "https://example.org/rural/"}},
            "contents": {"text": {"predicates": ["rdfs:label"]}},
        },
    },
}


def kg(**frink_kgf):
    entry = dict(ENTRY)
    if frink_kgf is not None:
        entry["frink-options"] = {**ENTRY["frink-options"], "kgf": frink_kgf}
    return KG(**entry).dict()


def check_render():
    cfg = kgf_config.render(KG(**ENTRY).dict(), "/w/kgf/prefixes.yaml",
                            {"memory_limit": "3G", "temp_dir": "/w/kgf/tmp", "threads": None})
    assert cfg["schema"] == 1
    assert cfg["dataset"] == {
        "id": "rural-kg",
        "iri": "https://purl.org/okn/frink/kg/rural-kg",
        "title": "Rural KG",
        "description": "Rural resilience data",
        "license": "https://creativecommons.org/licenses/by/4.0/",
        "publisher": {"name": "Owner One", "contact": "mailto:one@example.org"},
    }, cfg["dataset"]
    assert cfg["semantics"] == {"prefixes": {"rk": "https://example.org/rural/"},
                                "prefix_tables": ["/w/kgf/prefixes.yaml"]}, cfg["semantics"]
    assert cfg["contents"] == {"text": {"predicates": ["rdfs:label"]}}
    assert cfg["resources"] == {"memory_limit": "3G", "temp_dir": "/w/kgf/tmp"}

    bare = kgf_config.render({**KG(**ENTRY).dict(), "frink_options": {}}, "/p.yaml", {})
    assert bare["semantics"] == {"prefix_tables": ["/p.yaml"]} and "contents" not in bare
    assert "resources" not in bare


def check_refusals():
    for bad, needle in (({"resources": {"threads": 4}}, "resources is not a registry setting"),
                        ({"dataset": {"id": "x"}}, "dataset is not a registry setting"),
                        ({"semantics": {"prefix_tables": ["/x"]}}, "prefix_tables")):
        try:
            kgf_config.render(kg(**bad), "/p.yaml", {})
        except ValueError as e:
            assert needle in str(e), e
        else:
            raise AssertionError(f"accepted {bad}")
    try:
        kgf_config.render({"title": "no shortname"}, "/p.yaml", {})
    except ValueError:
        pass
    else:
        raise AssertionError("accepted an entry without a shortname")


def check_args_pointer_names():
    args = kgf_config.build_args("/w/kgf/build.yaml", "/w/kgf/out/rural-kg/v0.0.4",
                                 ["/w/a.nt.gz", "/w/b.ttl"], "v0.0.4",
                                 "lakefs://rural-kg/abc", "ghcr.io/frink-okn/kgf:v0.6.0")
    assert args == ["build", "--config", "/w/kgf/build.yaml", "--out", "/w/kgf/out/rural-kg/v0.0.4",
                    "--input", "/w/a.nt.gz", "--input", "/w/b.ttl",
                    "--version", "v0.0.4", "--source-url", "lakefs://rural-kg/abc",
                    "--builder-image", "ghcr.io/frink-okn/kgf:v0.6.0"], args

    p = kgf_config.pointer("rural-kg", "v0.0.4", "frink-kgf-bundles", "lakefs://rural-kg/abc",
                           "img", {"content_digest": "sha256:ff", "id": "rural-kg"})
    assert p["location"] == "gs://frink-kgf-bundles/rural-kg/v0.0.4/"
    assert p["version"] == "v0.0.4" and p["content_digest"] == "sha256:ff"
    # The lakeFS tag guard matches this exact text in kgf/bundle.json.
    import json
    assert '"version": "v0.0.4"' in json.dumps(p, indent=2)

    name = kgf_config.job_name("kgf-upload", "Some_Repo", "v0.0.4")
    assert name == "kgf-upload-some-repo-v0-0-4", name
    assert len(kgf_config.job_name("kgf-build", "x" * 80, "abc")) <= 63
    assert not kgf_config.job_name("kgf-build", "a" * 58, "-b").endswith("-")


if __name__ == "__main__":
    check_render()
    check_refusals()
    check_args_pointer_names()
    print("kgf config checks passed (render, refusals, args, pointer, job names)")
