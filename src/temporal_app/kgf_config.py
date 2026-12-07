"""Registry entry -> `kgf build` config, args, and the lakeFS bundle pointer.

Pure functions only (no I/O), so the workflow-side code and the tests can call
them freely.

`render()` is a port of `render()` in kgf-rs `tools/okn-build-config.py`. That
file is the reference mapping; when it changes, change this to match. The split
is deliberate:

* `dataset:` is DERIVED from registry fields KACE already reads.
* `semantics:` and `contents:` are `frink-options.kgf` copied VERBATIM. kgf-rs
  owns that schema, so a new config key needs no change here; `kgf build`
  validates it and fails the Job with its own message.
"""
from __future__ import annotations

import copy
import re
from typing import Any

# Same IRI the VOID step mints, so a bundle's VoID and okn-void describe one resource.
DATASET_IRI = "https://purl.org/okn/frink/kg/{shortname}"
# Config schema version (`crates/kgf/src/build/config.rs` SCHEMA_VERSION).
SCHEMA = 1
# What `frink-options.kgf` may contain. `dataset` is derived and `resources`
# describe the build machine, so neither belongs in the registry.
REGISTRY_SECTIONS = frozenset({"semantics", "contents"})

# Where the pointer lives in lakeFS, on the stable branch the tag is cut from.
POINTER_PATH = "kgf/bundle.json"


def render(kg: dict[str, Any], prefix_table: str, resources: dict[str, Any]) -> dict[str, Any]:
    """One registry entry (a `KG.dict()`) to one `kgf build` config.

    `prefix_table` is the path, inside the build pod, of the shared OKN prefix
    table. `resources` (memory_limit, temp_dir, threads) describe the build
    machine; None values are dropped.

    Raises ValueError for registry content kgf-rs refuses, so the run fails
    before any Job starts.
    """
    shortname = kg.get("shortname")
    if not shortname:
        raise ValueError(f"registry entry has no shortname: {kg.get('title') or kg}")

    dataset: dict[str, Any] = {"id": shortname, "iri": DATASET_IRI.format(shortname=shortname)}
    for key in ("title", "description", "license", "homepage"):
        # Blank is an omission, not a fact: `kgf build` refuses a whitespace title.
        value = (kg.get(key) or "").strip()
        if value:
            dataset[key] = value
    publisher = _publisher(kg)
    if publisher:
        dataset["publisher"] = publisher

    config: dict[str, Any] = {"schema": SCHEMA, "dataset": dataset}

    options = kg.get("frink_options") or {}
    for section, block in (options.get("kgf") or {}).items():
        if section not in REGISTRY_SECTIONS:
            raise ValueError(
                f"{shortname}: frink-options.kgf.{section} is not a registry setting; "
                f"only {', '.join(sorted(REGISTRY_SECTIONS))} may be set there"
            )
        config[section] = copy.deepcopy(block)

    semantics = config.get("semantics") or {}
    if "prefix_tables" in semantics:
        raise ValueError(
            f"{shortname}: frink-options.kgf.semantics.prefix_tables names build-machine "
            "paths and does not belong in the registry; the build supplies the shared table"
        )
    # Under semantics, beside the KG's own prefixes it layers under.
    config["semantics"] = {**semantics, "prefix_tables": [prefix_table]}

    resources = {k: v for k, v in resources.items() if v is not None}
    if resources:
        config["resources"] = resources
    return config


def _publisher(kg: dict[str, Any]) -> dict[str, Any] | None:
    """The first contact with a name. KACE's KG model already migrated the
    deprecated `contact:` into `contacts:` and split emails into a list."""
    for contact in kg.get("contacts") or []:
        name = (contact.get("label") or "").strip()
        if not name:
            continue
        publisher: dict[str, Any] = {"name": name}
        emails = contact.get("email") or []
        if emails:
            publisher["contact"] = f"mailto:{emails[0]}"
        return publisher
    return None


def job_name(prefix: str, *parts: str) -> str:
    """A DNS-1123 Job name: tags carry dots (v0.0.4), repos can carry underscores."""
    name = re.sub(r"[^a-z0-9-]+", "-", "-".join([prefix, *parts]).lower())
    return name[:63].rstrip("-")


def build_args(config_path: str, out: str, inputs: list[str], version: str,
               source_url: str, builder_image: str) -> list[str]:
    """Args for the kgf image's `kgf` entrypoint. `--input` repeats per file
    (clap `Vec<PathBuf>`, one value per occurrence)."""
    args = ["build", "--config", config_path, "--out", out]
    for path in inputs:
        args += ["--input", path]
    return args + ["--version", version, "--source-url", source_url,
                   "--builder-image", builder_image]


def pointer(shortname: str, version: str, bucket: str, source: str,
            builder_image: str, manifest: dict[str, Any]) -> dict[str, Any]:
    """What `kgf/bundle.json` says: where the bundle is and which bytes it is.

    The tag guard reads `version` from this file, and the deploy workflow reads
    `location`. `content_digest` comes from the bundle's own manifest, so the
    pointer names one exact bundle, not just a path.
    """
    return {
        "shortname": shortname,
        "version": version,
        "location": f"gs://{bucket}/{shortname}/{version}/",
        "source": source,
        "kgf_image": builder_image,
        "content_digest": manifest.get("content_digest"),
    }
