#!/usr/bin/env python3
"""
crd_diff.py — Compare two Redpanda Operator CRD schemas and report differences.

Each positional argument (OLD, NEW) accepts either:
  - A file path:      old-crd.yaml
  - An operator version:  25.2.1  or  v25.2.1
    When a version is given the CRD is downloaded from GitHub and cached in
    the --cache-dir folder (default: ./crds/).

Usage:
    python crd_diff.py 25.2.1 25.3.1
    python crd_diff.py 25.2.1 new-crd.yaml
    python crd_diff.py old-crd.yaml 25.3.1
    python crd_diff.py old-crd.yaml new-crd.yaml
    python crd_diff.py 25.2.1 25.3.1 --crd topic --output json

Exit codes:
    0  no breaking changes found
    1  breaking changes found
    2  usage / file / download error
"""

import argparse
import json
import os
import re
import sys
import urllib.request
import urllib.error
from dataclasses import dataclass, asdict
from enum import Enum
from typing import Any

import yaml


# ---------------------------------------------------------------------------
# Constants
# ---------------------------------------------------------------------------

GITHUB_RAW = "https://raw.githubusercontent.com/redpanda-data/redpanda-operator"

# Maps friendly --crd names to the filename in operator/config/crd/bases/
CRD_FILES: dict[str, str] = {
    "redpanda":  "cluster.redpanda.com_redpandas.yaml",
    "console":   "cluster.redpanda.com_consoles.yaml",
    "topic":     "cluster.redpanda.com_topics.yaml",
    "user":      "cluster.redpanda.com_users.yaml",
    "role":      "cluster.redpanda.com_redpandaroles.yaml",
    "schema":    "cluster.redpanda.com_schemas.yaml",
    "nodepool":  "cluster.redpanda.com_nodepools.yaml",
}

# Matches bare semver like 25.2.1 or v25.2.1 (with optional pre-release suffix)
_VERSION_RE = re.compile(r"^v?\d+\.\d+\.\d+(-\w+)*$")


# ---------------------------------------------------------------------------
# Data model
# ---------------------------------------------------------------------------

class Severity(str, Enum):
    BREAKING = "BREAKING"
    WARNING  = "WARNING"
    INFO     = "INFO"


@dataclass
class Issue:
    severity:  Severity
    rule:      str
    path:      str
    message:   str
    old_value: str = ""
    new_value: str = ""


# ---------------------------------------------------------------------------
# Version resolution & downloading
# ---------------------------------------------------------------------------

def _is_version(arg: str) -> bool:
    return bool(_VERSION_RE.match(arg))


def _normalise_version(version: str) -> str:
    """Ensure the version has a leading 'v'."""
    return version if version.startswith("v") else f"v{version}"


def _github_url(version: str, crd_filename: str) -> str:
    """Build the raw GitHub URL for a CRD file at the given operator version tag."""
    v = _normalise_version(version)
    # Tag format: operator/v25.3.1
    return f"{GITHUB_RAW}/operator/{v}/operator/config/crd/bases/{crd_filename}"


def resolve_source(arg: str, crd_name: str, cache_dir: str) -> str:
    """Return a local file path for arg.

    If arg looks like a version string the CRD is downloaded (or served from
    cache).  Otherwise arg is treated as a local file path.
    """
    if _is_version(arg):
        return _ensure_cached(arg, crd_name, cache_dir)
    return arg


def _ensure_cached(version: str, crd_name: str, cache_dir: str) -> str:
    """Download the CRD for version into cache_dir if not already present.

    Returns the local path to the cached file.
    """
    path = _ensure_cached_optional(version, crd_name, cache_dir)
    if path is None:
        v = _normalise_version(version)
        _die(
            f"HTTP 404 downloading {crd_name} CRD for version {v}.\n"
            f"  Check that the version tag exists: "
            f"https://github.com/redpanda-data/redpanda-operator/tags"
        )
    return path


def _ensure_cached_optional(version: str, crd_name: str, cache_dir: str) -> str | None:
    """Like _ensure_cached but returns None on HTTP 404 instead of dying.

    Used by --all mode so a CRD that didn't exist in an older release is
    skipped gracefully rather than aborting the whole comparison.
    """
    if crd_name not in CRD_FILES:
        _die(
            f"Unknown CRD name {crd_name!r}. "
            f"Available: {', '.join(sorted(CRD_FILES))}"
        )

    crd_filename = CRD_FILES[crd_name]
    v = _normalise_version(version)
    local_path = os.path.join(cache_dir, v, crd_filename)

    if os.path.exists(local_path):
        print(f"[cache] {v}/{crd_filename}", file=sys.stderr)
        return local_path

    url = _github_url(version, crd_filename)
    print(f"[download] {url}", file=sys.stderr)

    os.makedirs(os.path.dirname(local_path), exist_ok=True)

    try:
        with urllib.request.urlopen(url) as response:
            data = response.read()
    except urllib.error.HTTPError as e:
        if e.code == 404:
            print(f"[skip] {v}/{crd_filename} — not found in this version", file=sys.stderr)
            return None
        _die(
            f"HTTP {e.code} downloading CRD for version {v}.\n"
            f"  URL: {url}\n"
            f"  Check that the version tag exists: "
            f"https://github.com/redpanda-data/redpanda-operator/tags"
        )
    except urllib.error.URLError as e:
        _die(f"Network error downloading {url}: {e.reason}")

    with open(local_path, "wb") as f:
        f.write(data)

    print(f"[saved]    {local_path}", file=sys.stderr)
    return local_path


# ---------------------------------------------------------------------------
# Loading
# ---------------------------------------------------------------------------

def load_crd(path: str) -> dict:
    """Load a CRD YAML file. Handles multi-document YAML."""
    try:
        with open(path) as f:
            docs = list(yaml.safe_load_all(f))
    except FileNotFoundError:
        _die(f"File not found: {path}")
    except yaml.YAMLError as e:
        _die(f"Failed to parse YAML in {path}: {e}")

    for doc in docs:
        if isinstance(doc, dict) and doc.get("kind") == "CustomResourceDefinition":
            return doc

    _die(f"No CustomResourceDefinition document found in {path}")


def extract_schema(crd: dict, version: str) -> dict:
    """Return the openAPIV3Schema dict for the requested API version."""
    schema = _extract_schema_optional(crd, version)
    if schema is None:
        available = [v.get("name") for v in crd.get("spec", {}).get("versions", [])]
        _die(f"Version {version!r} not found. Available: {available}")
    return schema


def _extract_schema_optional(crd: dict, version: str) -> dict | None:
    """Like extract_schema but returns None if the version is absent."""
    for v in crd.get("spec", {}).get("versions", []):
        if v.get("name") == version:
            return v.get("schema", {}).get("openAPIV3Schema")
    return None


# ---------------------------------------------------------------------------
# Diff engine
# ---------------------------------------------------------------------------

def diff_schemas(old: dict, new: dict, path: str = "", verbose: bool = False) -> list[Issue]:
    """Recursively diff two openAPIV3Schema dicts and return a list of Issues.

    When verbose=True, also reports description changes and default value
    changes as INFO-level issues.
    """
    issues: list[Issue] = []

    if old is None and new is None:
        return issues
    if old is None:
        return issues  # new subtree: handled by parent's new-property check
    if new is None:
        return [Issue(
            severity=Severity.BREAKING,
            rule="field_removed",
            path=path,
            message=f"Field {path!r} was removed from the schema",
        )]

    # --- type ---
    old_type = old.get("type", "")
    new_type = new.get("type", "")
    if old_type and new_type and old_type != new_type:
        issues.append(Issue(
            severity=Severity.BREAKING,
            rule="type_changed",
            path=path,
            message=f"Type changed from {old_type!r} to {new_type!r}",
            old_value=old_type,
            new_value=new_type,
        ))

    # --- enum ---
    old_enum = {_json(v) for v in old.get("enum", [])}
    new_enum = {_json(v) for v in new.get("enum", [])}
    for removed in sorted(old_enum - new_enum):
        issues.append(Issue(
            severity=Severity.BREAKING,
            rule="enum_value_removed",
            path=path,
            message=f"Enum value {removed} removed from {path!r}",
            old_value=removed,
        ))
    if not old_enum and new_enum:
        issues.append(Issue(
            severity=Severity.BREAKING,
            rule="enum_added",
            path=path,
            message=f"Enum constraint added to {path!r}: {sorted(new_enum)}",
            new_value=str(sorted(new_enum)),
        ))

    # --- pattern ---
    old_pat = old.get("pattern", "")
    new_pat = new.get("pattern", "")
    if not old_pat and new_pat:
        issues.append(Issue(
            severity=Severity.BREAKING,
            rule="constraint_tightened",
            path=path,
            message=f"Pattern constraint added to {path!r}: {new_pat!r}",
            new_value=new_pat,
        ))
    elif old_pat and new_pat and old_pat != new_pat:
        issues.append(Issue(
            severity=Severity.BREAKING,
            rule="constraint_tightened",
            path=path,
            message=f"Pattern changed at {path!r}: {old_pat!r} → {new_pat!r}",
            old_value=old_pat,
            new_value=new_pat,
        ))

    # --- format ---
    old_fmt = old.get("format", "")
    new_fmt = new.get("format", "")
    if old_fmt and new_fmt and old_fmt != new_fmt:
        issues.append(Issue(
            severity=Severity.BREAKING,
            rule="constraint_tightened",
            path=path,
            message=f"Format changed at {path!r}: {old_fmt!r} → {new_fmt!r}",
            old_value=old_fmt,
            new_value=new_fmt,
        ))

    # --- numeric / length / count bounds ---
    for kw, direction in [
        ("minimum",   "raised"),
        ("maximum",   "lowered"),
        ("minLength", "raised"),
        ("maxLength", "lowered"),
        ("minItems",  "raised"),
        ("maxItems",  "lowered"),
    ]:
        issues += _diff_numeric(kw, old, new, path, direction)

    # --- required fields ---
    old_required = set(old.get("required") or [])
    new_required = set(new.get("required") or [])
    for added in sorted(new_required - old_required):
        issues.append(Issue(
            severity=Severity.BREAKING,
            rule="required_added",
            path=f"{path}.{added}",
            message=f"Field {path!r}.{added!r} is now required",
        ))

    # --- CEL validation rules ---
    if not old.get("x-kubernetes-validations") and new.get("x-kubernetes-validations"):
        issues.append(Issue(
            severity=Severity.WARNING,
            rule="cel_added",
            path=path,
            message=(
                f"x-kubernetes-validations (CEL) rules added at {path!r} — "
                "cannot be evaluated offline; verify on a test cluster"
            ),
        ))

    # --- verbose-only: description change ---
    if verbose:
        old_desc = (old.get("description") or "").strip()
        new_desc = (new.get("description") or "").strip()
        if old_desc != new_desc and old_desc and new_desc:
            issues.append(Issue(
                severity=Severity.INFO,
                rule="description_changed",
                path=path,
                message=f"Description updated at {path!r}",
                old_value=old_desc[:120],
                new_value=new_desc[:120],
            ))

    # --- verbose-only: default value change ---
    if verbose:
        old_default = old.get("default")
        new_default = new.get("default")
        if old_default != new_default:
            if old_default is None and new_default is not None:
                issues.append(Issue(
                    severity=Severity.INFO,
                    rule="default_added",
                    path=path,
                    message=f"Default value added at {path!r}: {_json(new_default)}",
                    new_value=_json(new_default),
                ))
            elif old_default is not None and new_default is None:
                issues.append(Issue(
                    severity=Severity.INFO,
                    rule="default_removed",
                    path=path,
                    message=f"Default value removed at {path!r} (was {_json(old_default)})",
                    old_value=_json(old_default),
                ))
            else:
                issues.append(Issue(
                    severity=Severity.INFO,
                    rule="default_changed",
                    path=path,
                    message=f"Default value changed at {path!r}: {_json(old_default)} → {_json(new_default)}",
                    old_value=_json(old_default),
                    new_value=_json(new_default),
                ))

    # --- properties ---
    old_props = old.get("properties") or {}
    new_props = new.get("properties") or {}

    for name, old_prop in old_props.items():
        child = f"{path}.{name}"
        if name not in new_props:
            issues.append(Issue(
                severity=Severity.BREAKING,
                rule="field_removed",
                path=child,
                message=f"Field {child!r} was removed from the schema",
            ))
        else:
            issues += diff_schemas(old_prop, new_props[name], child, verbose=verbose)

    for name in new_props:
        if name not in old_props:
            child = f"{path}.{name}"
            new_prop = new_props[name]
            default_val = new_prop.get("default")
            new_val_str = _json(default_val) if default_val is not None else ""
            if name not in new_required:
                issues.append(Issue(
                    severity=Severity.INFO,
                    rule="field_added",
                    path=child,
                    message=f"New optional field {child!r} added",
                    new_value=new_val_str,
                ))

    # --- array items ---
    old_items = old.get("items") or {}
    new_items = new.get("items") or {}
    if isinstance(old_items, dict) and isinstance(new_items, dict) and old_items and new_items:
        issues += diff_schemas(old_items, new_items, f"{path}[]", verbose=verbose)

    # --- additionalProperties (schema form only) ---
    old_ap = old.get("additionalProperties")
    new_ap = new.get("additionalProperties")
    if isinstance(old_ap, dict) and isinstance(new_ap, dict):
        issues += diff_schemas(old_ap, new_ap, f"{path}{{value}}", verbose=verbose)

    return issues


def _diff_numeric(
    keyword: str,
    old: dict,
    new: dict,
    path: str,
    tightened_when: str,
) -> list[Issue]:
    issues = []
    old_val = old.get(keyword)
    new_val = new.get(keyword)
    if new_val is None:
        return issues
    if old_val is None:
        issues.append(Issue(
            severity=Severity.BREAKING,
            rule="constraint_tightened",
            path=path,
            message=f"{keyword} constraint added at {path!r}: {new_val}",
            new_value=str(new_val),
        ))
    elif tightened_when == "raised" and new_val > old_val:
        issues.append(Issue(
            severity=Severity.BREAKING,
            rule="constraint_tightened",
            path=path,
            message=f"{keyword} raised at {path!r}: {old_val} → {new_val}",
            old_value=str(old_val),
            new_value=str(new_val),
        ))
    elif tightened_when == "lowered" and new_val < old_val:
        issues.append(Issue(
            severity=Severity.BREAKING,
            rule="constraint_tightened",
            path=path,
            message=f"{keyword} lowered at {path!r}: {old_val} → {new_val}",
            old_value=str(old_val),
            new_value=str(new_val),
        ))
    return issues


def _json(v: Any) -> str:
    return json.dumps(v, sort_keys=True)


def _count_fields(schema: dict) -> int:
    """Recursively count the total number of named properties in a schema."""
    props = schema.get("properties") or {}
    count = len(props)
    for p in props.values():
        count += _count_fields(p)
    items = schema.get("items")
    if isinstance(items, dict) and items:  # never recurse into an empty dict
        count += _count_fields(items)
    return count


# ---------------------------------------------------------------------------
# Rendering
# ---------------------------------------------------------------------------

_SEV_ORDER = {Severity.BREAKING: 0, Severity.WARNING: 1, Severity.INFO: 2}
_COL = [10, 22, 55]  # SEVERITY, RULE, PATH column widths


def _sorted_issues(issues: list[Issue]) -> list[Issue]:
    return sorted(issues, key=lambda i: (_SEV_ORDER[i.severity], i.path))


def _issue_row(issue: Issue) -> str:
    return (
        f"{issue.severity.value:<{_COL[0]}}  "
        f"{issue.rule:<{_COL[1]}}  "
        f"{issue.path:<{_COL[2]}}  "
        f"{issue.message}"
    )


def _table_header() -> str:
    return (
        f"{'SEVERITY':<{_COL[0]}}  "
        f"{'RULE':<{_COL[1]}}  "
        f"{'PATH':<{_COL[2]}}  MESSAGE"
    )


def render_table(issues: list[Issue]) -> None:
    header = _table_header()
    print(header)
    print("-" * len(header))
    for issue in _sorted_issues(issues):
        print(_issue_row(issue))


def render_table_all(
    results: dict[str, list[Issue]],
    skipped: set[str] | None = None,
    field_counts: dict[str, tuple[int, int]] | None = None,
) -> None:
    """Print a sectioned table — one section per CRD kind.

    skipped:      set of CRD names that were unavailable in the old version.
    field_counts: dict of crd_name -> (old_field_count, new_field_count).
    """
    skipped = skipped or set()
    field_counts = field_counts or {}
    header = _table_header()
    sep = "-" * len(header)

    for crd_name, issues in results.items():
        print(f"\n{'═' * len(header)}")
        fc = field_counts.get(crd_name)
        fc_note = f"  ({fc[0]} → {fc[1]} fields)" if fc else ""
        print(f"CRD: {crd_name}{fc_note}")
        print(sep)
        if issues:
            for issue in _sorted_issues(issues):
                print(_issue_row(issue))
        else:
            print(f"{'OK':<{_COL[0]}}  {'—':<{_COL[1]}}  {'—':<{_COL[2]}}  No issues")

    for crd_name in skipped:
        print(f"\n{'═' * len(header)}")
        print(f"CRD: {crd_name}")
        print(sep)
        print(f"{'SKIP':<{_COL[0]}}  {'not_in_old_version':<{_COL[1]}}  {'—':<{_COL[2]}}  CRD did not exist in the old version")

    # Per-CRD summary table
    print(f"\n{'═' * len(header)}")
    print(f"{'CRD':<20}  {'BREAKING':>8}  {'WARNING':>7}  {'INFO':>4}  STATUS")
    print("-" * 55)
    total_b = total_w = total_i = 0
    for crd_name, issues in results.items():
        b = sum(1 for i in issues if i.severity == Severity.BREAKING)
        w = sum(1 for i in issues if i.severity == Severity.WARNING)
        i = sum(1 for i in issues if i.severity == Severity.INFO)
        status = "✗ BREAKING" if b else ("⚠ WARNING" if w else "✓ OK")
        print(f"{crd_name:<20}  {b:>8}  {w:>7}  {i:>4}  {status}")
        total_b += b; total_w += w; total_i += i
    for crd_name in skipped:
        print(f"{crd_name:<20}  {'—':>8}  {'—':>7}  {'—':>4}  — SKIP (not in old version)")
    print("-" * 55)
    overall = "✗ BREAKING" if total_b else ("⚠ WARNING" if total_w else "✓ ALL COMPATIBLE")
    print(f"{'TOTAL':<20}  {total_b:>8}  {total_w:>7}  {total_i:>4}  {overall}")


def render_json(issues: list[Issue]) -> None:
    output = [
        {**asdict(i), "severity": i.severity.value}
        for i in _sorted_issues(issues)
    ]
    print(json.dumps(output, indent=2))


def render_json_all(
    results: dict[str, list[Issue]],
    skipped: set[str] | None = None,
) -> None:
    skipped = skipped or set()
    output: dict[str, Any] = {
        crd_name: [
            {**asdict(i), "severity": i.severity.value}
            for i in _sorted_issues(issues)
        ]
        for crd_name, issues in results.items()
    }
    for crd_name in skipped:
        output[crd_name] = "SKIP: not available in old version"
    print(json.dumps(output, indent=2))


def render_summary(issues: list[Issue]) -> None:
    breaking = sum(1 for i in issues if i.severity == Severity.BREAKING)
    warnings = sum(1 for i in issues if i.severity == Severity.WARNING)
    info     = sum(1 for i in issues if i.severity == Severity.INFO)
    print(f"\nSummary: {breaking} breaking, {warnings} warnings, {info} info")


# ---------------------------------------------------------------------------
# Markdown report
# ---------------------------------------------------------------------------

def _lookup_schema_node(schema: dict, dot_path: str) -> dict | None:
    """Walk a dot-separated path through an openAPIV3Schema and return the
    terminal node dict, or None if the path cannot be resolved."""
    if not schema or not dot_path:
        return None
    node = schema
    for part in dot_path.lstrip(".").split("."):
        if not isinstance(node, dict):
            return None
        node = (node.get("properties") or {}).get(part)
        if node is None:
            return None
    return node if isinstance(node, dict) else None


def _lookup_description(schema: dict, dot_path: str) -> str:
    """Return the description of the field at dot_path, or ''."""
    node = _lookup_schema_node(schema, dot_path)
    return (node.get("description") or "").strip() if node else ""


def _lookup_default(schema: dict, dot_path: str) -> str:
    """Return the JSON-serialized default value of the field at dot_path, or ''."""
    node = _lookup_schema_node(schema, dot_path)
    if not node:
        return ""
    default = node.get("default")
    return _json(default) if default is not None else ""


def _mde(text: str) -> str:
    """Escape pipe characters so they don't break Markdown table cells."""
    return text.replace("|", "\\|")


def render_markdown(
    results:      dict[str, list[Issue]],
    schemas:      dict[str, tuple[dict, dict]],   # crd_name -> (old_schema, new_schema)
    skipped:      set[str],
    field_counts: dict[str, tuple[int, int]],      # crd_name -> (old_count, new_count)
    old_label:    str,
    new_label:    str,
    api_version:  str,
    output_path:  str,
) -> None:
    """Write a detailed Markdown compatibility report to output_path."""
    import datetime

    lines: list[str] = []
    a = lines.append

    # ── Header ──────────────────────────────────────────────────────────────
    a("# Redpanda Operator CRD Compatibility Report")
    a("")
    a("| | |")
    a("|---|---|")
    a(f"| **Old version** | `{old_label}` |")
    a(f"| **New version** | `{new_label}` |")
    a(f"| **API version** | `{api_version}` |")
    a(f"| **Generated**   | {datetime.date.today()} |")
    a("")
    a("---")
    a("")

    # ── Executive summary table ──────────────────────────────────────────────
    a("## Summary")
    a("")
    a("| CRD | Fields (old → new) | Breaking | Warnings | Info | Status |")
    a("|-----|--------------------|:--------:|:--------:|:----:|--------|")

    total_b = total_w = total_i = 0
    for crd_name in sorted(results):
        issues = results[crd_name]
        b = sum(1 for i in issues if i.severity == Severity.BREAKING)
        w = sum(1 for i in issues if i.severity == Severity.WARNING)
        i = sum(1 for i in issues if i.severity == Severity.INFO)
        total_b += b; total_w += w; total_i += i
        fc = field_counts.get(crd_name)
        fields_col = f"{fc[0]} → {fc[1]}" if fc else "—"
        status = "❌ Breaking" if b else ("⚠️ Warning" if w else "✅ Compatible")
        a(f"| `{crd_name}` | {fields_col} | {b} | {w} | {i} | {status} |")
    for crd_name in sorted(skipped):
        a(f"| `{crd_name}` | — | — | — | — | ⏭️ Skipped |")
    overall = (
        "❌ **Breaking changes found**" if total_b
        else ("⚠️ **Warnings only**" if total_w
              else "✅ **All CRDs compatible**")
    )
    a(f"| **TOTAL** | | **{total_b}** | **{total_w}** | **{total_i}** | {overall} |")
    a("")
    a("---")
    a("")

    # ── Breaking changes ─────────────────────────────────────────────────────
    a("## Breaking Changes")
    a("")
    breaking_crds = {
        n: [i for i in issues if i.severity == Severity.BREAKING]
        for n, issues in results.items()
        if any(i.severity == Severity.BREAKING for i in issues)
    }
    if not breaking_crds:
        a("> ✅ No breaking changes found. The upgrade is schema-compatible.")
        a("")
    else:
        for crd_name, breaking in sorted(breaking_crds.items()):
            old_schema, new_schema = schemas.get(crd_name, ({}, {}))
            a(f"### `{crd_name}` CRD — {len(breaking)} breaking change(s)")
            a("")
            for issue in _sorted_issues(breaking):
                # Use old schema for removed fields, new schema for everything else
                desc_schema = old_schema if issue.rule == "field_removed" else new_schema
                desc = _lookup_description(desc_schema, issue.path)
                default = _lookup_default(desc_schema, issue.path)
                old_val = f"`{_mde(issue.old_value)}`" if issue.old_value else "*(none)*"
                new_val = f"`{_mde(issue.new_value)}`" if issue.new_value else "*(none)*"

                a(f"#### `{issue.rule}` — `{_mde(issue.path)}`")
                a("")
                a("| Property | Value |")
                a("|----------|-------|")
                a(f"| **Rule** | `{issue.rule}` |")
                a(f"| **CRD** | `{crd_name}` |")
                a(f"| **Path** | `{_mde(issue.path)}` |")
                a(f"| **Message** | {_mde(issue.message)} |")
                if issue.old_value or issue.new_value:
                    a(f"| **Old value** | {old_val} |")
                    a(f"| **New value** | {new_val} |")
                if default:
                    a(f"| **Default value** | `{_mde(default)}` |")
                if desc:
                    a(f"| **Field description** | {_mde(desc[:300])} |")
                a("")
    a("---")
    a("")

    # ── Warnings ─────────────────────────────────────────────────────────────
    a("## Warnings")
    a("")
    warning_crds = {
        n: [i for i in issues if i.severity == Severity.WARNING]
        for n, issues in results.items()
        if any(i.severity == Severity.WARNING for i in issues)
    }
    if not warning_crds:
        a("> ✅ No warnings.")
        a("")
    else:
        for crd_name, warnings in sorted(warning_crds.items()):
            _, new_schema = schemas.get(crd_name, ({}, {}))
            a(f"### `{crd_name}` CRD — {len(warnings)} warning(s)")
            a("")
            for issue in _sorted_issues(warnings):
                desc = _lookup_description(new_schema, issue.path)
                a(f"#### `{issue.rule}` — `{_mde(issue.path)}`")
                a("")
                a("| Property | Value |")
                a("|----------|-------|")
                a(f"| **Rule** | `{issue.rule}` |")
                a(f"| **CRD** | `{crd_name}` |")
                a(f"| **Path** | `{_mde(issue.path)}` |")
                a(f"| **Message** | {_mde(issue.message)} |")
                if desc:
                    a(f"| **Field description** | {_mde(desc[:300])} |")
                a("")
    a("---")
    a("")

    # ── New & changed fields (Info) ──────────────────────────────────────────
    a("## New & Changed Fields")
    a("")
    info_crds = {
        n: [i for i in issues if i.severity == Severity.INFO]
        for n, issues in results.items()
        if any(i.severity == Severity.INFO for i in issues)
    }
    if not info_crds:
        a("> ℹ️ No new or changed fields.")
        a("")
    else:
        for crd_name, info_issues in sorted(info_crds.items()):
            _, new_schema = schemas.get(crd_name, ({}, {}))
            a(f"### `{crd_name}` CRD")
            a("")
            a("<details>")
            a(f"<summary>{len(info_issues)} informational change(s) — click to expand</summary>")
            a("")
            a("| Path | Rule | Default | Message | Field description |")
            a("|------|------|---------|---------|-------------------|")
            for issue in _sorted_issues(info_issues):
                desc = _lookup_description(new_schema, issue.path) or "—"
                default_col = (
                    f"`{_mde(issue.new_value)}`"
                    if issue.rule == "field_added" and issue.new_value
                    else "—"
                )
                a(
                    f"| `{_mde(issue.path)}` "
                    f"| `{issue.rule}` "
                    f"| {default_col} "
                    f"| {_mde(issue.message)} "
                    f"| {_mde(desc[:150])} |"
                )
            a("")
            a("</details>")
            a("")
    a("---")
    a("")

    # ── Skipped CRDs ────────────────────────────────────────────────────────
    if skipped:
        a("## Skipped CRDs")
        a("")
        a(
            "The following CRDs were not compared because they did not exist "
            f"in `{old_label}` or used a different API version."
        )
        a("")
        a("| CRD | Reason |")
        a("|-----|--------|")
        for crd_name in sorted(skipped):
            a(f"| `{crd_name}` | Not available in `{old_label}` |")
        a("")

    with open(output_path, "w") as f:
        f.write("\n".join(lines) + "\n")

    print(f"\nMarkdown report written to: {output_path}", file=sys.stderr)


# ---------------------------------------------------------------------------
# CLI
# ---------------------------------------------------------------------------

def _die(msg: str) -> None:
    print(f"error: {msg}", file=sys.stderr)
    sys.exit(2)


def _resolve_report_path(report_arg: str | None, old_label: str, new_label: str) -> str | None:
    """Return the final report file path, or None if no report was requested.

    When report_arg is the sentinel "auto" (i.e. --report was given without a
    filename) a name is generated from the version labels and current timestamp.
    """
    if report_arg is None:
        return None
    if report_arg == "auto":
        import datetime
        ts = datetime.datetime.now().strftime("%Y%m%d-%H%M%S")
        old = old_label.lstrip("v")
        new = new_label.lstrip("v")
        return f"crd-diff-{old}-{new}-{ts}.md"
    return report_arg


def main() -> None:
    script_dir = os.path.dirname(os.path.abspath(__file__))
    default_cache = os.path.join(script_dir, "crds")

    parser = argparse.ArgumentParser(
        description="Compare two Redpanda Operator CRD schemas and report differences.",
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog=f"""
Each positional argument accepts a file path OR an operator version number.
When a version is given, the CRD is downloaded from GitHub and cached locally.

Examples:
  # Compare all CRDs between two versions (recommended for upgrade checks)
  python crd_diff.py 25.2.1 25.3.1 --all

  # Compare a single CRD by version
  python crd_diff.py 25.2.1 25.3.1

  # Compare a specific CRD kind
  python crd_diff.py 25.2.1 25.3.1 --crd topic

  # Compare a local file against a released version
  python crd_diff.py my-cluster-crd.yaml 25.3.1

  # All CRDs, JSON output
  python crd_diff.py 25.2.1 25.3.1 --all --output json

  # Verbose: show description/default changes and field counts too
  python crd_diff.py 25.2.1 25.3.1 --all --verbose

  # Generate a Markdown report
  python crd_diff.py 25.2.1 25.3.1 --all --report report.md

  # Full report with verbose detail
  python crd_diff.py 25.1.3 25.3.1 --all --verbose --report upgrade-report.md

  # Use a custom cache directory
  python crd_diff.py 25.2.1 25.3.1 --all --cache-dir /tmp/crd-cache

Available CRD names (--crd):
  {', '.join(sorted(CRD_FILES))}

How to get a CRD file from a running cluster:
  kubectl get crd redpandas.cluster.redpanda.com -o yaml > old-crd.yaml

Exit codes:
  0  no breaking changes
  1  breaking changes found
  2  usage or file/download error
""",
    )
    parser.add_argument(
        "old",
        metavar="OLD",
        help="Old CRD: a file path (*.yaml) or an operator version (e.g. 25.2.1)",
    )
    parser.add_argument(
        "new",
        metavar="NEW",
        help="New CRD: a file path (*.yaml) or an operator version (e.g. 25.3.1)",
    )

    crd_group = parser.add_mutually_exclusive_group()
    crd_group.add_argument(
        "--all",
        action="store_true",
        help="Compare all CRD kinds. Requires both OLD and NEW to be version strings.",
    )
    crd_group.add_argument(
        "--crd",
        default="redpanda",
        choices=sorted(CRD_FILES),
        help="Which single CRD to compare (default: redpanda). Ignored when --all is set.",
    )

    parser.add_argument(
        "--version",
        default="v1alpha2",
        help="CRD API version to compare (default: v1alpha2)",
    )
    parser.add_argument(
        "--output",
        choices=["table", "json"],
        default="table",
        help="Output format (default: table)",
    )
    parser.add_argument(
        "--cache-dir",
        default=default_cache,
        metavar="DIR",
        help=f"Directory to cache downloaded CRDs (default: {default_cache})",
    )
    parser.add_argument(
        "--verbose", "-v",
        action="store_true",
        help=(
            "Show all differences including description changes, default value "
            "changes, and a field count per CRD."
        ),
    )
    parser.add_argument(
        "--report",
        metavar="FILE",
        nargs="?",
        const="auto",
        default=None,
        help=(
            "Write a detailed Markdown report. Optionally provide a filename "
            "(e.g. --report report.md). If no filename is given, one is generated "
            "automatically: crd-diff-<old>-<new>-<timestamp>.md"
        ),
    )
    args = parser.parse_args()

    if args.all:
        if not (_is_version(args.old) and _is_version(args.new)):
            _die("--all requires both OLD and NEW to be version strings (e.g. 25.2.1 25.3.1)")
        _run_all(args)
    else:
        _run_single(args)


def _run_single(args: argparse.Namespace) -> None:
    old_path = resolve_source(args.old, args.crd, args.cache_dir)
    new_path = resolve_source(args.new, args.crd, args.cache_dir)

    old_schema = extract_schema(load_crd(old_path), args.version)
    new_schema = extract_schema(load_crd(new_path), args.version)

    issues = diff_schemas(old_schema, new_schema, verbose=args.verbose)

    old_count = _count_fields(old_schema)
    new_count = _count_fields(new_schema)

    if args.verbose:
        print(f"Fields compared: {old_count} (old) → {new_count} (new)\n")

    if args.output == "json":
        render_json(issues)
    else:
        render_table(issues)
        render_summary(issues)

    report_path = _resolve_report_path(args.report, args.old, args.new)
    if report_path:
        render_markdown(
            results={args.crd: issues},
            schemas={args.crd: (old_schema, new_schema)},
            skipped=set(),
            field_counts={args.crd: (old_count, new_count)},
            old_label=args.old,
            new_label=args.new,
            api_version=args.version,
            output_path=report_path,
        )

    sys.exit(1 if any(i.severity == Severity.BREAKING for i in issues) else 0)


def _run_all(args: argparse.Namespace) -> None:
    results: dict[str, list[Issue]] = {}
    schemas: dict[str, tuple[dict, dict]] = {}
    skipped: set[str] = set()
    field_counts: dict[str, tuple[int, int]] = {}

    for crd_name in sorted(CRD_FILES):
        old_path = (
            _ensure_cached_optional(args.old, crd_name, args.cache_dir)
            if _is_version(args.old)
            else args.old
        )
        new_path = (
            _ensure_cached_optional(args.new, crd_name, args.cache_dir)
            if _is_version(args.new)
            else args.new
        )

        if old_path is None or new_path is None:
            skipped.add(crd_name)
            continue

        old_schema = _extract_schema_optional(load_crd(old_path), args.version)
        new_schema = _extract_schema_optional(load_crd(new_path), args.version)

        if old_schema is None or new_schema is None:
            skipped.add(crd_name)
            continue

        results[crd_name] = diff_schemas(old_schema, new_schema, verbose=args.verbose)
        schemas[crd_name] = (old_schema, new_schema)
        field_counts[crd_name] = (_count_fields(old_schema), _count_fields(new_schema))

    if args.output == "json":
        render_json_all(results, skipped)
    else:
        render_table_all(results, skipped, field_counts if args.verbose else None)

    report_path = _resolve_report_path(args.report, args.old, args.new)
    if report_path:
        render_markdown(
            results=results,
            schemas=schemas,
            skipped=skipped,
            field_counts=field_counts,
            old_label=args.old,
            new_label=args.new,
            api_version=args.version,
            output_path=report_path,
        )

    all_issues = [i for issues in results.values() for i in issues]
    sys.exit(1 if any(i.severity == Severity.BREAKING for i in all_issues) else 0)


if __name__ == "__main__":
    main()
