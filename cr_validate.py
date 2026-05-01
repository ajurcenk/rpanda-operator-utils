#!/usr/bin/env python3
"""
cr_validate.py — Validate Redpanda CR YAML files against a specific operator CRD version.

Reads one or more CR documents from a YAML file, downloads (or uses a cached)
CRD for the target operator version, and validates each CR against the
openAPIV3Schema embedded in that CRD.

Usage:
    python cr_validate.py <yaml-file> <crd>
    python cr_validate.py my-redpanda.yaml 25.3.1
    python cr_validate.py my-redpanda.yaml ./cluster.redpanda.com_redpandas.yaml
    python cr_validate.py multi-resource.yaml 25.3.1 --output json
    python cr_validate.py my-redpanda.yaml 25.3.1 --report
    python cr_validate.py my-redpanda.yaml 25.3.1 --report upgrade-check.md
    python cr_validate.py my-redpanda.yaml 25.3.1 --api-version v1alpha2

Exit codes:
    0  all CRs compatible with the target CRD version
    1  one or more CRs failed validation
    2  usage / file / download error
"""

import argparse
import json
import os
import re
import sys
from dataclasses import dataclass, asdict, field
from typing import Any

# Ensure crd_diff is importable even when the script is run from a different directory
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

import jsonschema
import yaml

import crd_diff


# ---------------------------------------------------------------------------
# Constants
# ---------------------------------------------------------------------------

KIND_TO_CRD: dict[str, str] = {
    "Redpanda":      "redpanda",
    "Console":       "console",
    "Topic":         "topic",
    "User":          "user",
    "RedpandaRole":  "role",
    "Schema":        "schema",
    "NodePool":      "nodepool",
}

SUPPORTED_API_GROUP = "cluster.redpanda.com"


# ---------------------------------------------------------------------------
# Data model
# ---------------------------------------------------------------------------

@dataclass
class ValidationIssue:
    severity: str  # "error" | "warning"
    path:     str  # dot-notation path, e.g. .spec.clusterSpec.storage
    rule:     str  # jsonschema keyword or "deprecated"
    message:  str


@dataclass
class CRResult:
    kind:        str
    namespace:   str
    name:        str
    valid:       bool
    cel_warning: bool
    issues:      list[ValidationIssue] = field(default_factory=list)


# ---------------------------------------------------------------------------
# Schema preparation
# ---------------------------------------------------------------------------

def _clean_schema(schema: dict) -> dict:
    """Strip x-kubernetes-* extensions so the schema works with jsonschema.

    Key transformations:
    - x-kubernetes-int-or-string → anyOf [{type: integer}, {type: string}]
    - x-kubernetes-preserve-unknown-fields → allow additionalProperties
    - additionalProperties: false → {} (Kubernetes prunes unknown fields; it
      does not reject them, so we must not fail validation on them either)
    """
    if not isinstance(schema, dict):
        return schema

    int_or_string  = schema.get("x-kubernetes-int-or-string", False)
    preserve_extra = schema.get("x-kubernetes-preserve-unknown-fields", False)

    result: dict = {}
    for key, value in schema.items():
        if key.startswith("x-kubernetes-"):
            continue

        if key == "properties":
            result[key] = {k: _clean_schema(v) for k, v in value.items()}

        elif key == "additionalProperties":
            if preserve_extra:
                result[key] = {}                         # allow any
            elif isinstance(value, bool) and not value:
                result[key] = {}                         # false → allow (prune semantics)
            elif isinstance(value, dict):
                result[key] = _clean_schema(value)
            else:
                result[key] = value

        elif key in ("allOf", "anyOf", "oneOf"):
            result[key] = [_clean_schema(s) for s in value]

        elif key == "not":
            result[key] = _clean_schema(value)

        elif key == "items":
            if isinstance(value, dict):
                result[key] = _clean_schema(value)
            elif isinstance(value, list):
                result[key] = [_clean_schema(i) for i in value]
            else:
                result[key] = value

        else:
            result[key] = value

    if int_or_string:
        result.pop("type", None)
        result.pop("format", None)
        if "anyOf" not in result:
            result["anyOf"] = [{"type": "integer"}, {"type": "string"}]

    return result


def _has_cel_rules(schema: dict) -> bool:
    """Return True if any x-kubernetes-validations (CEL) rules exist in the tree."""
    if not isinstance(schema, dict):
        return False
    if schema.get("x-kubernetes-validations"):
        return True
    for v in (schema.get("properties") or {}).values():
        if _has_cel_rules(v):
            return True
    items = schema.get("items")
    if isinstance(items, dict) and _has_cel_rules(items):
        return True
    return False


# Matches "Deprecated", "DEPRECATED:", "deprecated and …" at the start of any line.
_DEPRECATED_RE = re.compile(r"(?im)^\s*deprecated\b")


def _is_deprecated(node: dict) -> bool:
    """Return True if the schema node's description marks the field as deprecated."""
    desc = (node.get("description") or "").strip()
    return bool(_DEPRECATED_RE.search(desc))


def _find_deprecated_fields(
    cr_node:     Any,
    schema_node: dict,
    path:        str = "",
) -> list[ValidationIssue]:
    """Walk the CR recursively and return a warning for every deprecated field used.

    - Skips .status at the root (server-managed, not written by users).
    - Does not recurse into a field once it has already been flagged as deprecated
      (avoids redundant child-level warnings).
    """
    issues: list[ValidationIssue] = []
    if not isinstance(cr_node, dict) or not isinstance(schema_node, dict):
        return issues

    props = schema_node.get("properties") or {}
    for key, value in cr_node.items():
        if not isinstance(key, str):
            continue
        # Skip server-managed sections that users don't write
        if path == "" and key == "status":
            continue

        child_path   = f"{path}.{key}"
        child_schema = props.get(key)
        if not isinstance(child_schema, dict):
            continue

        if _is_deprecated(child_schema):
            desc = (child_schema.get("description") or "").strip()
            issues.append(ValidationIssue(
                severity = "warning",
                path     = child_path,
                rule     = "deprecated",
                message  = desc[:250],
            ))
            # Don't recurse — reporting the parent is enough
            continue

        if isinstance(value, dict):
            issues += _find_deprecated_fields(value, child_schema, child_path)
        elif isinstance(value, list):
            items_schema = child_schema.get("items") or {}
            if isinstance(items_schema, dict):
                for i, item in enumerate(value):
                    if isinstance(item, dict):
                        issues += _find_deprecated_fields(
                            item, items_schema, f"{child_path}[{i}]"
                        )

    return issues


# ---------------------------------------------------------------------------
# CR loading
# ---------------------------------------------------------------------------

def load_crs(path: str) -> list[dict]:
    """Load every supported Redpanda CR from a (possibly multi-document) YAML file."""
    try:
        with open(path) as f:
            docs = list(yaml.safe_load_all(f))
    except FileNotFoundError:
        _die(f"File not found: {path}")
    except yaml.YAMLError as e:
        _die(f"Failed to parse YAML in {path}: {e}")

    crs = []
    for doc in docs:
        if not isinstance(doc, dict):
            continue
        kind        = doc.get("kind", "")
        api_version = doc.get("apiVersion", "")
        group       = api_version.split("/")[0] if "/" in api_version else ""
        if kind in KIND_TO_CRD and group == SUPPORTED_API_GROUP:
            crs.append(doc)
    return crs


# ---------------------------------------------------------------------------
# Validation
# ---------------------------------------------------------------------------

def _fmt_path(error_path) -> str:
    """Convert a jsonschema deque path to a dot-notation string."""
    if not error_path:
        return "."
    parts = []
    for segment in error_path:
        parts.append(f"[{segment}]" if isinstance(segment, int) else f".{segment}")
    return "".join(parts)


def validate_cr(cr: dict, schema: dict) -> tuple[list[ValidationIssue], bool]:
    """Validate a CR dict against its openAPIV3Schema.

    Returns (issues, cel_warning).  Issues include both schema errors
    (severity="error") and deprecated-field warnings (severity="warning").
    """
    clean     = _clean_schema(schema)
    validator = jsonschema.Draft4Validator(clean)

    issues: list[ValidationIssue] = []
    for error in sorted(validator.iter_errors(cr), key=lambda e: list(e.absolute_path)):
        issues.append(ValidationIssue(
            severity = "error",
            path     = _fmt_path(error.absolute_path),
            rule     = error.validator,
            message  = error.message[:400],
        ))

    issues += _find_deprecated_fields(cr, schema)

    return issues, _has_cel_rules(schema)


# ---------------------------------------------------------------------------
# Rendering
# ---------------------------------------------------------------------------

_COL_CR   = 42
_COL_PATH = 55


def render_table(results: list[CRResult], crd_label: str) -> None:
    header = (
        f"{'KIND/NAMESPACE/NAME':<{_COL_CR}}  "
        f"{'STATUS':>8}  "
        f"{'PATH':<{_COL_PATH}}  MESSAGE"
    )
    sep = "-" * len(header)

    print(f"Target CRD: {crd_label}")
    print(header)
    print(sep)

    for r in results:
        label  = f"{r.kind}/{r.namespace}/{r.name}"
        errors = [i for i in r.issues if i.severity == "error"]
        warns  = [i for i in r.issues if i.severity == "warning"]

        if not errors and not warns and not r.cel_warning:
            print(f"{label:<{_COL_CR}}  {'✓ OK':>8}")
            continue

        first = True
        for issue in errors:
            prefix = label if first else ""
            status = "✗ FAIL" if first else ""
            first  = False
            print(
                f"{prefix:<{_COL_CR}}  {status:>8}  "
                f"{issue.path:<{_COL_PATH}}  "
                f"[{issue.rule}] {issue.message}"
            )

        for issue in warns:
            prefix = label if first else ""
            status = "⚠ WARN" if first else ""
            first  = False
            print(
                f"{prefix:<{_COL_CR}}  {status:>8}  "
                f"{issue.path:<{_COL_PATH}}  "
                f"[deprecated] {issue.message}"
            )

        if r.cel_warning:
            prefix = label if first else ""
            status = "⚠ WARN" if first else ""
            print(
                f"{prefix:<{_COL_CR}}  {status:>8}  "
                f"{'(CEL)':<{_COL_PATH}}  "
                "x-kubernetes-validations rules present — verify on a live cluster"
            )

    print()
    n_valid    = sum(1 for r in results if r.valid)
    n_invalid  = len(results) - n_valid
    n_warned   = sum(1 for r in results if any(i.severity == "warning" for i in r.issues))
    n_cel      = sum(1 for r in results if r.cel_warning)
    status_str = "✓ all compatible" if n_invalid == 0 else f"✗ {n_invalid} failed"
    extras     = []
    if n_warned:
        extras.append(f"{n_warned} with deprecation warnings")
    if n_cel:
        extras.append(f"{n_cel} with CEL warnings")
    extra_note = f", {', '.join(extras)}" if extras else ""
    print(
        f"Validated {len(results)} CR(s): "
        f"{n_valid} compatible, {n_invalid} failed{extra_note}  —  {status_str}"
    )


def render_json(results: list[CRResult], crd_label: str) -> None:
    output = {
        "crd": crd_label,
        "results": [
            {
                **{k: v for k, v in asdict(r).items() if k != "issues"},
                "issues": [asdict(i) for i in r.issues],
            }
            for r in results
        ],
        "summary": {
            "total":   len(results),
            "valid":   sum(1 for r in results if r.valid),
            "invalid": sum(1 for r in results if not r.valid),
            "cel_warnings": sum(1 for r in results if r.cel_warning),
        },
    }
    print(json.dumps(output, indent=2))


# ---------------------------------------------------------------------------
# Markdown report
# ---------------------------------------------------------------------------

def _mde(text: str) -> str:
    """Escape pipe characters so they don't break Markdown table cells."""
    return str(text).replace("|", "\\|")


def _resolve_report_path(report_arg: str | None, yaml_file: str, crd_label: str) -> str | None:
    """Return the final report file path, or None if no report was requested."""
    if report_arg is None:
        return None
    if report_arg == "auto":
        import datetime
        ts       = datetime.datetime.now().strftime("%Y%m%d-%H%M%S")
        base     = os.path.splitext(os.path.basename(yaml_file))[0]
        crd_slug = crd_label.lstrip("v").replace("/", "-").replace("\\", "-")
        # Keep only alphanumeric, dots, hyphens and underscores for the CRD slug
        crd_slug = "".join(c if c.isalnum() or c in ".-_" else "-" for c in crd_slug)
        return f"cr-validate-{base}-{crd_slug}-{ts}.md"
    return report_arg


def render_markdown(
    results:    list[CRResult],
    schemas:    dict[tuple[str, str, str], dict],  # (kind, ns, name) -> openAPIV3Schema
    yaml_file:  str,
    crd_label:  str,
    api_version: str,
    output_path: str,
) -> None:
    """Write a detailed Markdown compatibility report to output_path."""
    import datetime

    lines: list[str] = []
    a = lines.append

    n_valid    = sum(1 for r in results if r.valid)
    n_invalid  = len(results) - n_valid
    n_cel      = sum(1 for r in results if r.cel_warning)
    n_depr     = sum(
        1 for r in results
        if any(i.severity == "warning" for i in r.issues)
    )

    # ── Header ────────────────────────────────────────────────────────────────
    a("# Redpanda CR Compatibility Report")
    a("")
    a("| | |")
    a("|---|---|")
    a(f"| **CR file**     | `{_mde(yaml_file)}` |")
    a(f"| **Target CRD**  | `{_mde(crd_label)}` |")
    a(f"| **API version** | `{api_version}` |")
    a(f"| **Generated**   | {datetime.datetime.now().strftime('%Y-%m-%d %H:%M:%S')} |")
    a("")
    a("---")
    a("")

    # ── Executive summary ────────────────────────────────────────────────────
    a("## Summary")
    a("")
    if n_invalid:
        overall = "❌ **Incompatible** — one or more CRs failed schema validation"
    elif n_depr or n_cel:
        overall = "⚠️ **Compatible with warnings** — deprecated fields or CEL rules detected"
    else:
        overall = "✅ **All CRs compatible**"
    a(f"> {overall}")
    a("")
    a("| Kind | Namespace | Name | Errors | Deprecations | CEL | Status |")
    a("|------|-----------|------|:------:|:------------:|:---:|--------|")
    for r in results:
        errors = sum(1 for i in r.issues if i.severity == "error")
        warns  = sum(1 for i in r.issues if i.severity == "warning")
        cel_col = "⚠️" if r.cel_warning else "—"
        if not r.valid:
            status = f"❌ Failed ({errors} error{'s' if errors != 1 else ''})"
        elif warns or r.cel_warning:
            status = "⚠️ Compatible (warnings)"
        else:
            status = "✅ Compatible"
        a(f"| `{r.kind}` | `{r.namespace}` | `{r.name}` | {errors} | {warns} | {cel_col} | {status} |")
    a("")
    a(
        f"**Total:** {len(results)} CR(s) — "
        f"{n_valid} compatible, {n_invalid} failed, "
        f"{n_depr} with deprecation warnings, {n_cel} with CEL warnings."
    )
    a("")
    a("---")
    a("")

    # ── Validation failures (schema errors) ──────────────────────────────────
    failed = [r for r in results if not r.valid]
    a("## Validation Failures")
    a("")
    if not failed:
        a("> ✅ No validation failures. All CRs are accepted by the target CRD schema.")
        a("")
    else:
        for r in failed:
            schema  = schemas.get((r.kind, r.namespace, r.name), {})
            errors  = [i for i in r.issues if i.severity == "error"]
            a(f"### `{r.kind}/{r.namespace}/{r.name}` — {len(errors)} error(s)")
            a("")
            a("| # | Path | Rule | Message | Field description | Default |")
            a("|---|------|------|---------|-------------------|---------|")
            for idx, issue in enumerate(errors, 1):
                desc    = crd_diff._lookup_description(schema, issue.path)
                default = crd_diff._lookup_default(schema, issue.path)
                desc_col    = _mde(desc[:150]) if desc else "—"
                default_col = f"`{_mde(default)}`" if default else "—"
                a(
                    f"| {idx} "
                    f"| `{_mde(issue.path)}` "
                    f"| `{issue.rule}` "
                    f"| {_mde(issue.message[:300])} "
                    f"| {desc_col} "
                    f"| {default_col} |"
                )
            a("")
    a("---")
    a("")

    # ── Deprecation warnings ──────────────────────────────────────────────────
    depr_results = [
        r for r in results
        if any(i.severity == "warning" for i in r.issues)
    ]
    a("## Deprecation Warnings")
    a("")
    if not depr_results:
        a("> ✅ No deprecated fields detected in the provided CRs.")
        a("")
    else:
        a(
            "> ⚠️ The following fields are marked as deprecated in the target CRD. "
            "They still work but may be removed in a future version. "
            "Review the message for the recommended replacement."
        )
        a("")
        for r in depr_results:
            warns = [i for i in r.issues if i.severity == "warning"]
            a(f"### `{r.kind}/{r.namespace}/{r.name}` — {len(warns)} deprecated field(s)")
            a("")
            a("| # | Path | Message |")
            a("|---|------|---------|")
            for idx, issue in enumerate(warns, 1):
                a(f"| {idx} | `{_mde(issue.path)}` | {_mde(issue.message)} |")
            a("")
    a("---")
    a("")

    # ── CEL warnings ─────────────────────────────────────────────────────────
    cel_results = [r for r in results if r.cel_warning]
    a("## CEL Warnings")
    a("")
    if not cel_results:
        a("> ✅ No CEL validation rules detected.")
        a("")
    else:
        a(
            "> ⚠️ The following CRs have fields governed by "
            "`x-kubernetes-validations` (CEL) rules. These rules cannot be "
            "evaluated offline — verify on a live cluster after upgrade."
        )
        a("")
        a("| Kind | Namespace | Name |")
        a("|------|-----------|------|")
        for r in cel_results:
            a(f"| `{r.kind}` | `{r.namespace}` | `{r.name}` |")
        a("")
    a("---")
    a("")

    # ── Compatible CRs ───────────────────────────────────────────────────────
    compatible = [r for r in results if r.valid]
    a("## Compatible CRs")
    a("")
    if not compatible:
        a("> ❌ No CRs passed validation.")
        a("")
    else:
        a("| Kind | Namespace | Name | Deprecations | CEL |")
        a("|------|-----------|------|:------------:|:---:|")
        for r in compatible:
            warns   = sum(1 for i in r.issues if i.severity == "warning")
            cel_col = "⚠️" if r.cel_warning else "✅"
            depr_col = f"⚠️ {warns}" if warns else "✅"
            a(f"| `{r.kind}` | `{r.namespace}` | `{r.name}` | {depr_col} | {cel_col} |")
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


def main() -> None:
    script_dir    = os.path.dirname(os.path.abspath(__file__))
    default_cache = os.path.join(script_dir, "crds")

    parser = argparse.ArgumentParser(
        description=(
            "Validate Redpanda CR YAML files against a specific operator CRD version.\n\n"
            "CRD can be an operator version string (downloaded from GitHub automatically)\n"
            "or a path to a local CRD YAML file."
        ),
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog=f"""
Examples:
  # Validate against a released operator version (CRD downloaded automatically)
  python cr_validate.py my-redpanda.yaml 25.3.1

  # Validate against a local CRD file
  python cr_validate.py my-redpanda.yaml ./cluster.redpanda.com_redpandas.yaml

  # JSON output
  python cr_validate.py my-redpanda.yaml 25.3.1 --output json

  # Multi-resource YAML (each CR validated separately)
  python cr_validate.py multi-resource.yaml 25.3.1

  # Override API version (default: v1alpha2)
  python cr_validate.py my-redpanda.yaml 25.3.1 --api-version v1alpha2

  # Generate a Markdown report (auto-named)
  python cr_validate.py my-redpanda.yaml 25.3.1 --report

  # Generate a Markdown report with an explicit filename
  python cr_validate.py my-redpanda.yaml 25.3.1 --report upgrade-check.md

Supported CR kinds:
  {', '.join(sorted(KIND_TO_CRD))}

How to export a CR from a running cluster:
  kubectl get redpanda <name> -n <namespace> -o yaml > my-redpanda.yaml

Exit codes:
  0  all CRs compatible with the target CRD version
  1  one or more CRs failed validation
  2  usage or file/download error
""",
    )
    parser.add_argument(
        "yaml_file",
        metavar="YAML_FILE",
        help="YAML file containing one or more Redpanda CRs",
    )
    parser.add_argument(
        "crd",
        metavar="CRD",
        help=(
            "Operator version (e.g. 25.3.1) — CRD downloaded/cached automatically. "
            "Or a local CRD YAML file path."
        ),
    )
    parser.add_argument(
        "--api-version",
        default="v1alpha2",
        help="CRD API version to validate against (default: v1alpha2)",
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
        "--report",
        metavar="FILE",
        nargs="?",
        const="auto",
        default=None,
        help=(
            "Write a detailed Markdown report. Optionally provide a filename "
            "(e.g. --report report.md). If no filename is given, one is "
            "generated automatically: cr-validate-<cr-file>-<crd>-<timestamp>.md"
        ),
    )
    args = parser.parse_args()

    # ── Resolve CRD source ────────────────────────────────────────────────────
    crd_is_version = crd_diff._is_version(args.crd)
    if not crd_is_version and not os.path.exists(args.crd):
        _die(
            f"{args.crd!r} is not a valid version string (e.g. 25.3.1) "
            "and does not exist as a file path."
        )

    # ── Load CRs from YAML ────────────────────────────────────────────────────
    crs = load_crs(args.yaml_file)
    if not crs:
        _die(
            f"No supported Redpanda CRs found in {args.yaml_file!r}.\n"
            f"  Expected kind: {', '.join(sorted(KIND_TO_CRD))}\n"
            f"  Expected apiVersion group: {SUPPORTED_API_GROUP}"
        )

    cr_names = ", ".join(
        f"{(cr.get('metadata') or {}).get('name', '?')} ({cr.get('kind')})"
        for cr in crs
    )
    print(f"Found {len(crs)} CR(s) in {args.yaml_file!r}: {cr_names}", file=sys.stderr)

    # ── Validate each CR ──────────────────────────────────────────────────────
    results: list[CRResult] = []
    schemas: dict[tuple[str, str, str], dict] = {}   # (kind, ns, name) -> raw schema

    for cr in crs:
        kind      = cr.get("kind", "Unknown")
        crd_name  = KIND_TO_CRD.get(kind, "redpanda")
        metadata  = cr.get("metadata") or {}
        name      = metadata.get("name", "(unknown)")
        namespace = metadata.get("namespace", "(cluster-scoped)")

        # Resolve the CRD file for this kind
        if crd_is_version:
            crd_path = crd_diff._ensure_cached_optional(args.crd, crd_name, args.cache_dir)
            if crd_path is None:
                print(
                    f"warning: CRD for kind {kind!r} not found in version {args.crd} — skipping",
                    file=sys.stderr,
                )
                continue
        else:
            crd_path = args.crd

        crd_doc = crd_diff.load_crd(crd_path)
        schema  = crd_diff._extract_schema_optional(crd_doc, args.api_version)

        if schema is None:
            available = [v.get("name") for v in crd_doc.get("spec", {}).get("versions", [])]
            print(
                f"warning: API version {args.api_version!r} not found in {crd_path!r} "
                f"(available: {available}) — skipping {name}",
                file=sys.stderr,
            )
            continue

        issues, cel_warning = validate_cr(cr, schema)
        results.append(CRResult(
            kind        = kind,
            namespace   = namespace,
            name        = name,
            valid       = not any(i.severity == "error" for i in issues),
            cel_warning = cel_warning,
            issues      = issues,
        ))
        schemas[(kind, namespace, name)] = schema

    if not results:
        _die("No CRs could be validated (all were skipped).")

    # ── Render ────────────────────────────────────────────────────────────────
    crd_label = args.crd
    if args.output == "json":
        render_json(results, crd_label)
    else:
        render_table(results, crd_label)

    report_path = _resolve_report_path(args.report, args.yaml_file, crd_label)
    if report_path:
        render_markdown(
            results     = results,
            schemas     = schemas,
            yaml_file   = args.yaml_file,
            crd_label   = crd_label,
            api_version = args.api_version,
            output_path = report_path,
        )

    sys.exit(1 if any(not r.valid for r in results) else 0)


if __name__ == "__main__":
    main()
