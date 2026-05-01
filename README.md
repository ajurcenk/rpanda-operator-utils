# rpanda-operator-utilities

Python utilities for working with [Redpanda Operator](https://github.com/redpanda-data/redpanda-operator) CRDs — comparing schemas between versions and validating Custom Resources before upgrades.

## Tools

### `crd_diff.py` — CRD schema diff

Compares two Redpanda Operator CRD schemas and reports breaking changes, warnings, and new fields.

Accepts operator version strings (auto-downloaded from GitHub and cached) or local CRD YAML files.

**Quick examples:**

```bash
# Compare all CRDs between two operator versions
python crd_diff.py 25.2.1 25.3.1 --all

# Compare a single CRD kind
python crd_diff.py 25.2.1 25.3.1 --crd topic

# Compare a local file against a released version
python crd_diff.py my-cluster-crd.yaml 25.3.1

# JSON output
python crd_diff.py 25.2.1 25.3.1 --all --output json

# Verbose: include description/default changes and field counts
python crd_diff.py 25.2.1 25.3.1 --all --verbose

# Generate a Markdown report (auto-named)
python crd_diff.py 25.2.1 25.3.1 --all --report

# Generate a Markdown report with an explicit filename
python crd_diff.py 25.1.3 25.3.1 --all --verbose --report upgrade-report.md

# Use a custom CRD cache directory
python crd_diff.py 25.2.1 25.3.1 --all --cache-dir /tmp/crd-cache
```

**Options:**

| Flag | Default | Description |
|------|---------|-------------|
| `--all` | — | Compare all CRD kinds (requires both args to be version strings) |
| `--crd` | `redpanda` | Which single CRD to compare (`console`, `redpanda`, `role`, `schema`, `topic`, `user`, `nodepool`) |
| `--version` | `v1alpha2` | CRD API version to compare |
| `--output` | `table` | Output format: `table` or `json` |
| `--verbose` / `-v` | — | Also report description changes, default value changes, and field counts |
| `--report [FILE]` | — | Write a Markdown report; auto-generates filename if none given |
| `--cache-dir DIR` | `./crds/` | Directory for cached CRD files |

**Exit codes:** `0` = no breaking changes, `1` = breaking changes found, `2` = usage/file/download error.

**Get a CRD from a running cluster:**
```bash
kubectl get crd redpandas.cluster.redpanda.com -o yaml > old-crd.yaml
```

---

### `cr_validate.py` — CR validation

Validates Redpanda Custom Resource YAML files against a specific operator CRD version. Detects schema errors, deprecated fields, and CEL validation rules.

Supports multi-document YAML files (each CR validated separately). Reads CRDs from a version string (auto-downloaded) or a local file.

**Quick examples:**

```bash
# Validate against a released operator version
python cr_validate.py my-redpanda.yaml 25.3.1

# Validate against a local CRD file
python cr_validate.py my-redpanda.yaml ./cluster.redpanda.com_redpandas.yaml

# Multi-resource YAML
python cr_validate.py multi-resource.yaml 25.3.1

# JSON output
python cr_validate.py my-redpanda.yaml 25.3.1 --output json

# Generate a Markdown report
python cr_validate.py my-redpanda.yaml 25.3.1 --report

# Generate a Markdown report with an explicit filename
python cr_validate.py my-redpanda.yaml 25.3.1 --report upgrade-check.md

# Override API version
python cr_validate.py my-redpanda.yaml 25.3.1 --api-version v1alpha2
```

**Options:**

| Flag | Default | Description |
|------|---------|-------------|
| `--api-version` | `v1alpha2` | CRD API version to validate against |
| `--output` | `table` | Output format: `table` or `json` |
| `--report [FILE]` | — | Write a Markdown report; auto-generates filename if none given |
| `--cache-dir DIR` | `./crds/` | Directory for cached CRD files |

**Exit codes:** `0` = all CRs compatible, `1` = one or more CRs failed, `2` = usage/file/download error.

**Supported CR kinds:** `Console`, `NodePool`, `Redpanda`, `RedpandaRole`, `Schema`, `Topic`, `User`

**Export a CR from a running cluster:**
```bash
kubectl get redpanda <name> -n <namespace> -o yaml > my-redpanda.yaml
```

---

## Setup

```bash
python -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
```

**Dependencies:** `pyyaml>=6.0`, `jsonschema>=4.0`

## CRD cache

Downloaded CRD files are cached in `./crds/<version>/` and reused on subsequent runs. Override with `--cache-dir`.
