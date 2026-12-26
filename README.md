# Codex Resource Optimizer (CRO)

CRO v0.2.5 Open Beta provides a Codex skill and command line tools for selecting evidence,
summarizing execution logs, and examining local resource use. CRO Observe can
collect allowlisted local metrics and provide CRO-FIRST guidance at session
startup. Standalone retrieval and the collector use no model. Authorized
workflow adapters can call a Codex model through the native host.

## Requirements and installation

Use Python 3.11 or later and a native Codex installation with plugin support.
macOS and Linux use the system timezone database. Windows development uses
Python 3.13 or later, pywin32 for Windows file validation and the Python
timezone data package. Platform acceptance is tracked independently for the CLI,
plugin and lifecycle. See the [installation and recovery guide](docs/INSTALL.md).

From a trusted checkout of this package, register the marketplace and plugin:

```text
codex plugin marketplace add .
codex plugin add cro@cro-local
codex plugin list -m cro-local
```

Keep the marketplace source available. In a new session, invoke
`$cro:resource-director` on an explicitly selected local input.

## Use without installation

```sh
python3 plugins/cro/tools/cro.py usage examples/demo.jsonl --budget 2000
python3 plugins/cro/tools/cro.py audit plugins
python3 plugins/cro/tools/cro.py compact /path/to/existing.log
python3 plugins/cro/tools/cro.py compact /path/to/unittest.log --format unittest
python3 plugins/cro/tools/cro.py compact /path/to/unittest.log --lines 56-63
python3 plugins/cro/tools/cro.py profile /path/to/manifest.json --summary --budget 20000
python3 plugins/cro/tools/cro.py json-select /path/to/report.json --pointer /status --pointer /slide_count
```

- **usage** reads one complete Codex exec JSONL stream with turn.started
  and turn.completed events. Use a fresh file per invocation. Raw streams
  can contain private material. Keep them outside Git. Missing optional
  metrics remain null. Total = input + output. Cached input and reasoning
  are included once. The threshold is a local raw-token check after the run.
  It does not measure remaining subscription quota or interrupt a running turn.
  Exit 0 for a report within budget or no budget, 2 for invalid input or an
  incomplete run, 3 for a total strictly above the threshold. Never interpret
  missing usage as free. Preserve the worker's original exit code separately.
- **compact** defaults to the original generic keyword index. Explicit
  `--format unittest` reports Python unittest summaries, skipped and failed
  cases, warning locations, and traceback ranges with a source SHA-256. It
  excludes successful tests whose names happen to contain diagnostic words.
  The index keeps the first five and last five locations per category and
  counts omissions. Check the independently recorded process exit code.
  `--lines N` or `--lines START-END` retrieves only the requested lines with
  a source SHA-256. Repeat up to eight non-overlapping selections covering at
  most 100 lines. The default output cap is 4096 bytes including the final LF.
  Set `--max-bytes` to 128..32768 as needed. Oversize or out-of-file selections
  fail without partial output. Unittest indexing and retrieval read logs up
  to 64 MiB. Retrieval includes line endings and replaces invalid UTF-8 bytes.
- **audit** scans Python, JS, MJS, TS and shell files up to 2 MB each, excluding
  hidden paths, symlinks and common dependency/build directories. First match
  per rule per file, up to 25 locations. Local file names are included.
  Source strings, comments and tests can match. Verify before acting.

- **profile** reads explicitly listed executions across project, workflow and
  stage. Schema 1 retains the original JSONL contract. Schema 2 also accepts
  structured SEB-EB RC8 receipts and legacy aggregate-only CLI receipts.
  Receipt-reported usage and counters parsed directly from JSONL carry
  distinct provenance. Aggregate-only counters have their own totals. A raw
  token budget applies to structured totals. Missing comparisons stay null.
  Use `--summary` for status, counts, telemetry sources and totals in at most
  4096 bytes. The default view includes groups and unavailable run IDs.
  `--details` adds per-run usage, exit codes and available source hashes.
  Exit 2 indicates invalid input, missing telemetry or incomplete execution.
  Exit 3 indicates a complete batch over budget. An incomplete batch can show
  that its known subtotal already exceeds the budget and still exits 2.
- **json-select** reads an explicitly authorized UTF-8 JSON file of up to
  16 MiB and returns just the requested non-root JSON Pointers (RFC 6901),
  source hash and input size. Repeat --pointer to select multiple fields.
  Numbers retain their original JSON spelling, including precision.
  Unselected values are never emitted, but selected values can be sensitive.
  Review transfer permission first. The default output maximum is 4096
  bytes including LF; use --max-bytes 128..32768 when needed. Duplicate keys,
  missing fields and oversized output fail rather than silently truncate.
  It does not establish completeness of a scientific or QA review.

Schema 1 measurement manifest for original JSONL:

```json
{
  "schema_version": 1,
  "runs": [
    {
      "run_id": "run01",
      "project": "APS",
      "workflow": "deck-review",
      "stage": "visual-review",
      "stream": "runs/run01.jsonl",
      "exit_code": 0
    }
  ]
}
```

Use the [receipt profiling contract](docs/CRO-002-PROFILE.md) for schema 2,
source validation, duplicate detection and budget semantics.

## Open Beta status

| Platform | Verification |
| --- | --- |
| macOS (Apple Silicon) | Local regression and packaged skill discovery and CLI execution on Codex CLI and the Desktop backend. |
| Windows native | Verification pending. File and lock support is in development. Some worker paths still require POSIX facilities. |
| Linux native | Verification pending. Standalone retrieval and the Codex package are available for evaluation. |

Download the versioned archive from the [v0.2.5 release](https://github.com/thanh727/codex-resource-optimizer/releases/tag/v0.2.5),
verify its SHA-256, extract it to a permanent user directory, and run the
marketplace commands above from that directory. The [install guide](docs/INSTALL.md)
covers removal, rollback and opt-in CRO-FIRST recovery.

CRO performs resource inspection and provides guidance within the permissions of
the calling host. Scientific acceptance and independent review remain with the
domain workflow. CRO's public package ships generic adapters and synthetic
fixtures. Private application integrations and operating records are kept
separate. See the [resource optimization decision](plugins/cro/docs/ADR-CRO-Resource-Optimization-Only.md).

## License and contributions

CRO first-party code and documentation are distributed under the [MIT License](LICENSE).
See [third-party notices](THIRD_PARTY_NOTICES.md) for external runtime dependencies.
Open an issue with the CRO, Codex, OS and Python versions and a synthetic reproduction.
Keep local prompts, rollout files, registrations and credentials out of issues.
