# CRO profile manifest and receipt contract

Python 3.10+ and the standard library are sufficient. All paths are explicit.
The CLI reads local files and emits JSON on stdout. It never follows a path
mentioned inside a receipt. Use non-sensitive ASCII run, project, workflow
and stage labels of 1–64 characters. Supply one row per actual execution.

## Manifest

Each manifest accepts 1–200 rows and at most 50 project/workflow/stage groups.
Source paths are POSIX-relative to the manifest directory. Traversal and
symlinks are rejected. JSON documents are limited to 16 MiB and profile
streams to 64 MiB. JSON duplicate keys and non-finite number literals are
rejected.

Schema 1 accepts the v0.1.1 fields `run_id`, `project`, `workflow`, `stage`,
`stream` and `exit_code`. Schema 2 changes the source fields as illustrated
below. Run and source objects require exactly their documented fields.

~~~json
{
  "schema_version": 2,
  "runs": [
    {
      "run_id": "review-01",
      "project": "example",
      "workflow": "board-review",
      "stage": "reader",
      "source": {"kind": "codex-jsonl", "path": "records/review-01.jsonl"},
      "exit_code": 0
    },
    {
      "run_id": "review-02",
      "project": "example",
      "workflow": "board-review",
      "stage": "reader",
      "source": {"kind": "seb-receipt", "path": "records/attempt-02.json"}
    },
    {
      "run_id": "baseline-01",
      "project": "example",
      "workflow": "board-review",
      "stage": "baseline",
      "source": {"kind": "legacy-cli", "path": "records/execution_receipt.json"}
    }
  ]
}
~~~

## Source kinds

| Kind | Contract | Exit and completion |
| --- | --- | --- |
| `codex-jsonl` | A Codex exec JSONL stream with matched `turn.started` and `turn.completed` events. CRO calculates usage directly from the events. | A manifest `exit_code` of −255..255 is required. A missing, invalid or unfinished stream leaves usage unavailable. |
| `seb-receipt` | One native compatible structured workflow receipt. Supported `status` values are `ACCEPTED`, `FAILED` and `RESERVED`. The optional `reported_tokens` object allows only `input_tokens`, `output_tokens`, `cached_input_tokens` and `reasoning_tokens`. A receipt containing any measured counter needs an `event_stream_sha256` or `thread_sha256`. | The receipt supplies `exit_code`. Absent, null or `UNAVAILABLE` means unknown. Completion requires `ACCEPTED`, exit 0 and no reported timeout or capture-limit breach. Optional `capture_timed_out` and `capture_limit` accept booleans or unknown. |
| `legacy-cli` | A baseline `execution_receipt.json` with an `exit_code` field and optional `tokens_used_reported` from the CLI aggregate counter. Optional `status` is `COMPLETED`, `FAILED` or `RESERVED`. | Completion requires exit 0 and either `COMPLETED` or no status. The exit value can be null or `UNAVAILABLE`. |

Receipt counters accept nonnegative integers up to 2^53−1. Absent, null and
`UNAVAILABLE` counters are unknown. Cached input is a subset of input.
Reasoning is a subset of output. CRO rejects a subset larger than its known
parent. Structured total is input plus output. Known legacy aggregate counters
contribute only to the legacy aggregate.

Receipt validation covers the telemetry fields above and recognized SHA-256
values. Additional workflow metadata is intentionally ignored. Reports omit raw
response, prompt, and stderr text. Detail output preserves the source path,
locally calculated source SHA-256, worker exit, capture status where present,
and recognized receipt hashes. Receipt hashes are reported claims. A JSONL
digest and its parsed counters describe the supplied file and carry no provider
billing or usage attestation.

CRO rejects duplicate run IDs, source paths, content hashes, and overlapping
claimed stream hashes. A structured receipt's thread hash also conflicts with an
original JSONL stream or receipt claiming that thread. A legacy aggregate
receipt has no stream identity. If it represents the same execution as another
artifact, supply only one. CRO does not infer execution equivalence from token
counts, model output, filenames, or reused prompts.

## Views and exit codes

The default report includes groups and unavailable run IDs. Use `--details`
for per-run evidence with the groups, or `--summary` for a bounded batch
report without per-run or group identifiers. `telemetry_sources` counts
declared rows by source kind. `measured_runs` counts rows with both input and
output or a valid legacy aggregate. `unknown_usage_runs` counts the others.
`failed_worker_runs` counts observed nonzero exits. Schema 2 also tracks
incomplete executions, including unknown exits and rejected receipt status.

When a structured metric lacks coverage, the corresponding total is null.
`known_total_tokens` is the subtotal of structured rows with both input and
output. Schema 2 reports legacy totals and their known subtotal separately.
A `--budget` targets structured input plus output. A known subtotal above the
limit proves an overage. Otherwise a pass requires a fully measured structured
subset. A batch with only legacy telemetry has an unknown comparison.
This is a local raw-token limit.

| CLI exit | Meaning |
| --- | --- |
| 0 | Complete report within the structured budget, without a budget, or with an inapplicable budget and an otherwise complete aggregate-only batch |
| 2 | Invalid input or an incomplete batch. A reported receipt can retain valid counters alongside failure status. |
| 3 | Complete batch with structured total over budget |
