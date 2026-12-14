# S3NS acquisition interruption

The [registered experiment](arena.md) lost its progress output pipe on the first attempt. On 2026-12-14 at 16:46:15 UTC the Python driver recorded `BrokenPipeError: Broken pipe` after writing 54 of 132 planned records. Progress passed through a pipeline to a serial terminal. The logs do not establish which reader closed first. There was no final driver exit-code file. A collection-only shutdown script recovered the records from the same disk. The first 50 grid and four size records had no row-level errors; that does not imply full delivery. There was no reverse block. No performance endpoint from this incomplete attempt enters the comparison.

Frozen first-attempt SHA-256 digests before any new acquisition:

| File | SHA-256 |
|---|---|
| `results.jsonl` (uncompressed) | `12d2568ae5f785b006e3704932c01bfc854a66e03e062b54f524ae5c9e19ea62` |
| `environment.json` | `2fe951921c235b62b833af55ae7a31a0acc792432ca90fdd8a02cc95d6a5d634` |
| `plan.json` | `a156e5dd7337b2841c445064926e3cf43f6c22ff952b6138ea114d91fb145f7b` |
| `driver.log` | `9b8034183c6655c2b02675063c91bac876870db5e3f84914ca5ee92b4c71cd29` |

**Decision before the second attempt:** keep the partial data separately. Start the entire 132-cell schedule from cell 1 in a fresh directory on the same VM and disk after reboot. Use the existing checksummed binaries, Python runner, flags, order, thresholds and time limit. Redirect progress directly to a regular file, never to a consumer pipe. Upload to a separate private object. Do not retry individual cells, concatenate runs or change any workload. Reboot may change physical placement and cache state. If acquisition is interrupted again, publish the incomplete evidence, not a paired verdict.
