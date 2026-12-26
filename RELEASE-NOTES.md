# CRO v0.2.4 Open Beta

CRO provides bounded local evidence retrieval, log diagnostics, and optional
resource observation for native Codex. This release adds an opt-in recovery path
for stale, missing, and degraded CRO-FIRST collector receipts. A clean scan
for the active deployment is still required to activate CRO-FIRST.

## Verification

macOS on Apple Silicon passed local regression and package verification with
Codex CLI and the Desktop backend. Windows native and Linux verification is
pending. Some worker transports and collector deployment paths still require
platform work. The public snapshot contains first-party CRO code and synthetic
fixtures. Private application adapters and operation records are distributed
separately.

## Install

Download the versioned ZIP and its SHA-256 file from this release. Verify the
checksum, extract the archive to a permanent folder, and run these commands
from that folder:

```text
codex plugin marketplace add .
codex plugin add cro@cro-local
```

Open a new Codex session and look for `$cro:resource-director`. See
[Installation and recovery](docs/INSTALL.md) for Python requirements, hook
enrollment and rollback. CRO uses the MIT License.
