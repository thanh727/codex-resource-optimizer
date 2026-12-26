# CRO v0.2.5 Open Beta

This patch bounds concurrent SQLite activation writes, improves Windows file
and checkpoint handling, and keeps CLI diagnostic line endings consistent.

The macOS package and regression paths have been verified. Windows native and
Linux remain Open Beta validation targets. Some Windows workers still require
platform work. The hosted Linux runner has also reported that the native Codex
sandbox could not start its loopback namespace. CRO retains its host permission
checks.

Download the ZIP and SHA-256 file from this release. Verify the checksum,
extract the archive to a permanent folder, and run these commands from that
folder:

```text
codex plugin marketplace add .
codex plugin add cro@cro-local
```

Open a new Codex session and look for `$cro:resource-director`. See
[Installation and recovery](docs/INSTALL.md) for requirements, hook enrollment
and rollback. CRO uses the MIT License.
