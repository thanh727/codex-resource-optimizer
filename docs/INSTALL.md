# Install and verify CRO

CRO supports offline retrieval directly from its source tree. The plugin and
CRO-FIRST hooks are separate registrations in Codex. Start with a clean Codex
profile when validating a new version. Keep the existing production profile
until the platform acceptance checks pass.

## macOS and Linux

Use a native Codex CLI with the `plugin` subcommand, a system IANA timezone
database and Python 3.11 or later. Run these commands from the CRO checkout:

```sh
python3 -B plugins/cro/tools/cro.py --help
codex plugin marketplace add .
codex plugin add cro@cro-local
codex plugin list -m cro-local
```

Start a new Codex process and check for `$cro:resource-director`. An Observe
scheduler that was installed with an older CRO release continues to use its
existing lifecycle version until explicitly migrated.

## Windows native

Use native Codex and Python 3.13 or later in PowerShell. Install dependencies
into a dedicated virtual environment. Keep CRO state in a directory owned by
the current account with a discretionary ACL limited to that account, SYSTEM
and Administrators. CRO rejects reparse points and unexpected access grants.
Use a local filesystem which supports the required ACL and hard-link checks.

```powershell
py -3.13 -m venv .venv
.\.venv\Scripts\python.exe -m pip install -r requirements-windows.txt
.\.venv\Scripts\python.exe -B plugins/cro/tools/cro.py --help
codex plugin marketplace add .
codex plugin add cro@cro-local
codex plugin list -m cro-local
```

## CRO-FIRST health and recovery

CRO-FIRST requires a new native hook registration for the selected deployment.
Prepare the registry with `scripts/cro_runtime.py --state REGISTRY prepare-global
--observe-state OBSERVE_STATE --recovery-codex-home CODEX_HOME` using the same
Python executable that manages the deployment. `OBSERVE_STATE` must already
hold an active collector deployment for this release. Use `hook-config` to
inspect exact commands, then `register --codex-home CODEX_HOME` and approve the
definitions through Codex's native hook interface.

The configured hook waits at most 1.5 seconds for renewed health. Concurrent
starts share the same local refresh window and observation lock. A receipt for
an older attempt, a receipt over 180 seconds old, or a degraded receipt cannot
activate the hook. Recovery returns to normal after a subsequent clean scan.
A disabled or mismatched deployment and structurally invalid health evidence
require inspection. A scan with rejected records reports `data_rejected`;
source I/O failures and collector errors have separate reason codes.

## Upgrade, rollback and uninstall

Close sessions that use the package before replacing its marketplace source.
Archive the current marketplace source and the CRO registry, Observe state
and Codex hook registration. Verify the existing version and source on the
same Codex profile. Lifecycle registration is bound to the executing code and
must be enrolled and reviewed for the new installer version.

Use `scripts/cro_runtime.py --state REGISTRY rollback --codex-home CODEX_HOME`
to restore the prior hook file when it still matches the registration receipt.
For plugin removal, run `codex plugin remove cro@cro-local` and then
`codex plugin marketplace remove cro-local` if the marketplace is no longer
used. Restore an earlier plugin using its original pinned checkout and the
same marketplace commands. Keep Observe data for inspection or recovery.
