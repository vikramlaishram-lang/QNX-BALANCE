# Reproduction and limits

## Test commands

From repo root, Python 3.11+:

```text
python release.py verify
python test_release.py
```

The release tests mock the QNX compiler and runner; they test artifact pins, overwrite prevention, authorization, and reservation retention. They do not exercise a real QNX compiler or remote target.

On Linux with `cc` available:

```text
python balance-demo011/balance_demo.py --self-test
```

This executes actual processes and compiled simulator code, using local pipe transport, not native QNX IPC. It makes no model calls and creates a new local experiment directory. On a machine with the private original qualification archive available:

```text
python balance-demo02/test_console.py /path/to/DEMO011-FINAL-QUALIFICATION.zip
```

The console tests use copies of actual historical evidence; raw archive not bundled in public candidate. They check ledger inspection, export, tamper rejection, committed visibility and HTTP read-only behavior. For a fresh deployment, follow INSTALL.md and observe actual browser changes while a run is active; this was not independently confirmed on the original Windows browser. Keep all negative runs.

## Limits and authority

- Simulated valve only; independent observer is a separate process reading simulated state, not a physical sensor.
- QNX executes the native operations and settlement verifier; controller and ledger run on Windows. QNX message passing is real in remote mode, not in the Linux self-test.
- Host supervisor must survive. The experiment uses intentional checkpoint-bound host controller termination; arbitrary crashes, power loss and concurrent execution are not qualified. Reinvestigation after replacement starts a fresh model episode.
- Consequence publication is timed in the fixture. Stable repeated scans are not atomic; the two scans are not separately retained in live journals.
- Model reports are advisory; deterministic reference investigator runs for every case. Native C settlement validates fixed operational evidence semantics. Software separation is not OS-enforced isolation; same QNX account. The wrapper pin manifest is a local integrity record, not a signed build attestation.
- Open cases are not monitored indefinitely. A completed epoch is not an operational resolution. No physical, safety-certified or production readiness claim.
- The integrated live model had zero admitted reports; no comparative advantage shown. Do not describe deterministic fallback as AI success.
- The retained source contains historical recovery-specific case IDs, hash constants and a default private-network address for reproducibility; normal RC1 execution uses an explicit host. Historical migration commands are not a fresh deployment workflow. No live credentials or raw historical archives are bundled in repo/.
