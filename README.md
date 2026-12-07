# BALANCE | QNX recovery demonstrator

**Persistent responsibility across execution and recovery failure**

Version: v0.1 RC1 — competition release candidate, 7 December 2026. Released under the [MIT License](LICENSE). Experimental simulator, not a certified or production-ready control system.

When a QNX operation loses its acknowledgement, repeating it can be unsafe. BALANCE retains its case identity, observes the consequences of the original operation, and restarts the recovery controller if it is terminated. Native settlement checks the recorded evidence before accepting a terminal outcome. If the evidence is missing, contradictory or stale, the case remains open.

## Architecture

```text
Windows host: durable SQLite case + supervising process
    |                                         |
    | SSH/SFTP                                | read-only browser (loopback)
    v                                         v
QNX 8.0 target: MsgSend / MsgReceive       Operational console
    -> server delegates valve operation
    -> server dies; client loses reply
    -> independent executor and observer publish evidence
    -> replacement host controller detects evidence change
    -> model investigation + deterministic reference investigation
    -> evidence admission / explicit fallback
    -> independent native C settlement -> receipt or open case
```

The model has no write, dispatch, retry or settlement action. The deterministic investigator runs for every case, including when a model report is available. Separation is implemented by the software interfaces, not by distinct OS privileges. The equipment is a simulated valve, not physical plant. A surviving host supervisor intentionally terminates the recovery controller at a checkpoint. No operation is automatically retried. Open cases persist but are not monitored indefinitely.

## Start here

- [Build and run](docs/INSTALL.md): QNX 8.0 x86-64, Windows Python, SSH, controls and optional Ollama trial.
- [Recorded results](docs/RESULTS.md) and [derived data](docs/recorded-results.json): actual recorded runs; no raw private logs included in the public source tree.
- [Reproduction and limitations](docs/QUALIFICATION.md): tests, boundaries, deployment differences.

The two source directories preserve the DEMO-01.1 and DEMO-02 execution paths. `release.py` is a new packaging adapter that permits an explicit target host and pins binaries compiled locally, or imports the exact historical binaries. It does not change native settlement or the frozen runner. The original console launcher still has its historical binary pins; use the release adapter for fresh builds.

## Development status

The integrated runtime passed the recorded control and live-model trials on QNX. In the final RC1 rehearsal, the original developer compiled both native executables with QNX SDP 8.0; their recorded hashes matched the historical pins. The release adapter subsequently reported all 11 controls gates passing on the existing QNX target (four operations, one settlement, three held open). No fresh binary transfer was needed on that target. The archive records are consistent with the reported build and run; this is not independent QNX compiler or hardware verification. In that integrated live trial, the model produced 2/4 correct candidates, 0/4 admitted reports and zero settlements. Deterministic fallback produced all four final dispositions. No comparative intelligent advantage has been demonstrated. See results and limitations before making claims.

No QNX SDK, image, licence key, binary, model weights, raw historical execution archive or private research archive is shipped in this source tree. Install QNX and the model under their respective terms. This project is not affiliated with or endorsed by QNX.
