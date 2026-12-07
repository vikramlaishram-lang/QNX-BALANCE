# Recorded qualification results

Three recorded QNX trials were available during RC1 assembly. Their evidence manifests were verified against archive bytes. `recorded-results.json` is a derived aggregate, not a ledger and not a new run. The original detailed audits are development records; the aggregate does not replace raw evidence.

| Measure | Integrated controls | Integrated live model | Console-launched controls |
|---|---:|---:|---:|
| Native operations | 4 | 4 | 4 |
| Controller terminations (reported gates) | 4 | 4 | 4 |
| Native settlement attempts | 6 | 4 | 6 |
| Settled / open | 1 / 3 | 1 / 3 | 1 / 3 |
| Model calls | 0 | 11 | 0 |
| Model correct candidates | N/A | 2/4 | N/A |
| Correct admitted model reports | N/A | 0 | N/A |
| Model settlements | N/A | 0 | N/A |
| Deterministic fallback cases | 3 | 4 | 3 |
| Runner qualification | PASS | PASS | PASS |

Controls use deliberately injected proposals, not model inference. Native rejection of an incorrect positive claim is exercised in controls. The live run instead blocked all four model reports at host admission; only deterministic fallback proposals reached native settlement. No unsupported receipts or redispatch were recorded in these trials. Do not add the trials together as a general reliability rate.

## RC1 local assembly checks

The unchanged runtime was executed on Linux with real process termination and compiled native C components, with pipe transport instead of QNX IPC. It reported 11/11 gates, four operations and six native checks. The console's 8 tests passed using the original qualification archive; the new release adapter's 6 mocked tests passed. The runtime and console source bytes match their original manifests. No new live QNX or model execution occurred in RC1 assembly. 

## Final RC1 Windows/QNX rehearsal — 7 December 2026

After assembly, the original developer compiled both native executables with QNX SDP 8.0 in a clean extraction. Both reported SHA-256 hashes matched the historical qualification pins. The release adapter then ran controls on the existing QNX target, whose installed binary hashes matched the local build. This was not a fresh deployment to a new target.

The final archived summary records 11/11 gates passing, 4 dispatches, 4 controller terminations, 6 native settlement attempts, 1 settled case, 3 held open cases, no redispatch, no unsupported receipts and zero model calls. The wrong positive control was rejected. The final build provenance and evidence manifest agree with the frozen source pins. These are recorded results, not an independently observed QNX build or remote execution. The raw evidence remains private.

The final controls result does not establish model reliability or change the negative live-model findings above. Automatic browser refresh during execution remains independently unconfirmed.
