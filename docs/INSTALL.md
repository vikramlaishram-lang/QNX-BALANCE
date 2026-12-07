# Installation and execution

## 1. Prerequisites

- Windows host with Python 3.11+ (historical environment Python 3.13) and SQLite deserialize support. An existing working Python virtual environment may be reused.
- QNX SDP 8.0 with x86-64 GCC toolchain, a running QNX 8.0 x86-64 target with sufficient writable home storage, SSH/SFTP, a `user1` account and a verified host key. Obtain SDK and VM image independently under QNX's licence. The original demonstration used a VMware VM. This is not a physical equipment controller.
- For optional live investigation only: Ollama on the host at `127.0.0.1:11434`, `qwen3:8b` with digest `500a1f067a9f782620b40bee6f7b0c89e17ae61f686b92c24933e4ca4b2b8b41`. `ollama pull qwen3:8b` may fetch a different revision; the runtime rejects a different digest. Do not change the pin to obtain a pass. Controls require no model.

All commands below are PowerShell unless explicitly labelled CMD. Run from the repository root (the `repo` directory in the original RC1 archive). Set `$QnxHost` to your own target address. No passwords in scripts or environment files. Verify the target SSH fingerprint by a trusted method before accepting it into `known_hosts`; do not disable host checking. The runner uses HMAC-SHA2-256 and refuses unknown host keys.

## 2. Host environment

```powershell
py -3.13 -m venv .venv
$Py = (Resolve-Path .\.venv\Scripts\python.exe).Path
& $Py -m pip install -r requirements.txt
& $Py release.py verify
```

If already installed, set `$Py` to the path of the existing environment's `python.exe`. In a fresh terminal set `$Py` again. Dependencies are compatibility ranges, not a full lock; record `pip freeze` privately for reproduction. Python import paths are retained when the runtime launches direct interpreter child processes.

## 3. Build or reuse historical binaries (choose one)

Fresh build: initialize the QNX environment using the installed `qnxsdp-env.bat` in **CMD** (adjust its installation path). Then run the following in that initialized CMD from `repo`:

```cmd
.venv\Scripts\python.exe release.py build
```

If using a different Python environment, substitute its full quoted executable path. The adapter invokes `qcc -Vgcc_ntox86_64 -Wall -Wextra -Werror` separately on `qnx_balance_demo.c` and `runtime/ipc10_base/qnx_ipc10_settle.c` in `balance-demo011`. It records new build hashes and refuses to overwrite existing artifacts. Fresh hashes may differ from the historical builds; new build pins are **not** historical qualification. No compiler or target is bundled.

For the original developer only, instead of building:

```powershell
& $Py release.py adopt "$env:USERPROFILE\qnx-lab\balance-demo011"
```

Both original executable hashes must match the historical pins exactly. No transfer is needed if the same verified executables remain installed on the same QNX target. Otherwise use the deployment instructions below.

## 4. Deploy fresh binaries (dedicated test target only)

```powershell
$QnxHost = Read-Host 'QNX target address'
ssh -m hmac-sha2-256 "user1@$QnxHost" "uname -a; id; df -h"
scp -o MACs=hmac-sha2-256 .\balance-demo011\balance_demo_dispatch_qnx .\balance-demo011\balance_demo_settle_qnx "user1@${QnxHost}:~/"
ssh -m hmac-sha2-256 "user1@$QnxHost" "chmod u+x ~/balance_demo_dispatch_qnx ~/balance_demo_settle_qnx && test -x ~/balance_demo_dispatch_qnx && test -x ~/balance_demo_settle_qnx && echo EXECUTABLE_PREFLIGHT_PASS"
```

Use a dedicated simulator VM; the SCP command writes those named executables in its home directory, so preserve existing installations first. The runtime independently checks remote binary bytes against local hashes on connection. No QNX security settings need to be disabled. QNX target setup and compiler availability depend on your licensed installation; see official documentation at https://www.qnx.com/developers/docs/8.0/.

## 5. Launch read-only console

```powershell
& $Py .\balance-demo02\console.py
```

Open http://127.0.0.1:8765/ in a browser. No QNX access or inference is needed to view existing ledgers. The default root is the sibling `balance-demo011` folder. An empty list on first launch is normal. Use `--root` to view existing original qualification directories without copying them. Keep the console loopback-only; any local process may read its records.

For an offline experiment on Linux, see the self-test in [QUALIFICATION.md](QUALIFICATION.md). Raw live QNX evidence is not distributed with this repository.

## 6. Authorized controls (second terminal)

```powershell
$Py = (Resolve-Path .\.venv\Scripts\python.exe).Path
$QnxHost = Read-Host 'QNX target address'
& $Py release.py run controls --host $QnxHost
```

Use your existing Python path instead if appropriate. Type `START CONTROLS` only when ready to create four new experimental operations and terminate the test host controllers. Enter the QNX password at the terminal prompt. No existing case is retried. Keep the browser following the newest trial. A successful controls run should report `PASS`, 4 dispatches, 6 native settlement attempts, 1 settled case, 3 open cases, 0 model requests. If blocked, preserve the trial and reservation. Do not delete the reservation or blindly retry.

After reviewing controls, optionally run:

```powershell
& $Py release.py run live --host $QnxHost
```

Authorize with `START LIVE`. Model settings: thinking off, temperature 0, context 8192, output cap 1536, 180-second request timeout; 8 decisions, 9 reads per case. Outcomes may differ; report actual results. Model failure is not concealed by fallback. A system PASS does not establish model qualification.

The release launcher uses a local reservation, source hashes and recorded build pins. It is not a security boundary against other processes or malicious local edits. The original console's on-screen CMD commands target its historical launcher; for this release use `release.py run ... --host ...` as above. The browser cannot launch an operation. Export finalized evidence using the console; review exported metadata before sharing.
