"""RC1 packaging adapter. Never alters the frozen recovery runtime."""
import argparse, hashlib, json, os, shutil, subprocess, sys, tempfile
from datetime import datetime, timezone
from pathlib import Path
ROOT=Path(__file__).resolve().parent
RT=ROOT/'balance-demo011'
sys.path.insert(0,str(ROOT/'balance-demo02'))
import console as c
PIN=RT/'BUILD-PINS.json'

def sha(p): return c.sha(c.read_file(p))
def check_sources():
    for name,h in c.RUNTIME.items():
        if sha(RT/name)!=h: raise ValueError('Frozen source mismatch: '+name)
    lines=(RT/'RUNTIME_SHA256SUMS').read_text('ascii').splitlines()
    if dict((f,h) for h,f in (line.split(maxsplit=1) for line in lines))!=c.RUNTIME: raise ValueError('Runtime manifest differs from frozen pins')
    for line in (ROOT/'SOURCE_SHA256SUMS').read_text('ascii').splitlines():
        h,f=line.split(maxsplit=1)
        if sha(ROOT/f)!=h: raise ValueError('Release source mismatch: '+f)

def build():
    if PIN.exists() or any((RT/f).exists() for f in c.PINS): raise ValueError('Build artifacts already exist. Preserve them; use a fresh extraction for a new build.')
    qcc=shutil.which('qcc') or shutil.which('qcc.exe')
    if not qcc: raise ValueError('qcc not found; initialize QNX SDP 8.0 environment first')
    with tempfile.TemporaryDirectory(dir=RT) as t:
        temp=Path(t)
        sources=['qnx_balance_demo.c','runtime/ipc10_base/qnx_ipc10_settle.c']
        commands=[]
        for f,source in zip(c.PINS,sources):
            args=[qcc,'-Vgcc_ntox86_64','-Wall','-Wextra','-Werror',source,'-o',str(temp/f)]
            subprocess.run(args,cwd=RT,check=True);commands.append(args)
        pins={f:sha(temp/f) for f in c.PINS}
        for f in pins: shutil.copyfile(temp/f,RT/f)
        with PIN.open('x',encoding='utf-8') as h: json.dump({'kind':'new-local-qnx-build','binary_sha256':pins,'runtime_sources':c.RUNTIME,'commands':commands},h,indent=2)
    print('BUILD_COMPLETE; newly built hashes (not historical qualification):',json.dumps(pins))

def adopt(source):
    if PIN.exists() or any((RT/f).exists() for f in c.PINS): raise ValueError('Existing artifacts; use a fresh extraction')
    for f,h in c.PINS.items():
        if sha(source/f)!=h: raise ValueError('Historical binary hash mismatch: '+f)
    for f in c.PINS: shutil.copyfile(source/f,RT/f)
    with PIN.open('x',encoding='utf-8') as h: json.dump({'kind':'historical-pinned-binaries','binary_sha256':c.PINS,'runtime_sources':c.RUNTIME},h,indent=2)
    print('HISTORICAL_BINARIES_MATCH')

def run(mode,host):
    if not host or any(ch.isspace() for ch in host): raise ValueError('Explicit QNX host required')
    pins=json.loads(PIN.read_text('utf-8'))
    if pins.get('runtime_sources')!=c.RUNTIME or set(pins.get('binary_sha256',{}))!=set(c.PINS): raise ValueError('Invalid build pins')
    if pins['kind']=='historical-pinned-binaries' and pins['binary_sha256']!=c.PINS: raise ValueError('Historical pins changed')
    if pins['kind'] not in ('historical-pinned-binaries','new-local-qnx-build'): raise ValueError('Unknown build provenance')
    for f,h in pins['binary_sha256'].items():
        if sha(RT/f)!=h: raise ValueError('Build hash mismatch: '+f)
    if not sys.stdin.isatty(): raise ValueError('Interactive terminal required')
    print('FOUR NEW simulated operations, intentional host controller termination; no old cases reused. Target:',host,'|',pins['kind'])
    if input('Type START '+mode.upper()+' to authorize: ')!='START '+mode.upper(): return 2
    lock=RT/'DEMO02-launch.reservation'
    out=RT/('balance-demo-'+mode+'-evidence-'+datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%S%fZ'))
    with lock.open('x',encoding='utf-8') as f: f.write(str(out)+'\n');f.flush();os.fsync(f.fileno())
    rc=subprocess.call([sys.executable,str(RT/'balance_demo.py'),'--'+mode,'--host',host,'--output',str(out)],cwd=RT)
    if rc: print('Reservation retained; inspect evidence; do not retry.');return rc
    c.export_bytes(RT,out.name)
    if json.loads(c.read_file(out/'summary.json'))['qualification']!='PASS': raise ValueError('Qualification not PASS; reservation retained')
    lock.unlink();return 0

def main():
    p=argparse.ArgumentParser(description=__doc__); sub=p.add_subparsers(dest='action',required=True)
    for action in ('verify','build'):sub.add_parser(action)
    a=sub.add_parser('adopt');a.add_argument('source',type=Path)
    a=sub.add_parser('run');a.add_argument('mode',choices=['controls','live']);a.add_argument('--host',required=True)
    args=p.parse_args()
    try:
        check_sources()
        if args.action=='verify': print('RELEASE_SOURCES_VERIFIED');return 0
        if args.action=='build':build();return 0
        if args.action=='adopt':adopt(args.source);return 0
        return run(args.mode,args.host)
    except (OSError,ValueError,KeyError,subprocess.SubprocessError) as e: print('BLOCKED:',e,file=sys.stderr);return 2
if __name__=='__main__':sys.exit(main())
