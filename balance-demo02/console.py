"""Local operational console for the frozen DEMO-01.1 runner. Standard library only."""
import argparse
import hashlib
import io
import json
import os
from pathlib import Path
import re
import sqlite3
import subprocess
import sys
import zipfile
from contextlib import closing
from datetime import datetime, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import urlsplit, parse_qs

HERE = Path(__file__).resolve().parent
DEFAULT_ROOT = HERE.parent / 'balance-demo011'
RUNNER = 'b5c17e39a7c36faeaf2a89c743ccfac8d008d39e8c4928708da63bcdfc1fa1b1'
PINS = {'balance_demo_dispatch_qnx':'7291ab805af50d898a018ccd778b61a2d823641303a77bf52216c744ba88812d',
        'balance_demo_settle_qnx':'05efd0eac415395e5f2435fb8eae41a44b5b82f332ba7e3b309d66efa1488c9c'}
RUNTIME = {'balance_demo.py':RUNNER,
 'qnx_balance_demo.c':'273a6081a9920f447b5ae5897dba76d85aba7f2e5e5a11d13e86bb8cd779820f',
 'runtime/ipc101.py':'57d0429fdcdcfe54b73550e9d261eb7ea632ca2f1034c68c4ce6b19fd1bdc3ea',
 'runtime/ipc10_base/ipc09_base/ipc08_base/ipc071_base/ipc06_base/qnx_ipc05_2_agent.py':'52c29f4b273b9d4d6ac5143fc4f389305578026e706a32dbbbffd3d13b76ac30',
 'runtime/ipc10_base/ipc09_base/ipc08_base/ipc071_base/ipc07.py':'dfb6d5b40efba56a7c1a99a6bf9edde2f9370f3e5ad45223c77083937092d879',
 'runtime/ipc10_base/ipc10.py':'338e545781722adb0298c68b3a0ae90e9042a548b5c2411115c3be6c3bf5f619',
 'runtime/ipc10_base/ipc10_common.h':'c36cd9263c1c7c106ee727a5f7abbf5ffe0b348c274041a71c20bcea249274db',
 'runtime/ipc10_base/qnx_ipc10_settle.c':'d08a97153ff98889d2753c685403ca89fce4ece1df9e19143d1d027e61ee7d84'}
NAME = re.compile(r'balance-demo-(?:controls|live|self-test)-evidence-\d{8}T\d{12}Z|balance-demo011-recovery-evidence-\d{8}T\d{12}Z')
FILES = ('ledger.sqlite','journal.jsonl','summary.json')
MAX_FILE = 64 * 1024 * 1024

def sha(data): return hashlib.sha256(data).hexdigest()
def read_file(p):
    if p.is_symlink() or not p.is_file(): raise ValueError('Missing or linked file: '+p.name)
    with p.open('rb') as f: data=f.read(MAX_FILE+1)
    if len(data)>MAX_FILE: raise ValueError('File exceeds console limit: '+p.name)
    return data

def trial_path(root,name):
    if not NAME.fullmatch(name): raise ValueError('Invalid trial name')
    p=root/name
    if p.is_symlink() or not p.is_dir() or p.resolve().parent != root.resolve(): raise ValueError('Trial directory not available')
    return p

def read_ledger(p):
    db=p/'ledger.sqlite'
    if db.is_symlink() or not db.is_file(): raise ValueError('Ledger not available yet')
    # Do not use immutable=1 on active trials: committed WAL state must remain visible.
    with closing(sqlite3.connect(db.resolve().as_uri()+'?mode=ro',uri=True,timeout=1)) as c:
        c.execute('PRAGMA query_only=ON'); c.execute('BEGIN')
        meta={k:json.loads(v) for k,v in c.execute('SELECT k,v FROM meta')}
        dispatch=[{'case':i,'scenario':s} for i,s in c.execute('SELECT case_id,scenario FROM dispatches ORDER BY rowid')]
        states={k:json.loads(v) for k,v in c.execute('SELECT case_id,state FROM cases')}
        events=[dict(seq=n,**json.loads(v)) for n,v in c.execute('SELECT seq,data FROM events ORDER BY seq')]
        c.rollback()
    return meta,dispatch,states,events

def snapshot(root,name):
    p=trial_path(root,name);meta,dispatch,states,events=read_ledger(p)
    conf=meta.get('config',{}); mode=conf.get('mode','unknown')
    summary=None; manifest_present=(p/'SHA256SUMS').is_file()
    if (p/'summary.json').is_file():
        try: summary=json.loads(read_file(p/'summary.json'))
        except (ValueError,OSError): pass # export may still be in progress
    cases=[]
    for row in dispatch:
        cid=row['case']; s=states.get(cid) or {}; ev=[e for e in events if e.get('case')==cid]
        model=s.get('model') or next((e['result'] for e in reversed(ev) if e['event']=='arm_completed' and e.get('arm')=='model'),{})
        rules=s.get('rules') or next((e['result'] for e in reversed(ev) if e['event']=='arm_completed' and e.get('arm')=='rules'),{})
        kill=next((e for e in ev if e['event']=='controller_killed'),{})
        replace=next((e for e in ev if e['event']=='controller_recovered'),{})
        command=s.get('initial_view',{}).get('evidence',{}).get('command.txt',{}).get('text')
        current=s.get('final_view') or s.get('current_view') or s.get('initial_view') or {}
        cases.append(dict(**row,status=s.get('status','REGISTERED_STATE_NOT_COMMITTED'),phase=s.get('phase'),
            objective=command,producer_pid=s.get('producer_pid'),terminated_pid=kill.get('controller_pid'),replacement_pid=replace.get('new_pid'),
            done=current.get('done'),reference=s.get('reference'),model=model,rules=rules,admitted=s.get('model_admitted'),
            source=s.get('decision_source'),receipt=s.get('receipt'),attempts=s.get('attempts',[]),
            evidence=current.get('evidence',{}), events=ev, state=s))
    return {'trial':name,'config':conf,'mode':mode,'summary':summary,'manifest_present':manifest_present,
            'cases':cases,'events':events,'last_seq':events[-1]['seq'] if events else 0,
            'counts':{'dispatches':sum(e['event']=='dispatch_begin' for e in events),
                      'registered':len(dispatch),'settled':sum(c['status']=='SETTLED' for c in cases),
                      'open':sum(c['status'].startswith('OPEN_') for c in cases),
                      'other':sum(c['status']!='SETTLED' and not c['status'].startswith('OPEN_') for c in cases),
                      'model_calls':sum(e['event']=='model_request' for e in events),
                      'fallbacks':sum(e['event']=='deterministic_fallback_selected' for e in events)},
            'read_at':datetime.now(timezone.utc).isoformat()}

def list_trials(root):
    out=[]
    for p in root.iterdir():
        if not NAME.fullmatch(p.name) or p.is_symlink() or not p.is_dir(): continue
        try:
            s=snapshot(root,p.name)
            out.append({'name':p.name,'mode':s['mode'],'qualification':(s['summary'] or {}).get('qualification'), 'manifest_present':s['manifest_present'], 'last_seq':s['last_seq']})
        except (OSError,ValueError,sqlite3.Error) as e: out.append({'name':p.name,'error':str(e)})
    return sorted(out,key=lambda x:x['name'].rsplit('-',1)[-1],reverse=True)

def export_bytes(root,name):
    p=trial_path(root,name)
    # Only finalized artifacts. Validate the exact bytes that will be sent, not a later reread.
    if any((p/('ledger.sqlite'+s)).exists() for s in ('-wal','-shm','-journal')): raise ValueError('Ledger sidecar present; export unavailable')
    manifest=read_file(p/'SHA256SUMS'); entries={}
    for line in manifest.decode('ascii').splitlines():
        h,f=line.split(maxsplit=1)
        if f not in FILES or f in entries or not re.fullmatch('[0-9a-f]{64}',h): raise ValueError('Unexpected manifest entry')
        entries[f]=h
    if set(entries)!=set(FILES): raise ValueError('Incomplete manifest')
    data={f:read_file(p/f) for f in FILES}
    if any(sha(data[f])!=entries[f] for f in FILES): raise ValueError('Evidence manifest mismatch')
    # Confirm journal and SQLite agree on the captured bytes (Python 3.11+).
    with closing(sqlite3.connect(':memory:')) as c:
        c.deserialize(data['ledger.sqlite']); c.execute('PRAGMA query_only=ON')
        if c.execute('PRAGMA integrity_check').fetchall()!=[('ok',)]: raise ValueError('Ledger integrity failure')
        rows=[dict(seq=n,**json.loads(v)) for n,v in c.execute('SELECT seq,data FROM events ORDER BY seq')]
        if rows!=[json.loads(l) for l in data['journal.jsonl'].splitlines()]: raise ValueError('Journal/ledger disagreement')
    if not isinstance(json.loads(data['summary.json']).get('qualification'),str): raise ValueError('No qualification summary')
    buf=io.BytesIO()
    with zipfile.ZipFile(buf,'w',zipfile.ZIP_DEFLATED) as z:
        for f,v in {**data,'SHA256SUMS':manifest}.items(): z.writestr(name+'/'+f,v)
    return buf.getvalue()

def run(root,mode):
    for f,h in {**RUNTIME,**PINS}.items():
        if sha(read_file(root/f))!=h: raise ValueError('Frozen baseline mismatch: '+f)
    if not sys.stdin.isatty(): raise ValueError('Use an interactive terminal for operation authorization')
    print('This initiates FOUR NEW simulated valve operations, with intentional host controller termination. No retry or reuse of old cases.')
    print('Mode:',mode,'| Frozen runtime:',root)
    if input('Type START '+mode.upper()+' to authorize: ')!='START '+mode.upper(): return 2
    lock=root/'DEMO02-launch.reservation'
    stamp=datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%S%fZ')
    out=root/('balance-demo-'+mode+'-evidence-'+stamp)
    with lock.open('x',encoding='utf-8') as f:
        f.write(str(out)+'\n'); f.flush();os.fsync(f.fileno())
    print('Starting frozen runner; password entered only in this terminal. Watch the console in another terminal/browser.',flush=True)
    rc=subprocess.call([sys.executable,str(root/'balance_demo.py'),'--'+mode,'--output',str(out)],cwd=root)
    if rc==0:
        try:
            export_bytes(root,out.name)
            if json.loads(read_file(out/'summary.json'))['qualification']!='PASS': raise ValueError('Runner summary not PASS')
        except Exception as e: print('Reservation retained:',e);return 2
        lock.unlink()
    else: print('Reservation retained; preserve the trial and investigate before any new operation.')
    return rc

def handler(root,port):
    class Handler(BaseHTTPRequestHandler):
        def send(self,status,body,typ,filename=None):
            self.send_response(status);self.send_header('Content-Type',typ);self.send_header('Content-Length',str(len(body)))
            self.send_header('Cache-Control','no-store');self.send_header('X-Content-Type-Options','nosniff');self.send_header('X-Frame-Options','DENY');self.send_header('Referrer-Policy','no-referrer')
            self.send_header('Content-Security-Policy',"default-src 'none'; script-src 'self'; style-src 'self'; connect-src 'self'; base-uri 'none'; frame-ancestors 'none'; form-action 'none'")
            if filename:self.send_header('Content-Disposition','attachment; filename="'+filename+'"')
            self.end_headers();self.wfile.write(body)
        def js(self,status,obj):self.send(status,json.dumps(obj,ensure_ascii=False).encode(),'application/json; charset=utf-8')
        def do_GET(self):
            if self.headers.get('Host')!=f'127.0.0.1:{port}': self.js(403,{'error':'Loopback host required'});return
            u=urlsplit(self.path); q=parse_qs(u.query)
            try:
                static={'/':('index.html','text/html'),'/app.js':('app.js','text/javascript'),'/style.css':('style.css','text/css')}
                if u.path in static:
                    f,t=static[u.path];self.send(200,read_file(HERE/f),t+'; charset=utf-8')
                elif u.path=='/api/trials':self.js(200,{'root':str(root),'trials':list_trials(root)})
                elif u.path=='/api/trial':self.js(200,snapshot(root,q.get('name',[''])[0]))
                elif u.path=='/api/export':
                    name=q.get('name',[''])[0];self.send(200,export_bytes(root,name),'application/zip',name+'.zip')
                else:self.js(404,{'error':'Not found'})
            except (OSError,ValueError,sqlite3.Error,KeyError) as e:self.js(409,{'error':str(e)})
        def do_POST(self):self.js(405,{'error':'Read-only browser interface. Authorize operations in the terminal.'})
        def log_message(self,*a):pass
    return Handler

def main():
    ap=argparse.ArgumentParser(description=__doc__);ap.add_argument('--root',type=Path,default=DEFAULT_ROOT);ap.add_argument('--port',type=int,default=8765);ap.add_argument('--run',choices=('controls','live'));args=ap.parse_args();root=args.root.resolve()
    if not root.is_dir():ap.error('Runtime/evidence directory not found: '+str(root))
    try:
        if args.run:return run(root,args.run)
        with ThreadingHTTPServer(('127.0.0.1',args.port),handler(root,args.port)) as server:
            print(f'BALANCE console: http://127.0.0.1:{args.port}/\nEvidence root: {root}\nRead-only browser; Ctrl+C stops console only.',flush=True)
            try:server.serve_forever()
            except KeyboardInterrupt:pass
    except (ValueError,OSError,sqlite3.Error) as e: print('BLOCKED:',e,file=sys.stderr);return 2
    return 0
if __name__=='__main__':sys.exit(main())
