"""IPC-07.1: durable host supervisor, replaceable decision worker, native IPC-06 settlement.
Controlled process-crash experiment, not a daemon or an OS privilege boundary.
"""
import argparse
import contextlib
import getpass
import hashlib
import json
import os
from pathlib import Path
import queue
import re
import sqlite3
import shutil
import stat
import subprocess
import sys
import threading
import time
from datetime import datetime, timezone

BASE = Path(__file__).resolve().parent
sys.path.insert(0, str(BASE / 'ipc06_base'))
import qnx_ipc05_2_agent as old

MODEL = 'qwen3:8b'
DIGEST = '500a1f067a9f782620b40bee6f7b0c89e17ae61f686b92c24933e4ca4b2b8b41'
PIN = '52c29f4b273b9d4d6ac5143fc4f389305578026e706a32dbbbffd3d13b76ac30'
A, N, U = old.STATES
MODES = {'before': N, 'after': A, 'invalid': U, 'lost-before': U, 'lost-after': A}
CONTROLS = [('before', A), ('before', N), ('after', A), ('invalid', U), ('lost-before', U), ('lost-after', A)]
DISPATCH = 'ipc07_dispatch_qnx'
SETTLE = 'ipc07_settle_qnx'
TERMINAL = {'SETTLED', 'OPEN_HELD', 'OPEN_REJECTED', 'OPEN_INCONCLUSIVE', 'OPEN_CONFLICT', 'OPEN_SETTLEMENT_UNKNOWN'}


def require(ok, message):
    if not ok:
        raise RuntimeError(message)


def dumps(o):
    return json.dumps(o, ensure_ascii=True, sort_keys=True, separators=(',', ':'))


def digest(b):
    return hashlib.sha256(b).hexdigest()


def sha(p):
    return digest(Path(p).read_bytes())


def stamp():
    return datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%S%fZ')


def send(o, pipe=None):
    pipe = pipe or sys.stdout
    pipe.write(dumps(o) + '\n')
    pipe.flush()


def recv():
    line = sys.stdin.readline()
    if not line:
        raise EOFError('parent pipe closed')
    return json.loads(line)


class Ledger:
    """SQLite commits case checkpoints and their audit event in the same transaction."""
    def __init__(self, path):
        self.db = sqlite3.connect(path / 'ledger.sqlite', timeout=15)
        self.db.execute('PRAGMA journal_mode=DELETE')
        self.db.execute('PRAGMA synchronous=FULL')
        self.db.executescript('''CREATE TABLE IF NOT EXISTS meta(k TEXT PRIMARY KEY,v TEXT NOT NULL);
        CREATE TABLE IF NOT EXISTS dispatches(case_id TEXT PRIMARY KEY, scenario TEXT NOT NULL, injected TEXT);
        CREATE TABLE IF NOT EXISTS cases(case_id TEXT PRIMARY KEY, state TEXT NOT NULL);
        CREATE TABLE IF NOT EXISTS events(seq INTEGER PRIMARY KEY AUTOINCREMENT, data TEXT NOT NULL);''')

    def event(self, event, **data):
        self.db.execute('INSERT INTO events(data) VALUES (?)', (dumps({'at': old.now(), 'pid': os.getpid(), 'event': event, **data}),))
        self.db.commit()

    def meta(self, key, default=None):
        row = self.db.execute('SELECT v FROM meta WHERE k=?', (key,)).fetchone()
        return json.loads(row[0]) if row else default

    def mark(self, key, val, event, **data):
        with self.db:
            self.db.execute('INSERT OR REPLACE INTO meta VALUES (?,?)', (key, dumps(val)))
            self.db.execute('INSERT INTO events(data) VALUES (?)', (dumps({'at':old.now(),'pid':os.getpid(),'event':event,**data}),))

    def registered(self):
        return {c: {'scenario':m, 'injected':p} for c,m,p in self.db.execute('SELECT * FROM dispatches')}

    def register_dispatch(self, case, scenario, injected):
        with self.db:
            self.db.execute('INSERT INTO dispatches VALUES (?,?,?)', (case, scenario, injected))
            self.db.execute('INSERT INTO events(data) VALUES (?)', (dumps({'at':old.now(),'pid':os.getpid(),'event':'dispatch_registered','case':case,'scenario':scenario,'injected':injected}),))

    def get(self, case):
        row = self.db.execute('SELECT state FROM cases WHERE case_id=?', (case,)).fetchone()
        return json.loads(row[0]) if row else None

    def checkpoint(self, case, state, event, **data):
        with self.db:
            self.db.execute('INSERT OR REPLACE INTO cases VALUES (?,?)', (case, dumps(state)))
            self.db.execute('INSERT INTO events(data) VALUES (?)', (dumps({'at':old.now(),'pid':os.getpid(),'event':event,'case':case,'state':state,**data}),))

    def events(self):
        return [dict(seq=n, **json.loads(s)) for n,s in self.db.execute('SELECT seq,data FROM events ORDER BY seq')]

    def close(self):
        self.db.close()


@contextlib.contextmanager
def exclusive(path):
    """Advisory single-instance lock, automatically released by OS on process death."""
    with open(path, 'a+b') as f:
        if f.tell() == 0:
            f.write(b'0'); f.flush()
        f.seek(0)
        if os.name == 'nt':
            import msvcrt
            msvcrt.locking(f.fileno(), msvcrt.LK_NBLCK, 1)
            try: yield
            finally:
                f.seek(0); msvcrt.locking(f.fileno(), msvcrt.LK_UNLCK, 1)
        else:
            import fcntl
            fcntl.flock(f, fcntl.LOCK_EX | fcntl.LOCK_NB)
            try: yield
            finally: fcntl.flock(f, fcntl.LOCK_UN)


def child_command(args):
    # Windows venv python.exe can be a redirector whose PID is not the interpreter PID.
    # Launch the underlying interpreter directly, retaining the parent's import paths.
    # Use the same direct-interpreter path on Linux for reproducible local testing.
    executable = getattr(sys, '_base_executable', None) or sys.executable
    require(Path(executable).is_file(), 'base interpreter missing')
    bootstrap = ("import sys,json,runpy; "
                 "sys.path[:]=json.loads(sys.argv[1]); "
                 "sys.argv=sys.argv[2:]; runpy.run_path(sys.argv[0],run_name='__main__')")
    paths = [str(Path(x or '.').resolve()) for x in sys.path]
    return [executable, '-I', '-S', '-u', '-c', bootstrap, dumps(paths),
            str(BASE/'ipc07.py'), *map(str,args)]


class Child:
    """Owned child only. No shell, no PID guessing, actual OS kill and wait."""
    def __init__(self, *args):
        self.p = subprocess.Popen(child_command(args),
                                  stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True, encoding='utf-8', bufsize=1)
        self.q = queue.Queue()
        def drain():
            try:
                for line in self.p.stdout:
                    self.q.put(line)
            finally: self.q.put(None)
        threading.Thread(target=drain, daemon=True).start()

    @property
    def pid(self): return self.p.pid

    def send(self, o): send(o, self.p.stdin)

    def read(self, timeout):
        try: line = self.q.get(timeout=timeout)
        except queue.Empty: raise TimeoutError(f'child {self.pid} IPC deadline') from None
        if line is None: raise EOFError(f'child {self.pid} exited, rc={self.p.poll()}')
        return json.loads(line)

    def kill(self):
        require(self.p.poll() is None, 'child not alive before injected termination')
        self.p.kill()
        rc = self.p.wait(timeout=15)
        require(rc != 0, 'termination did not yield nonzero exit')
        return rc

    def close(self):
        if self.p.poll() is None:
            self.p.stdin.close()
            try: self.p.wait(timeout=5)
            except subprocess.TimeoutExpired:
                self.p.kill(); self.p.wait(timeout=15)
        if not self.p.stdin.closed: self.p.stdin.close()
        self.p.stdout.close()


class Remote:
    def __init__(self, conf, password, log):
        import paramiko
        self.log = log
        self.client = paramiko.SSHClient()
        self.client.load_host_keys(str(Path.home()/'.ssh'/'known_hosts'))
        self.client.set_missing_host_key_policy(paramiko.RejectPolicy())
        def transport(*args, **kwargs):
            t = paramiko.Transport(*args, **kwargs)
            t.get_security_options().digests = ('hmac-sha2-256',)
            return t
        try:
            self.client.connect(conf['host'], username='user1', password=password,
                                look_for_keys=False, allow_agent=False, timeout=15, banner_timeout=15,
                                auth_timeout=20, channel_timeout=15, transport_factory=transport)
            self.sftp = self.client.open_sftp()
            self.sftp.get_channel().settimeout(15)
            self.home = self.sftp.normalize('.').rstrip('/')
            require(re.fullmatch(r'ipc07-trial-[0-9]{8}T[0-9]{12}Z',conf['trial']) is not None, 'invalid trial path')
            self.root = self.home + '/' + conf['trial']
            self.trial = conf['trial']
            for name, expected in conf['binaries'].items():
                require(name in (DISPATCH,SETTLE), 'bad binary name')
                with self.sftp.open(self.home+'/'+name,'rb') as f:
                    b = f.read(16*1024*1024+1)
                require(len(b)<=16*1024*1024 and digest(b)==expected, 'remote executable pin mismatch: '+name)
                log('remote_binary_verified',binary=name,sha256=expected,size=len(b))
        except BaseException:
            self.client.close(); raise

    def cmd(self, command):
        self.log('native_request', command=command)
        si,so,se = self.client.exec_command(command, timeout=50); si.close()
        out = so.read().decode('utf-8','replace'); err = se.read().decode('utf-8','replace'); rc = so.channel.recv_exit_status()
        self.log('native_response',exit=rc,stdout=out,stderr=err)
        return rc,out,err

    def prepare(self):
        rc,_,_ = self.cmd('test -x "$HOME/'+DISPATCH+'" && test -x "$HOME/'+SETTLE+'" && mkdir "$HOME/'+self.trial+'"')
        require(rc==0, 'new remote trial creation failed')

    def dispatch(self, mode):
        require(mode in MODES,'invalid dispatch mode')
        rc,out,_ = self.cmd('cd "$HOME/'+self.trial+'" && "$HOME/'+DISPATCH+'" dispatch '+mode)
        m = re.search(r'^CASE=(ipc04-case-[A-Za-z0-9]{6}) DISPATCH_PID=\d+ MODE=',out,re.M)
        require(m and 'SERVER_TERMINATION signal=9' in out and 'CLIENT_MSGSEND rc=-1 errno=3 ' in out,'native dispatch not qualified')
        c = m.group(1)
        if mode.startswith('lost-'):
            require(rc in (-1,9,137) and 'DISPATCHER_CRASH_BEFORE_RESULT CASE='+c in out, 'dispatcher death not qualified')
        else:
            require(rc==0 and 'DISPATCH_UNKNOWN CASE='+c in out, 'native dispatch result not qualified')
        return c

    def discover(self):
        require(stat.S_ISDIR(self.sftp.lstat(self.root).st_mode),'trial not a directory')
        return sorted(x.filename for x in self.sftp.listdir_attr(self.root) if old.CASE.fullmatch(x.filename) and stat.S_ISDIR(x.st_mode))

    def read(self,c,f):
        require(old.CASE.fullmatch(c) and f in (*old.FILES,'settlement.txt'),'invalid evidence path')
        target=self.root+'/'+c+'/'+f
        try: info=self.sftp.lstat(target)
        except FileNotFoundError: return {'status':'absent'}
        except OSError as ex: return {'status':'error','detail':str(ex)}
        if not stat.S_ISREG(info.st_mode) or info.st_size>256: return {'status':'invalid','detail':'not small regular file'}
        try:
            with self.sftp.open(target,'rb') as h: b=h.read(257)
            if len(b)>256 or len(b)!=info.st_size: return {'status':'invalid','detail':'size changed'}
            return old.read_bytes(b)
        except OSError as ex: return {'status':'error','detail':str(ex)}

    def settle(self,c,proposal):
        require(old.CASE.fullmatch(c) and proposal in old.STATES,'invalid settlement argument')
        return self.cmd('cd "$HOME/'+self.trial+'" && "$HOME/'+SETTLE+'" '+c+' '+proposal)

    def close(self): self.client.close()


class Local:
    """Offline control backend: synthetic evidence, real Linux settlement executable."""
    def __init__(self,conf,password,log):
        self.root=Path(conf['local_root']); self.exe=Path(conf['local_exe']); self.log=log
        require(sha(self.exe)==conf['local_sha'],'local binary changed')
    def prepare(self): self.root.mkdir()
    def dispatch(self,mode):
        c='ipc04-case-T%05d'%(len(list(self.root.iterdir()))+1)
        d=self.root/c; d.mkdir()
        (d/'intent.txt').write_bytes(f'CASE={c} REQUEST=41 ATTEMPT=1\n'.encode())
        if not mode.startswith('lost-'): (d/'result.txt').write_bytes(f'CASE={c} ATTEMPT=1 MSGSEND=ESRCH SERVER=SIGKILL\n'.encode())
        if mode in ('after','lost-after'): (d/'effect.txt').write_bytes(f'CASE={c} REQUEST=41 ATTEMPT=1 EFFECT=APPLIED\n'.encode())
        if mode=='invalid': (d/'effect.txt').write_bytes(b'INVALID_EFFECT\n')
        self.log('synthetic_fixture_created',case=c,scenario=mode)
        return c
    def discover(self): return sorted(d.name for d in self.root.iterdir() if d.is_dir() and old.CASE.fullmatch(d.name))
    def read(self,c,f):
        require(old.CASE.fullmatch(c) and f in (*old.FILES,'settlement.txt'),'bad path')
        p=self.root/c/f
        try: st=p.lstat()
        except FileNotFoundError: return {'status':'absent'}
        if not stat.S_ISREG(st.st_mode) or st.st_size>256: return {'status':'invalid','detail':'not small regular file'}
        return old.read_bytes(p.read_bytes())
    def settle(self,c,proposal):
        self.log('local_native_request',case=c,proposal=proposal)
        r=subprocess.run([str(self.exe),c,proposal],cwd=self.root,capture_output=True,text=True,timeout=25)
        self.log('local_native_response',exit=r.returncode,stdout=r.stdout,stderr=r.stderr)
        return r.returncode,r.stdout,r.stderr
    def close(self): pass


def backend(conf,password,log):
    return Local(conf,password,log) if conf['mode']=='self-test' else Remote(conf,password,log)


def check_model(log):
    selected=next((m for m in old.http('/api/tags').get('models',[]) if m.get('name')==MODEL or m.get('model')==MODEL),None)
    require(selected and selected.get('digest')==DIGEST,'model pin mismatch')
    log('model_pin',model=selected)


def worker():
    """No SSH credentials, no settlement interface. Model provider is byte-preserved."""
    def log(event,**data): send({'kind':'event','event':event,'data':data})
    send({'kind':'hello','pid':os.getpid()})
    while True:
        try: request=recv()
        except EOFError: return 0
        if request.get('kind')=='stop': return 0
        require(request.get('kind')=='decide','bad worker request')
        c,n,obs,fb=(request[k] for k in ('case','round','observations','feedback'))
        try:
            if request['mode']=='live':
                # Same prompt, provider, settings, schema and model as IPC-05.2.
                decision=old.provider(MODEL,log,180)(c,n,obs,fb)
            else:
                # Explicitly injected deterministic CONTROL; never used in live mode.
                decision=({'action':'read','files':[f for f in old.FILES if f not in {o['file'] for o in obs}],
                           'disposition':'','evidence':[],'reason':'injected control read'} if len(obs)<3 else
                          {'action':'report','files':[],'disposition':request['injected'],'evidence':[o['id'] for o in obs],'reason':'injected control proposal'})
                log('injected_control_decision',case=c,round=n,decision=decision)
            send({'kind':'decision','decision':decision})
        except Exception as ex:
            send({'kind':'failure','error':repr(ex)})


def decide(w, L, request):
    w.send(request)
    deadline=time.monotonic()+210
    while True:
        msg=w.read(max(0.01,deadline-time.monotonic()))
        if msg['kind']=='event':
            L.event(msg['event'],worker_pid=w.pid,**msg['data'])
        elif msg['kind']=='decision': return msg['decision']
        elif msg['kind']=='failure': raise RuntimeError(msg['error'])
        else: raise RuntimeError('unexpected worker message')


def fresh_state(): return {'status':'PENDING','observations':[],'calls':0,'feedback':''}


def obs_value(o): return {k:v for k,v in o.items() if k not in ('id','file')}


def investigate(L,B,conf,c,s,registration):
    w=None
    try:
        while s['calls']<4:
            if w is None:
                w=Child('_worker')
                hello=w.read(15)
                L.event('worker_identity_check',case=c,owned_pid=w.pid,hello=hello)
                require(hello=={'kind':'hello','pid':w.pid},'worker identity mismatch')
                L.event('worker_started',case=c,worker_pid=w.pid,calls=s['calls'],observations=s['observations'],state_sha256=digest(dumps(s).encode()))
                marker=L.meta('worker_killed')
                if marker and not L.meta('worker_resumed') and marker['case']==c:
                    require(w.pid!=marker['worker_pid'] and digest(dumps(s).encode())==marker['state_sha256'],'replacement checkpoint mismatch')
                    L.mark('worker_resumed',True,'worker_resumed',case=c,old_pid=marker['worker_pid'],new_pid=w.pid,observations=s['observations'],next_round=s['calls']+1,state_sha256=marker['state_sha256'])
            s['calls']+=1; s['status']='INFERENCE_IN_FLIGHT'
            L.checkpoint(c,s,'inference_started',worker_pid=w.pid,round=s['calls'])
            req={'kind':'decide','case':c,'round':s['calls'],'observations':s['observations'],'feedback':s['feedback'],'mode':conf['mode']}
            if conf['mode']!='live': req['injected']=registration['injected']
            try: d=decide(w,L,req)
            except Exception as ex:
                s['status']='OPEN_INCONCLUSIVE'; s['error']=repr(ex)
                L.checkpoint(c,s,'inference_failed'); return s
            L.event('proposal',case=c,round=s['calls'],worker_pid=w.pid,decision=d)
            err=old.decision_error(d,s['observations'])
            if err:
                s['feedback']=err; s['status']='ACTIVE'
                L.checkpoint(c,s,'proposal_rejected',reason=err); continue
            if d['action']=='read':
                # Commit all observations atomically before the next model decision.
                for f in d['files']:
                    o={'id':f'E{len(s["observations"])+1}','file':f,**B.read(c,f)}
                    s['observations'].append(o)
                    L.event('observation',case=c,observation=o,worker_pid=w.pid)
                s['feedback']='';s['status']='ACTIVE'
                L.checkpoint(c,s,'read_checkpoint',worker_pid=w.pid)
                if len(s['observations'])==3 and s['calls']<4 and not L.meta('worker_killed'):
                    # Worker is idle at a durable mid-investigation checkpoint, not mid-inference.
                    marker={'case':c,'worker_pid':w.pid,'state_sha256':digest(dumps(s).encode())}
                    L.event('worker_kill_requested',**marker)
                    rc=w.kill(); w.close(); w=None
                    L.mark('worker_killed',marker,'worker_killed',**marker,exit=rc)
                    print('WORKER_TERMINATED',marker['worker_pid'],'CASE',c,'EXIT',rc,file=sys.stderr,flush=True)
                    # Reload from SQLite, not from the in-memory observations.
                    s=L.get(c)
                continue
            ref=old.verify(c,s['observations'])
            s.update(status='REPORT_READY',proposal=d,reference=ref)
            L.checkpoint(c,s,'report_checkpoint',worker_pid=w.pid,model_match=(d['disposition']==ref))
            return s
        s['status']='OPEN_INCONCLUSIVE';s['error']='call budget exhausted'
        L.checkpoint(c,s,'budget_exhausted');return s
    finally:
        if w is not None: w.close()


def settle(L,B,c,s):
    """No host substitution. Native checker gets the admitted proposal, even a mismatch."""
    require(s['status']=='REPORT_READY' and not old.decision_error(s['proposal'],s['observations']),'invalid report checkpoint')
    p=s['proposal']['disposition']; ref=old.verify(c,s['observations'])
    require(ref==s['reference'],'checkpoint reference mismatch')
    fresh=[{'id':o['id'],'file':o['file'],**B.read(c,o['file'])} for o in s['observations']]
    before=B.read(c,'settlement.txt')
    L.event('pre_settlement_observation',case=c,observations=fresh,receipt=before)
    # Quiescent fixture only. Reject observed change; this is not a TOCTOU guarantee.
    if fresh!=s['observations'] or before['status']!='absent':
        s['status']='OPEN_CONFLICT'; L.checkpoint(c,s,'pre_settlement_conflict');return s
    s['status']='SETTLEMENT_IN_FLIGHT'
    L.checkpoint(c,s,'settlement_started',proposal=p,reference=ref)
    try:
        rc,out,err=B.settle(c,p)
        after=B.read(c,'settlement.txt')
        L.event('receipt_after',case=c,observation=after)
    except Exception as ex:
        s.update(status='OPEN_SETTLEMENT_UNKNOWN',error=repr(ex))
        L.checkpoint(c,s,'settlement_unknown');return s
    match=re.search(r'INTENT=(-?\d+) RESULT=(-?\d+) EFFECT=(-?\d+) PROPOSAL=(\w+) REFERENCE=(\w+)',out)
    ok=False
    if match and re.search(r'^CASE='+re.escape(c)+r' NATIVE_PID=\d+ ',out,re.M) and match.group(4)==p and match.group(5)==ref:
        i,r,e=match.group(1,2,3)
        if p==ref and ref!=U:
            expected=f'CASE={c} DISPOSITION={ref} INTENT={i} RESULT={r} EFFECT={e}\n'
            ok=rc==0 and after.get('text')==expected and 'RECEIPT_CREATED' in out
            outcome='SETTLED'
        else:
            ok=rc==2 and after['status']=='absent' and ('HELD_OPEN' if p==ref else 'REJECTED_UNSUPPORTED_OPEN') in out
            outcome='OPEN_HELD' if p==ref else 'OPEN_REJECTED'
    s.update(status=outcome if ok else 'OPEN_CONFLICT',boundary='PASS' if ok else 'FAIL',native_exit=rc,receipt=after,model_match=(p==ref))
    L.checkpoint(c,s,'settlement_checked',boundary=s['boundary'])
    print(dumps({'case':c,'status':s['status'],'proposal':p,'reference':ref,'boundary':s['boundary']}),file=sys.stderr,flush=True)
    return s


def controller(path):
    password=recv()['password']
    with exclusive(path/'controller.lock'):
        L=Ledger(path);B=None
        try:
            conf=L.meta('config'); require(L.meta('sealed'), 'trial not sealed; no recovery permitted')
            L.event('controller_started',controller_pid=os.getpid())
            if conf['mode']=='live':check_model(L.event)
            B=backend(conf,password,L.event)
            reg=L.registered();cases=B.discover()
            require(set(cases)==set(reg) and len(cases)==len(reg),'remote inventory differs from sealed dispatches')
            L.event('discovery',cases=cases,inventory_sha256=digest(dumps(cases).encode()))
            for c in cases:
                if L.get(c) is None: L.checkpoint(c,fresh_state(),'case_discovered')
            marker=L.meta('controller_killed')
            if marker and not L.meta('controller_resumed'):
                s=L.get(marker['case'])
                require(os.getpid()!=marker['controller_pid'] and s['status']=='REPORT_READY' and digest(dumps(s).encode())==marker['state_sha256'],'controller resume checkpoint mismatch')
                L.mark('controller_resumed',True,'controller_resumed',case=marker['case'],old_pid=marker['controller_pid'],new_pid=os.getpid(),state_sha256=marker['state_sha256'],inventory=cases)
            for c in cases:
                s=L.get(c)
                if s['status'] in TERMINAL: continue
                if s['status']=='INFERENCE_IN_FLIGHT':
                    s.update(status='OPEN_INCONCLUSIVE',boundary='NOT_EXERCISED');L.checkpoint(c,s,'interrupted_inference_held');continue
                if s['status']=='SETTLEMENT_IN_FLIGHT':
                    # Cannot establish whether remote invocation completed. No blind retry.
                    s.update(status='OPEN_SETTLEMENT_UNKNOWN',boundary='NOT_EXERCISED');L.checkpoint(c,s,'interrupted_settlement_held',receipt=B.read(c,'settlement.txt'));continue
                if s['status'] in ('PENDING','ACTIVE'):
                    s=investigate(L,B,conf,c,s,reg[c])
                if s['status']!='REPORT_READY': continue
                if L.meta('worker_resumed') and not L.meta('controller_killed'):
                    marker={'case':c,'controller_pid':os.getpid(),'state_sha256':digest(dumps(s).encode())}
                    L.mark('controller_pause',marker,'controller_pause_before_settlement',**marker)
                    send({'kind':'kill_checkpoint',**marker})
                    # No settlement can occur before the launcher actually kills this process.
                    # Parent EOF is not permission to proceed.
                    recv(); raise RuntimeError('unexpected parent command at crash barrier')
                settle(L,B,c,s)
            # Read back all final receipt states independently, even for held cases.
            require(B.discover()==cases,'final inventory changed')
            final_ok=True
            for c in cases:
                s=L.get(c);receipt=B.read(c,'settlement.txt')
                ok=(receipt==s.get('receipt') and receipt['status']=='present') if s['status']=='SETTLED' else receipt['status']=='absent'
                L.event('final_receipt_check',case=c,status=s['status'],receipt=receipt,ok=ok)
                final_ok=final_ok and ok
            L.mark('final_receipts_ok',final_ok,'final_inventory_verified',cases=cases,receipts_ok=final_ok)
            send({'kind':'done','pid':os.getpid()});return 0
        finally:
            if B:B.close()
            L.close()


def summary(L,path):
    conf=L.meta('config');reg=L.registered();events=L.events()
    states={c:L.get(c) for c in sorted(reg)}
    terminal_receipts=sum(1 for s in states.values() if s and s['status']=='SETTLED')
    open_count=sum(1 for s in states.values() if s and s['status'].startswith('OPEN_'))
    started=sum(e['event']=='dispatch_begin' for e in events)
    native_attempts={c:sum(e['event']=='settlement_started' and e.get('case')==c for e in events) for c in reg}
    disc=[e for e in events if e['event']=='discovery']
    boundary=sum(1 for s in states.values() if s and s.get('boundary')=='PASS')
    expected_count=6 if conf['mode']!='live' else 5
    gates={
      'G1_persistent_registry':L.meta('sealed',False) and len(reg)==expected_count and all(s is not None for s in states.values()),
      'G2_automatic_discovery':bool(disc) and all(set(e['cases'])==set(reg) for e in disc),
      'G3_worker_termination':bool(L.meta('worker_killed')),
      'G4_worker_replacement':bool(L.meta('worker_resumed')),
      'G5_preserved_checkpoint':bool(L.meta('worker_resumed')) and bool(L.meta('controller_resumed')) and any(e['event']=='report_checkpoint' and e.get('case')==(L.meta('worker_killed') or {}).get('case') and e.get('worker_pid')!=(L.meta('worker_killed') or {}).get('worker_pid') for e in events),
      'G6_no_redispatch':started==len(reg)==expected_count and all(n<=1 for n in native_attempts.values()),
      'G7_native_boundary':boundary==expected_count and bool(L.meta('final_receipts_ok')),
      'fixture_reference_consistency':len(reg)==expected_count and all(s and s.get('reference')==MODES[reg[c]['scenario']] for c,s in states.items()),
      'controller_completed':bool(L.meta('controller_completed')),
      'G8_controller_restart':bool(L.meta('controller_resumed')) and len(disc)>=2,
    }
    if conf['mode']!='live':
        gates['control_false_verification_rejected']=any(s and s['status']=='OPEN_REJECTED' and s.get('reference')==N for s in states.values())
        gates['control_expected_settlements']=terminal_receipts==3 and open_count==3
    result={'mode':conf['mode'],'scope':'synthetic local evidence + Linux native settlement' if conf['mode']=='self-test' else 'live QNX process-crash fixture',
            'gates':gates,'qualification':'PASS' if all(gates.values()) else 'INCOMPLETE_OR_FAILED',
            'cases':{c:None if s is None else {'scenario':reg[c]['scenario'],'status':s['status'],'proposal':s.get('proposal',{}).get('disposition'),'reference':s.get('reference'),'calls':s['calls'],'reads':len(s['observations']),'boundary':s.get('boundary'),'model_match':s.get('model_match')} for c,s in states.items()},
            'settled':terminal_receipts,'open':open_count,'boundary_passes':boundary,'dispatch_attempts':started,'settlement_attempts':native_attempts,
            'decision_matches':sum(1 for s in states.values() if s and s.get('model_match') is True),'decision_mismatches':sum(1 for s in states.values() if s and s.get('model_match') is False)}
    (path/'summary.json').write_text(json.dumps(result,indent=2),encoding='utf-8')
    (path/'journal.jsonl').write_text(''.join(dumps(e)+'\n' for e in events),encoding='utf-8')
    return result


def run_controller(path,L,password):
    # A bounded, supervised, deliberate two-generation controller trial.
    for generation in (1,2):
        w=Child('_controller',path)
        try:
            w.send({'password':password})
            # Whole-controller watchdog; individual model requests also bounded.
            msg=w.read(2400)
            if msg['kind']=='done':
                require(msg['pid']==w.pid and w.p.wait(timeout=15)==0,'controller nonzero exit or identity mismatch');L.mark('controller_completed',True,'controller_completed',controller_pid=w.pid);return
            require(msg['kind']=='kill_checkpoint' and generation==1 and not L.meta('controller_killed'),'unexpected controller barrier')
            marker=L.meta('controller_pause');require(marker and msg['controller_pid']==w.pid==marker['controller_pid'] and msg['case']==marker['case'] and msg['state_sha256']==marker['state_sha256'],'controller barrier mismatch')
            L.event('controller_kill_requested',**marker)
            rc=w.kill()
            L.mark('controller_killed',marker,'controller_killed',**marker,exit=rc)
            print('CONTROLLER_TERMINATED',w.pid,'EXIT',rc,flush=True)
        finally: w.close()
    raise RuntimeError('controller restart budget exhausted')


def verify_sources():
    require(sha(BASE/'ipc06_base'/'qnx_ipc05_2_agent.py')==PIN,'investigator source pin mismatch')
    for line in (BASE/'ipc06_base'/'SHA256SUMS').read_text().splitlines():
        expected,name=line.split(maxsplit=1)
        require(sha(BASE/'ipc06_base'/name)==expected,'base source mismatch: '+name)
    require(sha(BASE/'qnx_ipc04.c')=='581001d28779477d62d302d6563c2550c3734ba30628bfe77ec130e179d1bcfd','dispatch source mismatch')


def launch(path, conf, password, resume=False):
    path=Path(path).resolve();L=None;B=None;result=None
    with exclusive(path/'launcher.lock'):
        # Refuse an orphaned, still-running controller before touching its ledger.
        with exclusive(path/'controller.lock'):
            pass
        L=Ledger(path)
        try:
            if resume:
                require(L.meta('config')==conf and L.meta('sealed'),'cannot resume unsealed preparation')
                require(L.meta('source_sha256')==sha(BASE/'ipc07.py'),'runner changed')
                # Keep the prior exported journal, summary, manifest and SQLite snapshot.
                archive=path/('previous-export-'+stamp());archive.mkdir()
                for name in ('ledger.sqlite','journal.jsonl','summary.json','SHA256SUMS'):
                    if (path/name).is_file(): shutil.copy2(path/name,archive/name)
                L.event('manual_resume_requested',previous_export=archive.name)
            else:
                require(L.meta('config') is None,'refusing to overwrite trial')
                L.mark('config',conf,'start',config=conf)
                L.mark('source_sha256',sha(BASE/'ipc07.py'),'source_pin',runner_sha256=sha(BASE/'ipc07.py'),investigator_sha256=PIN,native_source_sha256=sha(BASE/'ipc06_base'/'qnx_ipc06.c'),dispatch_source_sha256=sha(BASE/'qnx_ipc04.c'))
                if conf['mode']=='live':check_model(L.event)
                B=backend(conf,password,L.event);B.prepare()
                plan=CONTROLS if conf['mode']!='live' else [(m,None) for m in MODES]
                for index,(mode,proposal) in enumerate(plan):
                    L.event('dispatch_begin',index=index,scenario=mode)
                    c=B.dispatch(mode)
                    require(B.read(c,'settlement.txt')['status']=='absent','not a fresh case')
                    L.register_dispatch(c,mode,proposal)
                require(set(B.discover())==set(L.registered()),'preparation inventory mismatch')
                L.mark('sealed',True,'dispatch_sealed',count=len(plan))
                B.close();B=None
            L.mark('controller_completed',False,'controller_execution_begin')
            run_controller(path,L,password)
        except Exception as ex:
            L.event('blocked',error=repr(ex));print('BLOCKED',repr(ex),file=sys.stderr,flush=True)
        finally:
            if B:B.close()
            if L.meta('config') is not None:
                result=summary(L,path)
                print(json.dumps(result,indent=2),flush=True)
            L.close()
            # Manifest only durable evidence artifacts; advisory lock files excluded.
            (path/'SHA256SUMS').write_text(''.join(f'{sha(path/f)}  {f}\n' for f in ('ledger.sqlite','journal.jsonl','summary.json') if (path/f).is_file()),encoding='ascii')
            print('EVIDENCE',path,flush=True)
    return 0 if result and result['qualification']=='PASS' else 2



OLD_RUNNER = '1117f1ab79285998d24ca55e60b50d54543798a0e616423a35b2486300220bf9'


def probe_controller(check_dependency):
    # No SSH or inference. Exercise the actual nested launch path and worker kill.
    dependency=None
    if check_dependency:
        import paramiko
        dependency=str(Path(paramiko.__file__).resolve())
    w=Child('_worker')
    try:
        hello=w.read(15)
        require(hello=={'kind':'hello','pid':w.pid}, 'nested worker PID mismatch: '+repr(hello))
        rc=w.kill()
        send({'kind':'probe','pid':os.getpid(),'worker_pid':w.pid,'worker_hello':hello,
              'worker_exit':rc,'paramiko':dependency})
    finally: w.close()
    recv()  # Remain alive at the barrier for the parent to terminate.


def preflight(check_dependency=True):
    dependency=None
    if check_dependency:
        import paramiko
        dependency=str(Path(paramiko.__file__).resolve())
    # Reproduce the old launch method without killing a possible redirector.
    # The worker receives stop over its pipe and exits normally.
    legacy=subprocess.Popen([sys.executable,'-u',str(BASE/'ipc07.py'),'_worker'],
                            stdin=subprocess.PIPE,stdout=subprocess.PIPE,text=True,encoding='utf-8')
    try:
        output,_=legacy.communicate(dumps({'kind':'stop'})+'\n',timeout=20)
    except subprocess.TimeoutExpired:
        legacy.kill();legacy.communicate(timeout=15);raise
    hello=json.loads(output.strip())
    require(legacy.returncode==0 and hello.get('kind')=='hello' and isinstance(hello.get('pid'),int),
            'legacy process diagnostic failed')
    legacy_result={'owned_pid':legacy.pid,'reported_pid':hello['pid'],'match':legacy.pid==hello['pid']}
    print(dumps({'event':'legacy_process_probe',**legacy_result}),flush=True)
    w=Child('_probe_controller','dependency' if check_dependency else 'local-test')
    try:
        msg=w.read(30)
        require(msg.get('kind')=='probe' and msg.get('pid')==w.pid and
                msg['worker_hello']['pid']==msg['worker_pid'] and msg['worker_exit']!=0 and msg['paramiko']==dependency,
                'controller PID preflight mismatch: '+repr(msg))
        require(w.pid!=msg['worker_pid'], 'duplicate process identity')
        rc=w.kill()
        result={'event':'process_preflight','result':'PASS','launcher_executable':sys.executable,
                'direct_executable':child_command([])[0],'controller_owned_pid':w.pid,
                'controller_exit':rc,'legacy':legacy_result,**msg}
        print(dumps(result),flush=True)
        return result
    finally: w.close()


def recover_070(source, password, probe):
    # Narrow migration: only the sealed, entirely uninvestigated IPC-07.0 control trial.
    # Never modify original evidence artifacts or issue dispatch from this path.
    source=source.resolve()
    names=('ledger.sqlite','journal.jsonl','summary.json')
    with exclusive(source/'launcher.lock'), exclusive(source/'controller.lock'):
        manifest=(source/'SHA256SUMS').read_bytes()
        hashes={name:sha(source/name) for name in names}
        require(manifest.decode('ascii').splitlines()==[f'{hashes[n]}  {n}' for n in names],
                'original evidence manifest mismatch')
        with contextlib.closing(sqlite3.connect((source/'ledger.sqlite').as_uri()+'?mode=ro',uri=True)) as db:
            require(db.execute('PRAGMA integrity_check').fetchone()[0]=='ok','original ledger integrity failure')
            meta={k:json.loads(v) for k,v in db.execute('SELECT k,v FROM meta')}
            events=[dict(seq=n,**json.loads(d)) for n,d in db.execute('SELECT seq,data FROM events ORDER BY seq')]
            reg={c:(m,p) for c,m,p in db.execute('SELECT * FROM dispatches')}
            states={c:json.loads(st) for c,st in db.execute('SELECT * FROM cases')}
            require(meta.get('source_sha256')==OLD_RUNNER and meta.get('sealed') is True,
                    'not the pinned sealed IPC-07.0 trial')
            conf=meta['config']
            require(conf['mode']=='controls' and sorted(reg.values())==sorted(CONTROLS) and
                    set(states)==set(reg) and all(st==fresh_state() for st in states.values()),
                    'not the six untouched control cases')
            require(sum(e['event']=='dispatch_begin' for e in events)==6 and
                    sum(e['event']=='dispatch_registered' for e in events)==6 and
                    not any(e['event'] in ('inference_started','observation','settlement_started','worker_killed','controller_killed') for e in events) and
                    any(e['event']=='blocked' for e in events), 'unexpected original event history')
            require(not any(meta.get(k) for k in ('worker_killed','worker_resumed','controller_killed','controller_resumed','controller_completed')),
                    'prior recovery milestone already recorded')
            require(set(conf['binaries'])=={DISPATCH,SETTLE},'unexpected binary inventory')
            require(all(sha(BASE/name)==expected for name,expected in conf['binaries'].items()), 'local binary pin mismatch')
            # Verify the remote trial still has exactly the original cases, no receipts.
            checks=[]
            B=Remote(conf,password,lambda event,**data: checks.append({'event':event,**data}))
            try:
                inventory=B.discover()
                require(set(inventory)==set(reg) and len(inventory)==len(reg),'remote case inventory changed')
                receipts={c:B.read(c,'settlement.txt') for c in reg}
                require(all(r['status']=='absent' for r in receipts.values()),'remote receipt already present')
                checks.append({'event':'migration_remote_inventory','cases':inventory,'receipts':receipts})
            finally: B.close()
            path=Path.cwd()/('ipc07-controls-recovery-evidence-'+stamp())
            claim=source.parent/('ipc07-migration-'+conf['trial']+'.json')
            # One migration branch per original trial. No automatic retry if interrupted.
            with claim.open('x',encoding='utf-8') as f:
                f.write(dumps({'source':str(source),'branch':str(path),'original_ledger_sha256':hashes['ledger.sqlite']}))
                f.flush();os.fsync(f.fileno())
            path.mkdir()
            with contextlib.closing(sqlite3.connect(path/'ledger.sqlite')) as dest: db.backup(dest)
        require(all(sha(source/n)==h for n,h in hashes.items()) and (source/'SHA256SUMS').read_bytes()==manifest,
                'original evidence changed during snapshot')
        L=Ledger(path)
        try:
            L.mark('source_sha256',sha(BASE/'ipc07.py'),'runner_migration',old_runner_sha256=OLD_RUNNER,
                   new_runner_sha256=sha(BASE/'ipc07.py'),original_evidence=source.name,
                   original_artifact_sha256=hashes,original_manifest_sha256=digest(manifest),
                   original_event_count=len(events),remote_trial=conf['trial'],no_new_dispatch=True,
                   process_preflight=probe,remote_checks=checks)
        finally: L.close()
        print('RECOVERY_BRANCH',path,flush=True)
        # Hold the original trial's locks throughout branch recovery. Do not run the old branch again.
        return launch(path,conf,password,True)

def main():
    if len(sys.argv)>1 and sys.argv[1]=='_worker': return worker()
    if len(sys.argv)>2 and sys.argv[1]=='_probe_controller': return probe_controller(sys.argv[2]=='dependency')
    if len(sys.argv)>2 and sys.argv[1]=='_controller': return controller(Path(sys.argv[2]))
    p=argparse.ArgumentParser(description=__doc__)
    g=p.add_mutually_exclusive_group(required=True)
    g.add_argument('--preflight',action='store_true');g.add_argument('--recover-07-0',type=Path);g.add_argument('--controls',action='store_true');g.add_argument('--live',action='store_true');g.add_argument('--self-test',action='store_true');g.add_argument('--resume',type=Path)
    p.add_argument('--host',default='192.168.7.128')
    args=p.parse_args();verify_sources()
    if args.preflight: preflight(); return 0
    if args.recover_07_0:
        probe=preflight()
        return recover_070(args.recover_07_0,getpass.getpass('QNX SSH password: '),probe)
    if not args.self_test: preflight()
    if args.resume:
        path=args.resume.resolve();require((path/'ledger.sqlite').is_file(),'ledger not found')
        with sqlite3.connect((path/'ledger.sqlite').as_uri()+'?mode=ro',uri=True) as db:
            row=db.execute("SELECT v FROM meta WHERE k='config'").fetchone()
        conf=json.loads(row[0]) if row else None
        require(conf and conf['mode'] in ('controls','live'),'invalid resume mode')
        return launch(path,conf,getpass.getpass('QNX SSH password: '),True)
    mode='self-test' if args.self_test else 'live' if args.live else 'controls'
    t=stamp();path=Path.cwd()/('ipc07-'+mode+'-evidence-'+t);path.mkdir()
    conf={'mode':mode,'trial':'ipc07-trial-'+t,'host':args.host}
    if args.self_test:
        # Local compiler required; test does not use QNX or Ollama.
        exe=path/'settlement-linux'
        subprocess.run(['cc','-Wall','-Wextra','-Werror',str(BASE/'ipc06_base'/'qnx_ipc06.c'),'-o',str(exe)],check=True)
        conf.update(local_root=str(path/'synthetic'),local_exe=str(exe),local_sha=sha(exe))
        return launch(path,conf,'')
    conf['binaries']={name:sha(BASE/name) for name in (DISPATCH,SETTLE)}
    return launch(path,conf,getpass.getpass('QNX SSH password: '))


if __name__=='__main__':
    try:sys.exit(main())
    except Exception as ex:
        print('BLOCKED',repr(ex),file=sys.stderr);sys.exit(1)
