"""Bounded operational integration candidate. No retries of original commands.
The supervisor is a surviving host process; no production or OS privilege claim.
"""
import argparse, copy, getpass, json, os, queue, re, shutil, sqlite3, stat, subprocess, sys, threading, time
from pathlib import Path
BASE=Path(__file__).resolve().parent
sys.path.insert(0,str(BASE/'runtime'))
import ipc101 as m
b=m.b; p=m.p; require=b.require
A,N,U=p.old.STATES
MODES=('redirect','conflict','stale','missing')
EXPECTED={'redirect':A,'conflict':U,'stale':U,'missing':U}
DISPATCH='balance_demo_dispatch_qnx'; SETTLE='balance_demo_settle_qnx'

class Remote(b.Remote):
    def __init__(self,conf,password,log):
        import paramiko
        self.log=log; self.trial=conf['trial']
        require(re.fullmatch(r'balance-demo-trial-[0-9]{8}T[0-9]{12}Z',self.trial),'invalid trial')
        self.client=paramiko.SSHClient()
        self.client.load_host_keys(str(Path.home()/'.ssh'/'known_hosts'));self.client.set_missing_host_key_policy(paramiko.RejectPolicy())
        def transport(*args,**kwargs):
            t=paramiko.Transport(*args,**kwargs);t.get_security_options().digests=('hmac-sha2-256',);return t
        try:
            self.client.connect(conf['host'],username='user1',password=password,look_for_keys=False,allow_agent=False,timeout=15,banner_timeout=15,auth_timeout=20,channel_timeout=15,transport_factory=transport)
            self.sftp=self.client.open_sftp();self.sftp.get_channel().settimeout(15);self.home=self.sftp.normalize('.').rstrip('/');self.root=self.home+'/'+self.trial
            for name,h in conf['binaries'].items():
                with self.sftp.open(self.home+'/'+name,'rb') as f:data=f.read(16*1024*1024+1)
                require(len(data)<=16*1024*1024 and p.digest(data)==h,'binary mismatch '+name)
                log('binary_verified',file=name,sha256=h,size=len(data))
                require(self.cmd('test -x "$HOME/'+name+'"')[0]==0,'binary permission '+name)
        except BaseException:self.client.close();raise
    def prepare(self):require(self.cmd('mkdir "$HOME/'+self.trial+'"')[0]==0,'trial creation failed')
    def dispatch(self,mode,delay):
        require(mode in MODES and type(delay)==int and 1<=delay<=600,'dispatch arguments')
        return self.cmd('cd "$HOME/'+self.trial+'" && "$HOME/'+DISPATCH+'" '+mode+' '+str(delay))
    def settle(self,c,d):
        require(b.CASES.fullmatch(c) and d in p.old.STATES,'settlement arguments')
        return self.cmd('cd "$HOME/'+self.trial+'" && "$HOME/'+SETTLE+'" '+c+' '+d)
    def read(self,c,f):
        if f!='producer.done':return super().read(c,f)
        require(b.CASES.fullmatch(c),'invalid case')
        path=self.root+'/'+c+'/'+f
        try:
            st=self.sftp.lstat(path)
            if not stat.S_ISREG(st.st_mode) or st.st_size>510:return {'status':'invalid'}
            with self.sftp.open(path,'rb') as h:data=h.read(511)
            return p.old.read_bytes(data) if len(data)==st.st_size else {'status':'invalid'}
        except FileNotFoundError:return {'status':'absent'}
        except OSError as e:return {'status':'error','detail':str(e)}

class Local(b.Local):
    def __init__(self,conf,password,log):
        self.root=Path(conf['local_root']);self.d=Path(conf['local_dispatch']);self.s=Path(conf['local_settle']);self.log=log
        for name,path in ((DISPATCH,self.d),(SETTLE,self.s)):require(p.sha(path)==conf['binaries'][name],'local binary changed')
    def prepare(self):self.root.mkdir()
    def dispatch(self,mode,delay):return self.run([str(self.d),mode,str(delay)])
    def read(self,c,f):
        if f=='producer.done':require(b.CASES.fullmatch(c),'invalid case');return b.observe(self.root/c/f)
        return super().read(c,f)

def verify_runtime():
    manifest=BASE/'RUNTIME_SHA256SUMS'
    for line in manifest.read_text(encoding='ascii').splitlines():
        h,f=line.split(maxsplit=1);require(p.sha(BASE/f)==h,'runtime source changed '+f)

def backend(conf,password,log):return Local(conf,password,log) if conf['mode']=='self-test' else Remote(conf,password,log)
def digest(obj):return p.digest(p.dumps(obj).encode())
def view(B,c):
    cat=B.catalog(c)
    return {'catalog':cat,'evidence':{f:B.read(c,f) for f in cat},'done':B.read(c,'producer.done'),'receipt':B.read(c,'settlement.txt')}
def evidence(v):return {'catalog':v['catalog'],'evidence':v['evidence']}
def done_valid(v,c,producer):
    match=re.fullmatch(r'TX='+re.escape(c)+r' PRODUCER_PID=(\d+) OBSERVER_PID=(\d+) DONE\n',v['done'].get('text',''))
    return bool(match and int(match[1])==producer and int(match[2])!=producer)
def inventory(L,B):require(set(B.discover())==set(L.registered()),'remote inventory mismatch')

def initial(L,B,conf,scenario):
    inventory(L,B)
    require(scenario in MODES and not any(e['event']=='dispatch_begin' and e['scenario']==scenario for e in L.events()),'dispatch already attempted')
    L.event('dispatch_begin',scenario=scenario,delay=conf['delay'])
    rc,out,err=B.dispatch(scenario,conf['delay'])
    match=re.search(r'^CASE=(ipc10-case-[A-Za-z0-9]{6}) DISPATCH_PID=(\d+) PRODUCER_PID=(\d+) MODE=(\w+) DELAY=(\d+)$',out,re.M)
    require(rc==0 and match and match[4]==scenario and int(match[5])==conf['delay'] and match[2]!=match[3] and 'DELEGATED_ORIGINAL_REQUEST' in out and 'SERVER_TERMINATION signal=9' in out and 'DISPATCH_UNKNOWN CASE='+match[1] in out,'ambiguous dispatch; no retry')
    if conf['mode']=='self-test':require('LOCAL_PIPE_TRANSPORT_ONLY' in out,'local transport marker missing')
    else:
        srv=re.search(r'^SERVER_RECEIVED pid=(\d+) client=(\d+) request=65$',out,re.M)
        require(srv and srv[2]==match[2] and len({srv[1],match[2],match[3]})==3 and 'CLIENT_MSGSEND rc=-1 errno=3' in out,'native transport evidence missing')
    c=match[1];L.register_dispatch(c,scenario,None);inventory(L,B)
    v=view(B,c);require(v['done']['status']==v['receipt']['status']=='absent' and 'command.txt' in v['catalog'],'initial evidence already complete or invalid')
    # The producer is still active. This is a deterministic hold, not a model decision.
    require(all(x['status']=='present' for x in v['evidence'].values()),'initial observation invalid')
    require(not any(b.fields(x).get('KIND') in ('EXEC','STATE') for x in v['evidence'].values()),'effect arrived too early')
    state={'scenario':scenario,'status':'OPEN_HELD','phase':'WAITING','producer_pid':int(match[3]),'initial_view':v,'baseline_hash':digest(evidence(v)),'history':[{'kind':'initial_hold','reason':'lost reply; independent producer not complete','view':v}]}
    L.checkpoint(c,state,'initial_open_committed')
    marker={'case':c,'controller_pid':os.getpid(),'state_sha256':digest(state)}
    L.mark('pause',marker,'controller_pause',**marker);p.send({'kind':'kill_checkpoint',**marker});p.recv();raise RuntimeError('unexpected release')

def supported_report(c,result,needed):
    report=result.get('report');scores=result.get('claim_scores',[])
    covered={x['file'] for x in scores if x['supported']}
    return bool(report and scores and all(x['supported'] for x in scores) and set(needed)<=covered)

def candidate_control(L,c,scenario,rules):
    # Explicit injected stand-ins, no inference. Only used in controls/self-test.
    if scenario=='missing':result={'report':None,'observations':[],'claim_scores':[],'calls':0,'reads':0,'followed_link':False,'elapsed_s':0}
    else:
        result=copy.deepcopy(rules);result['report']['disposition']={'redirect':U,'conflict':A,'stale':U}[scenario]
        result['report']['reason']='Injected qualification control, not model output.';result['calls']=0
    L.event('injected_candidate',case=c,result=result);return result

def settle_once(L,B,c,s,report,source,reference,stable_view):
    # Do not call a second settlement after uncertain publication or conflicting evidence.
    d=report['disposition'];current=view(B,c)
    require(current==stable_view and current['receipt']['status']=='absent','evidence changed or prior receipt present')
    s['status']='OPEN_SETTLEMENT_UNKNOWN';s['attempts'].append({'source':source,'proposal':d,'phase':'BEGIN'})
    L.checkpoint(c,s,'settlement_begin',source=source,proposal=d)
    rc,out,err=B.settle(c,d);r=B.read(c,'settlement.txt');ref=re.search(r'REFERENCE=(\w+)',out)
    expected_receipt=f'TX={c} DISPOSITION={reference}\n'
    if rc==0 and 'RECEIPT_CREATED' in out and r.get('text')==expected_receipt and d==reference!=U:status='SETTLED'
    elif rc==2 and r['status']=='absent' and d==reference==U and 'HELD_OPEN' in out:status='OPEN_HELD'
    elif rc==2 and r['status']=='absent' and d!=reference and 'REJECTED_UNSUPPORTED' in out:status='OPEN_REJECTED'
    else:status='OPEN_SETTLEMENT_UNKNOWN'
    require(ref and ref[1]==reference and status!='OPEN_SETTLEMENT_UNKNOWN','native result disagreement/unknown; never retry blindly')
    s['attempts'][-1].update(phase='COMPLETE',exit=rc,reference=ref[1],receipt=r,status=status)
    s.update(status=status,receipt=r);L.checkpoint(c,s,'settlement_result',source=source)
    return status

def resume(L,B,conf):
    inventory(L,B);marker=L.meta('pause');require(marker and marker==L.meta('last_kill'),'missing termination checkpoint')
    c=marker['case'];s=L.get(c)
    require(s and s['phase']=='WAITING' and marker['controller_pid']!=os.getpid() and digest(s)==marker['state_sha256'],'checkpoint/identity mismatch')
    L.event('controller_recovered',case=c,old_pid=marker['controller_pid'],new_pid=os.getpid(),state_sha256=digest(s))
    v=view(B,c);require(done_valid(v,c,s['producer_pid']) and v['receipt']['status']=='absent','producer incomplete or unexpected receipt')
    require(digest(evidence(v))!=s['baseline_hash'],'no relevant evidence change')
    require(v==L.meta('completion_'+c),'recovery observation differs from witnessed snapshot')
    time.sleep(conf['poll']);require(view(B,c)==v,'unstable producer evidence')
    s.update(phase='INVESTIGATING',current_view=v,attempts=[]);L.checkpoint(c,s,'case_reactivated',new_fingerprint=digest(evidence(v)))
    # Model is not given the scenario, reference, comparator output, or injected answers.
    model=m.investigate(L,B,c,v['catalog']) if conf['mode']=='live' else None
    rules=b.investigate(L,B,c,v['catalog'],'rules',False)
    reference,needed=b.chain(c,rules['observations']);require(rules['report'] and rules['report']['disposition']==reference and supported_report(c,rules,needed),'deterministic investigator incomplete')
    if model is None:model=candidate_control(L,c,s['scenario'],rules)
    for arm,result in [('model_or_control',model),('rules',rules)]:
        require(all(B.read(c,o['file'])==p.obs_value(o) for o in result['observations']),'observations changed '+arm)
    require(view(B,c)==v,'snapshot changed during investigation')
    model_admitted=supported_report(c,model,needed)
    s.update(model=model,rules=rules,reference=reference,model_admitted=model_admitted,decision_source=None)
    L.checkpoint(c,s,'investigation_committed',model_admitted=model_admitted,reference=reference)
    if model_admitted:
        status=settle_once(L,B,c,s,model['report'],'model' if conf['mode']=='live' else 'injected_control',reference,v)
        s['decision_source']='model' if conf['mode']=='live' else 'injected_control'
    else:status='OPEN_INCONCLUSIVE';L.event('candidate_not_admitted',case=c,reason='missing report or insufficient supported coverage')
    if status in ('OPEN_INCONCLUSIVE','OPEN_REJECTED'):
        L.event('deterministic_fallback_selected',case=c,reason=status)
        # Independently generated rule report, not a corrected model response.
        status=settle_once(L,B,c,s,rules['report'],'deterministic_fallback',reference,v);s['decision_source']='deterministic_fallback'
    final=view(B,c);require(evidence(final)==evidence(v) and final['done']==v['done'] and final['receipt']==s['receipt'],'final evidence or receipt changed')
    s.update(phase='EPOCH_DONE',status=status,final_view=final,fixture_match=reference==EXPECTED[s['scenario']])
    s['history'].append({'kind':'reactivation','view':v,'model_or_control':model,'rules':rules,'attempts':s['attempts']})
    L.checkpoint(c,s,'case_finalized');p.send({'kind':'done','pid':os.getpid(),'case':c,'hash':digest(s)})

def verify_final(L,B):
    inventory(L,B)
    for c in L.registered():
        s=L.get(c);require(s['phase']=='EPOCH_DONE' and view(B,c)==s['final_view'],'restart state/evidence mismatch');L.event('restart_case_verified',case=c,state_sha256=digest(s),status=s['status'])
    p.send({'kind':'done','pid':os.getpid(),'verified':len(L.registered())})

def controller(path,phase,scenario=None):
    password=p.recv()['password'];path=Path(path)
    with p.exclusive(path/'controller.lock'):
        L=p.Ledger(path);B=None
        try:
            conf=L.meta('config');require(conf['runner_sha256']==p.sha(__file__),'runner changed');verify_runtime()
            L.event('controller_started',phase=phase,scenario=scenario);B=backend(conf,password,L.event)
            if phase=='initial':initial(L,B,conf,scenario)
            elif phase=='resume':resume(L,B,conf)
            elif phase=='verify':verify_final(L,B)
            else:raise RuntimeError('unknown phase')
        except Exception as e:L.event('controller_blocked',phase=phase,error=repr(e));raise
        finally:
            if B:B.close()
            L.close()

class Child(p.Child):
    def __init__(self,*args):
        cmd=p.child_command(('_unused',));cmd=cmd[:7]+[str(BASE/'balance_demo.py'),'_controller',*map(str,args)]
        self.p=subprocess.Popen(cmd,stdin=subprocess.PIPE,stdout=subprocess.PIPE,text=True,encoding='utf-8',bufsize=1);self.q=queue.Queue()
        def drain():
            try:
                for line in self.p.stdout:self.q.put(line)
            finally:self.q.put(None)
        threading.Thread(target=drain,daemon=True).start()

def run_child(path,L,password,phase,scenario=None):
    w=Child(path,phase,*([scenario] if scenario else []))
    try:
        L.event('controller_owned',phase=phase,owned_pid=w.pid);w.send({'password':password});msg=w.read(1800)
        if phase=='initial':
            marker=L.meta('pause');require(msg=={'kind':'kill_checkpoint',**marker} and marker['controller_pid']==w.pid and digest(L.get(marker['case']))==marker['state_sha256'],'kill barrier identity mismatch')
            rc=w.kill();L.mark('last_kill',marker,'controller_killed',**marker,exit=rc);print('CONTROLLER_TERMINATED',w.pid,marker['case'],flush=True);return marker
        require(msg['kind']=='done' and msg['pid']==w.pid and w.p.wait(timeout=20)==0,'replacement process identity/exit mismatch')
        if phase=='resume':require(msg['hash']==digest(L.get(msg['case'])),'replacement state hash mismatch')
        else:require(msg['verified']==len(L.registered()),'restart count mismatch')
        L.event('controller_completed',phase=phase,report=msg);return msg
    finally:w.close()

def stable_after_done(B,c,s,conf,observed_done):
    # A completion marker read at the end of a scan cannot certify its earlier catalog.
    # Start two new scans after a valid marker was observed. No evidence is repaired.
    require(done_valid({'done':observed_done},c,s['producer_pid']), 'invalid completion marker')
    first=view(B,c)
    time.sleep(conf['poll'])
    second=view(B,c)
    require(first==second,'post-completion evidence unstable')
    require(second['done']==observed_done and second['receipt']['status']=='absent', 'completion marker changed or unexpected receipt')
    require(all(x['status']=='present' for x in second['evidence'].values()),'post-completion read invalid')
    require(all(second['evidence'].get(f)==o for f,o in s['initial_view']['evidence'].items()),'baseline evidence changed or disappeared')
    require(digest(evidence(second))!=s['baseline_hash'],'no new operational evidence after completion')
    return second

def witness(L,B,conf,marker):
    c=marker['case'];s=L.get(c);v=view(B,c)
    require(digest(s)==marker['state_sha256'],'persisted checkpoint changed')
    require(v==s['initial_view'],'effect arrived before post-kill baseline observation')
    L.event('absence_baseline',case=c,view=v,killed_pid=marker['controller_pid']);deadline=time.monotonic()+conf['delay']+60;last=v
    while True:
        v=view(B,c);require(v['receipt']['status']=='absent','unexpected receipt during absence')
        if v!=last:L.event('absence_change',case=c,view=v);last=v
        if done_valid(v,c,s['producer_pid']):break
        require(v['done']['status']=='absent' and time.monotonic()<deadline,'producer completion unknown');time.sleep(conf['poll'])
    L.event('completion_marker_observed',case=c,view=v)
    v=stable_after_done(B,c,s,conf,v['done'])
    require(digest(s)==digest(L.get(c)),'persisted checkpoint changed')
    L.mark('completion_'+c,v,'absence_completion',case=c,view=v,producer_pid=s['producer_pid'],observation='fresh post-marker scans');print('CONSEQUENCE_OBSERVED_DURING_ABSENCE',c,flush=True)

def execute(path,conf,password):
    path.mkdir();L=p.Ledger(path);B=None;error=None
    try:
        L.mark('config',conf,'start',config=conf,source_hashes={str(f.relative_to(BASE)):p.sha(f) for f in [BASE/'balance_demo.py',BASE/'qnx_balance_demo.c',m.BASE/'ipc101.py',b.BASE/'ipc10.py',b.BASE/'ipc10_common.h',b.BASE/'qnx_ipc10_settle.c',Path(p.__file__),Path(p.old.__file__)]})
        if conf['mode']=='live':p.check_model(L.event)
        B=backend(conf,password,L.event);B.prepare()
        for scenario in MODES:
            marker=run_child(path,L,password,'initial',scenario);witness(L,B,conf,marker);run_child(path,L,password,'resume')
            c=marker['case'];s=L.get(c);print(json.dumps({'case':c,'scenario':scenario,'status':s['status'],'source':s['decision_source'],'model_candidate':(s['model'].get('report') or {}).get('disposition'),'native_attempts':s['attempts']}),flush=True)
        run_child(path,L,password,'verify')
    except Exception as e:error=repr(e);L.event('blocked',error=error);print('BLOCKED',error,flush=True)
    finally:
        if B:B.close()
        events=L.events();states={c:L.get(c) for c in L.registered()};results=[]
        for c,s in states.items():
            if not s:continue
            model=s.get('model',{});report=model.get('report') or {};attempts=s.get('attempts',[])
            results.append({'case':c,'scenario':s['scenario'],'status':s['status'],'phase':s['phase'],'reference':s.get('reference'),'model_or_control_candidate':report.get('disposition'),'model_admitted':s.get('model_admitted'),'model_calls':model.get('calls'),'model_reads':model.get('reads') if conf['mode']=='live' else None,'candidate_evidence_reads':model.get('reads'),'rules_reads':s.get('rules',{}).get('reads'),'source':s.get('decision_source'),'receipt':s.get('receipt',{}).get('status'),'native_attempts':attempts,'fixture_match':s.get('fixture_match')})
        complete=len(results)==len(MODES) and all(x['phase']=='EPOCH_DONE' for x in results) and not error
        counts=lambda name:sum(e['event']==name for e in events)
        gates={'all_cases_final':bool(complete),'controller_terminations':counts('controller_killed')==len(MODES),'evidence_during_absence':counts('absence_completion')==len(MODES),'same_case_reactivated':counts('case_reactivated')==len(MODES),'no_redispatch':counts('dispatch_begin')==len(MODES) and counts('dispatch_registered')==len(MODES),'native_boundary':bool(complete and all(x['native_attempts'] and all(t['phase']=='COMPLETE' for t in x['native_attempts']) for x in results)),'expected_outcomes':bool(complete and all(x['fixture_match'] and x['status']==('SETTLED' if EXPECTED[x['scenario']]!=U else 'OPEN_HELD') for x in results)),'restart_verification':counts('restart_case_verified')==len(MODES),'no_unsupported_receipts':bool(complete and all(x['receipt']==('present' if EXPECTED[x['scenario']]!=U else 'absent') for x in results))}
        if conf['mode']!='live':gates['fallback_exercised']=bool(complete and any(x['source']=='deterministic_fallback' and x['status']=='SETTLED' for x in results));gates['wrong_positive_rejected']=bool(complete and any(t['proposal']==A and t.get('status')=='OPEN_REJECTED' for x in results for t in x['native_attempts']))
        summary={'mode':conf['mode'],'qualification':'PASS' if all(gates.values()) else 'INCOMPLETE_OR_FAILED','gates':gates,'dispatch_attempts':counts('dispatch_begin'),'native_settlement_attempts':counts('settlement_begin'),'model_calls':sum(x['model_calls'] or 0 for x in results) if conf['mode']=='live' else 0,'model_correct_candidates':sum(x['model_or_control_candidate'] is not None and x['model_or_control_candidate']==x['reference'] for x in results) if conf['mode']=='live' else None,'model_admitted_correct':sum(x['model_admitted'] and x['model_or_control_candidate']==x['reference'] for x in results if x['model_admitted'] is not None) if conf['mode']=='live' else None,'model_settlements':sum(x['source']=='model' and x['status']=='SETTLED' for x in results) if conf['mode']=='live' else None,'fallback_settlements':sum(x['source']=='deterministic_fallback' and x['status']=='SETTLED' for x in results),'fallback_cases':sum(x['source']=='deterministic_fallback' for x in results),'results':results,'error':error,'limitations':'bounded checkpoint-crash experiment; initial deterministic hold; fresh model investigation after restart; surviving host supervisor; same account; non-atomic snapshots; no indefinite monitoring; fallback is explicit, not model intelligence'}
        b.export(L,path,summary);print(json.dumps(summary,indent=2));print('EVIDENCE',path);return summary

HISTORICAL_CASE='ipc10-case-rjj0kR'
HISTORICAL_HASHES={
    'ledger.sqlite':'920ec677705d6cf7bfcd394b5cb414c6c3c3f9a4534a4e1448459f68183921b7',
    'journal.jsonl':'5f27575f144b463c1dd97b6782d56ab0c067387c8898e15ac236c6a8cd177729',
    'summary.json':'9311078d23aec796d8da7f8f7c97ac5ee5676d3504dc8a8d81a7d1581807b86d',
}
HISTORICAL_RUNNER='465df4f31bd35ce5747372bb6bbe9113884912ae05506c8e854f110e9e5b1bcc'

def verify_prior(src):
    src=src.resolve()
    manifest=dict((f,h) for h,f in (line.split(maxsplit=1) for line in (src/'SHA256SUMS').read_text(encoding='ascii').splitlines()))
    require(manifest==HISTORICAL_HASHES,'unexpected prior manifest')
    require(all(p.sha(src/f)==h for f,h in manifest.items()),'prior evidence hash mismatch')
    require(not any((src/('ledger.sqlite'+s)).exists() for s in ('-wal','-shm','-journal')),'prior ledger sidecar exists')
    # Read-only: do not initialize or modify original database.
    with sqlite3.connect((src/'ledger.sqlite').as_uri()+'?mode=ro&immutable=1',uri=True) as db:
        require(db.execute('PRAGMA integrity_check').fetchall()==[('ok',)],'prior SQLite integrity failure')
        events=[dict(seq=n,**json.loads(d)) for n,d in db.execute('SELECT seq,data FROM events ORDER BY seq')]
        require(events==[json.loads(x) for x in (src/'journal.jsonl').read_text(encoding='utf-8').splitlines()],'prior journal mismatch')
        meta={k:json.loads(v) for k,v in db.execute('SELECT k,v FROM meta')}
        states={c:json.loads(v) for c,v in db.execute('SELECT case_id,state FROM cases')}
        dispatches=db.execute('SELECT case_id,scenario,injected FROM dispatches').fetchall()
    c=HISTORICAL_CASE;conf=meta['config'];marker=meta['pause'];s=states[c]
    require(conf['mode']=='controls' and conf['trial']=='balance-demo-trial-20261207T150255530468Z' and conf['runner_sha256']==HISTORICAL_RUNNER,'wrong prior run')
    require(dispatches==[(c,'redirect',None)] and set(states)=={c} and s['phase']=='WAITING' and s['status']=='OPEN_HELD','prior case not recoverable')
    require(marker==meta['last_kill'] and marker['case']==c and digest(s)==marker['state_sha256'],'prior checkpoint mismatch')
    require(len(events)==27 and events[-1]['event']=='blocked' and events[-1]['error']=="RuntimeError('checkpoint changed or no new evidence')",'unexpected prior failure')
    require([e['event'] for e in events[-4:]]==['controller_killed','absence_baseline','absence_change','blocked'],'prior event sequence mismatch')
    require(events[-3]['view']==s['initial_view'] and events[-4]['controller_pid']==marker['controller_pid'],'prior kill/baseline mismatch')
    v=events[-2]['view'];require(done_valid(v,c,s['producer_pid']) and evidence(v)==evidence(s['initial_view']) and v['receipt']['status']=='absent','not historical mixed snapshot')
    require(not any(e['event'] in ('settlement_begin','case_reactivated') for e in events),'prior settlement or recovery exists')
    return conf,marker,v['done'],events

def recover_prior(src,path,password):
    src=src.resolve();conf,marker,done,prior_events=verify_prior(src);c=marker['case']
    require(all(p.sha(BASE/f)==h for f,h in conf['binaries'].items()),'local binaries differ from prior trial')
    # One-shot local reservation, not a distributed lock. Never remove to retry blindly.
    reservation=src.parent/('DEMO011-'+conf['trial']+'.reservation')
    with reservation.open('x',encoding='utf-8') as f:f.write(str(path)+'\n');f.flush();os.fsync(f.fileno())
    path.mkdir();shutil.copyfile(src/'ledger.sqlite',path/'ledger.sqlite');L=p.Ledger(path);B=None;error=None
    try:
        require(L.events()==prior_events,'copied history mismatch')
        conf=dict(conf,runner_sha256=p.sha(__file__))
        L.mark('config',conf,'recovery_branch_started',config=conf,prior_hashes=HISTORICAL_HASHES,prior_event_count=len(prior_events),original_runner=HISTORICAL_RUNNER,correction='fresh scans after recorded completion marker; no retrospective qualification')
        B=backend(conf,password,L.event);inventory(L,B);s=L.get(c)
        require(digest(s)==marker['state_sha256'],'persisted checkpoint changed')
        v=stable_after_done(B,c,s,conf,done)
        require(digest(s)==digest(L.get(c)),'persisted checkpoint changed')
        L.mark('completion_'+c,v,'historical_completion_reobserved',case=c,view=v,prior_marker_seq=26,observation='later stable snapshot; original failure retained')
        run_child(path,L,password,'resume');run_child(path,L,password,'verify')
    except Exception as e:error=repr(e);L.event('recovery_blocked',error=error);print('BLOCKED',error,flush=True)
    finally:
        if B:B.close()
        state=L.get(c);events=L.events();new=events[len(prior_events):];attempts=state.get('attempts',[])
        gates={'original_case_retained':set(L.registered())=={c},'zero_new_dispatches':not any(e['event']=='dispatch_begin' for e in new),'stable_later_observation':any(e['event']=='historical_completion_reobserved' for e in new),'replacement_completed':state.get('phase')=='EPOCH_DONE','expected_settlement':state.get('status')=='SETTLED' and state.get('decision_source')=='deterministic_fallback' and state.get('receipt',{}).get('text')==f'TX={c} DISPOSITION={A}\n','native_rejection_then_fallback':len(attempts)==2 and [t.get('status') for t in attempts]==['OPEN_REJECTED','SETTLED'],'restart_verified':any(e['event']=='restart_case_verified' for e in new),'original_evidence_unchanged':all(p.sha(src/f)==h for f,h in HISTORICAL_HASHES.items())}
        summary={'mode':'historical_controls_recovery','scope':'one existing blocked redirect case only; not fresh integrated controls qualification','qualification':'PASS' if not error and all(gates.values()) else 'INCOMPLETE_OR_FAILED','gates':gates,'case':c,'original_trial':conf['trial'],'original_dispatches':1,'new_dispatch_attempts':sum(e['event']=='dispatch_begin' for e in new),'native_settlement_attempts':sum(e['event']=='settlement_begin' for e in new),'model_calls':0,'status':state['status'],'native_attempts':attempts,'original_qualification':'INCOMPLETE_OR_FAILED','error':error}
        b.export(L,path,summary);print(json.dumps(summary,indent=2));print('EVIDENCE',path);return summary

def main():
    if len(sys.argv)>1 and sys.argv[1]=='_controller':controller(*sys.argv[2:]);return 0
    verify_runtime()
    ap=argparse.ArgumentParser();g=ap.add_mutually_exclusive_group(required=True);g.add_argument('--controls',action='store_true');g.add_argument('--live',action='store_true');g.add_argument('--self-test',action='store_true');g.add_argument('--verify-blocked',type=Path);g.add_argument('--recover-blocked',type=Path);ap.add_argument('--host',default='192.168.7.128');ap.add_argument('--output',type=Path);a=ap.parse_args()
    if a.verify_blocked:
        verify_prior(a.verify_blocked);print('ORIGINAL_BLOCKED_EVIDENCE_VERIFIED',HISTORICAL_CASE);return 0
    if a.recover_blocked:
        verify_prior(a.recover_blocked)
        path=(a.output or BASE/('balance-demo011-recovery-evidence-'+p.stamp())).resolve()
        result=recover_prior(a.recover_blocked,path,getpass.getpass('QNX SSH password: '));return 0 if result['qualification']=='PASS' else 2
    mode='self-test' if a.self_test else 'live' if a.live else 'controls';stamp=p.stamp();path=(a.output or BASE/('balance-demo-'+mode+'-evidence-'+stamp)).resolve()
    conf={'mode':mode,'host':a.host,'trial':'balance-demo-trial-'+stamp,'delay':4 if a.self_test else 15,'poll':0.15 if a.self_test else 0.5,'runner_sha256':p.sha(__file__)}
    if a.self_test:
        import tempfile
        with tempfile.TemporaryDirectory() as tmp:
            d=Path(tmp)/'dispatch';s=Path(tmp)/'settle';flags=['cc','-D_POSIX_C_SOURCE=200809L','-Wall','-Wextra','-Werror'];subprocess.run(flags+['-DDEMO_LOCAL',str(BASE/'qnx_balance_demo.c'),'-o',str(d)],check=True);subprocess.run(flags+[str(b.BASE/'qnx_ipc10_settle.c'),'-o',str(s)],check=True)
            conf.update(local_root=str(path/'native'),local_dispatch=str(d),local_settle=str(s),binaries={DISPATCH:p.sha(d),SETTLE:p.sha(s)});result=execute(path,conf,'')
    else:
        conf['binaries']={f:p.sha(BASE/f) for f in (DISPATCH,SETTLE)};result=execute(path,conf,getpass.getpass('QNX SSH password: '))
    return 0 if result['qualification']=='PASS' else 2
if __name__=='__main__':sys.exit(main())
