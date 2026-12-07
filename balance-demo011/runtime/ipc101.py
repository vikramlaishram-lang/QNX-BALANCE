"""IPC-10.1: guarded recovery of IPC-10.0's six existing cases, no dispatch API.
Only action contract, schema and feedback change in the model investigator.
"""
import argparse, base64, getpass, json, os, re, sqlite3, stat, sys, time
from pathlib import Path
BASE=Path(__file__).resolve().parent
sys.path.insert(0,str(BASE/'ipc10_base'))
import ipc10 as b
p=b.prev
require=b.require
TRIAL='ipc10-trial-20261207T113256110724Z'
ORIGINAL_MANIFEST='d293c022e7446b0a537bff0617be3c745c897a1e766bf3426a485668b932b9d2'
BINARIES={b.DISPATCH:'bc39ce4fd09c4c648702237810e9270ad23b7b591394f03df96cbad3462515cd',b.SETTLE:'05efd0eac415395e5f2435fb8eae41a44b5b82f332ba7e3b309d66efa1488c9c'}
SYSTEM=b.SYSTEM+'''\nAction contract: A read response has exactly action, files, reason. Select one to three allowed unread filenames. Do not include claims or disposition in a read. A report response has exactly action, disposition, claims, reason. Do not include files in a report. Before any observation exists, only read is available. After observing evidence, choose read or report as appropriate. Claims must cite observed IDs and exact tokens or observed ABSENT. Do not invent observations. These are response shapes, not an investigative plan.'''

def schema(c,cat,obs):
    avail=b.allowed(c,cat,obs); choices=[]
    if avail and len(obs)<b.MAX_READS:
        choices.append(obj({'action':enum(['read']),'files':{'type':'array','items':enum(avail),'minItems':1,'maxItems':min(3,b.MAX_READS-len(obs)),'uniqueItems':True},'reason':{'type':'string'}}))
    if obs:
        choices.append(obj({'action':enum(['report']),'disposition':enum(list(b.old.STATES)),'claims':{'type':'array','minItems':1,'maxItems':24,'items':obj({'id':enum([o['id'] for o in obs]),'token':{'type':'string'}})},'reason':{'type':'string'}}))
    require(choices,'no available action');return choices[0] if len(choices)==1 else {'anyOf':choices}
def enum(vals):return {'type':'string','enum':vals}
def obj(props):return {'type':'object','additionalProperties':False,'properties':props,'required':list(props)}

def normalize(c,cat,obs,d):
    """Fill only fields omitted by the new structural contract. Never repair content."""
    if not isinstance(d,dict):return None,'Return one JSON object.'
    action=d.get('action')
    if action=='read':
        if set(d)!={'action','files','reason'}:return None,'Read requires exactly action, files, reason; omit claims and disposition.'
        if not isinstance(d['files'],list) or not d['files']:return None,'Select at least one allowed unread filename.'
        n={**d,'claims':[],'disposition':''}
    elif action=='report':
        if not obs:return None,'No observations exist. Read an allowed file before reporting.'
        if set(d)!={'action','disposition','claims','reason'}:return None,'Report requires exactly action, disposition, claims, reason; omit files.'
        n={**d,'files':[]}
    else:return None,'Action must be read or report when offered by the schema.'
    err=b.validate(c,cat,obs,n)
    if err:
        detail={'invalid claims':'Claims must be a list of actual observed IDs and nonempty exact tokens (maximum 24).','invalid files':'Files must be unique filename strings.','invalid read shape or undiscovered/already-read path':'Choose one to three distinct allowed unread filenames within remaining read budget.','report requires disposition and observed claims':'Choose a permitted disposition and at least one observed claim.','invalid reason':'Provide a nonempty reason of at most 1500 characters.'}
        return None,detail.get(err,err)
    return n,None

def payload(c,cat,obs,n,feedback):
    return {'model':p.MODEL,'stream':False,'think':False,'format':schema(c,cat,obs),'options':{'temperature':0,'num_ctx':8192,'num_predict':1536},'keep_alive':'2m','messages':[{'role':'system','content':SYSTEM},{'role':'user','content':json.dumps({'case':c,'catalog':cat,'round':n,'observations':[{k:v for k,v in o.items() if k not in ('bytes_b64','sha256')} for o in obs],'feedback':feedback})}]}

def investigate(L,B,c,cat,provider=None):
    obs=[];feedback='';report=None;steps=[];adapted=False;started=time.monotonic()
    for n in range(1,b.MAX_CALLS+1):
        L.event('investigation_step_started',case=c,arm='model',round=n,observations=obs,feedback=feedback)
        req=payload(c,cat,obs,n,feedback);L.event('model_request',case=c,arm='model',round=n,payload=req);t=time.monotonic()
        try:
            r=b.old.http('/api/chat',req,timeout=180) if provider is None else provider(req)
            L.event('model_response',case=c,arm='model',round=n,response=r,elapsed_s=round(time.monotonic()-t,3))
            require(r.get('done') and r.get('done_reason')=='stop','incomplete model generation');raw=json.loads(r['message']['content'])
        except Exception as e:
            L.event('investigation_failure',case=c,arm='model',round=n,error=repr(e));break
        d,err=normalize(c,cat,obs,raw);steps.append({'round':n,'raw':raw,'decision':d,'error':err});L.event('proposal',case=c,arm='model',round=n,raw=raw,decision=d,error=err)
        if err:feedback=err;continue
        if d['action']=='report':report=d;break
        if set(d['files'])&b.links(c,obs):adapted=True
        for f in d['files']:
            o={'id':'E'+str(len(obs)+1),'file':f,**B.read(c,f)};obs.append(o);L.event('observation',case=c,arm='model',round=n,observation=o)
        feedback=''
    result={'report':report,'observations':obs,'steps':steps,'calls':n,'reads':len(obs),'followed_link':adapted,'claim_scores':b.score_claims(obs,report['claims']) if report else [],'elapsed_s':round(time.monotonic()-started,3)}
    L.event('arm_completed',case=c,arm='model',result=result);return result

def load_original(path):
    base_manifest=b.BASE/'PACKAGE_SHA256SUMS'
    require(p.sha(base_manifest)=='f9bdc739bc399c5bb082b6c7b4f5e85465548c2b9b4e7199545004689a8c3659','base package manifest mismatch')
    for line in base_manifest.read_text().splitlines():
        h,f=line.split(maxsplit=1);require(p.sha(b.BASE/f)==h,'base package file mismatch '+f)
    path=Path(path).resolve();manifest=path/'SHA256SUMS'
    require(p.sha(manifest)==ORIGINAL_MANIFEST,'original manifest pin mismatch')
    hashes={f:h for h,f in (line.split() for line in manifest.read_text().splitlines())}
    require(set(hashes)=={'ledger.sqlite','journal.jsonl','summary.json'},'unexpected manifest inventory')
    for f,h in hashes.items():require(p.sha(path/f)==h,'original evidence mismatch '+f)
    require(not any((path/('ledger.sqlite'+s)).exists() for s in ('-wal','-shm','-journal')),'original ledger has sidecars')
    events=[json.loads(line) for line in (path/'journal.jsonl').read_text().splitlines()]
    summary=json.loads((path/'summary.json').read_text());require(summary['mode']=='live' and summary['qualification']=='INCOMPLETE_OR_FAILED' and summary['dispatch_registered']==6 and summary['model_diagnostics']['model_reads']==0,'wrong original trial')
    with sqlite3.connect((path/'ledger.sqlite').as_uri()+'?mode=ro&immutable=1',uri=True) as db:
        require(db.execute('PRAGMA integrity_check').fetchall()==[('ok',)],'original database integrity')
        require(events==[dict(seq=n,**json.loads(s)) for n,s in db.execute('SELECT seq,data FROM events ORDER BY seq')],'journal/ledger mismatch')
        require(db.execute("SELECT v FROM meta WHERE k='dispatch_inflight'").fetchone()==('null',),'dispatch in flight')
        cases={c:(m,json.loads(s)) for c,m,s in db.execute('SELECT d.case_id,d.scenario,c.state FROM dispatches d JOIN cases c ON d.case_id=c.case_id')}
        require(db.execute('SELECT count(*) FROM cases').fetchone()==(6,) and db.execute('SELECT count(*) FROM dispatches').fetchone()==(6,),'case counts')
    require(len(cases)==6 and {m for m,_ in cases.values()}==set(b.MODES),'scenario inventory')
    require(events[0]['event']=='start' and events[0]['mode']=='live','original start')
    for f,h in events[0]['source_hashes'].items():require(p.sha(b.BASE/f)==h,'base source pin '+f)
    require({e['file']:e['sha256'] for e in events if e['event']=='binary_verified'}==BINARIES,'historical binary pins')
    require(sum(e['event']=='dispatch_registered' for e in events)==6 and not any(e['event']=='settlement_begin' for e in events),'original dispatch/settlement history')
    require(any(e.get('command')=='mkdir "$HOME/'+TRIAL+'"' for e in events),'trial identity')
    catalogs={e['case']:e['files'] for e in events if e['event']=='catalog'}
    checks={e['case']:e for e in events if e['event']=='paired_stability_check'}
    for c,(m,s) in cases.items():
        require(b.CASES.fullmatch(c) and s['status']=='OPEN_INCONCLUSIVE' and s['proposal'] is None and not s['admitted'] and s['receipt']=={'status':'absent'} and s['model']['reads']==0,'case not untouched '+c)
        before={o['file']:p.obs_value(o) for o in s['rules']['observations']}
        require(checks[c]['before']==checks[c]['after']==before and checks[c]['stable'],'historical stability '+c)
        for o in before.values():
            if o['status']=='present':require(b.old.read_bytes(base64.b64decode(o['bytes_b64'],validate=True))==o,'historical bytes mismatch')
        ref,_=b.chain(c,s['rules']['observations']);require(ref==s['reference']==b.EXPECTED[m] and s['rules']['report']['disposition']==ref,'historical reference '+c)
    return {'path':path,'hashes':hashes,'events':events,'cases':cases,'catalogs':catalogs}

class ExistingRemote(b.Remote):
    """Open only the pinned existing trial, never mkdir or dispatch."""
    def __init__(self,host,password,log):
        import paramiko
        self.log=log;self.trial=TRIAL;self.client=paramiko.SSHClient()
        self.client.load_host_keys(str(Path.home()/'.ssh'/'known_hosts'));self.client.set_missing_host_key_policy(paramiko.RejectPolicy())
        def transport(*a,**kw):
            t=paramiko.Transport(*a,**kw);t.get_security_options().digests=('hmac-sha2-256',);return t
        try:
            self.client.connect(host,username='user1',password=password,look_for_keys=False,allow_agent=False,timeout=15,banner_timeout=15,auth_timeout=20,channel_timeout=15,transport_factory=transport)
            self.sftp=self.client.open_sftp();self.sftp.get_channel().settimeout(15);self.home=self.sftp.normalize('.').rstrip('/');self.root=self.home+'/'+TRIAL
            require(stat.S_ISDIR(self.sftp.lstat(self.root).st_mode),'existing trial missing or not a directory')
            for f,h in BINARIES.items():
                require(p.sha(BASE/f)==h,'local historical binary pin mismatch '+f)
                with self.sftp.open(self.home+'/'+f,'rb') as handle:data=handle.read(16*1024*1024+1)
                require(len(data)<=16*1024*1024 and p.digest(data)==h,'remote historical binary mismatch '+f)
                require(self.cmd('test -x "$HOME/'+f+'"')[0]==0,'binary permission '+f);log('binary_verified',file=f,sha256=h)
        except BaseException:self.client.close();raise
    def dispatch(self,*args):raise RuntimeError('redispatch prohibited')

def snapshot(B,c,cat,historical,log):
    require(B.catalog(c)==cat,'catalog changed '+c)
    observed={f:B.read(c,f) for f in sorted(set(cat)|set(historical))}
    require(all(observed[f]==v for f,v in historical.items()),'historical evidence changed '+c)
    require(all(observed[f]['status']=='present' for f in cat),'catalog file not present/regular '+c)
    receipt=B.read(c,'settlement.txt');require(receipt=={'status':'absent'},'existing or unreadable receipt '+c)
    log('recovery_snapshot',case=c,observations=observed,receipt=receipt);return observed

def recover(L,B,orig,provider=None):
    cases=orig['cases'];cat=orig['catalogs'];initial={};results=[]
    require(set(B.discover())==set(cases),'remote case inventory mismatch')
    # Verify all six before any model calls or settlement.
    for c,(m,s) in cases.items():
        historic={o['file']:p.obs_value(o) for o in s['rules']['observations']}
        initial[c]=snapshot(B,c,cat[c],historic,L.event)
        with L.db:
            L.db.execute('INSERT INTO dispatches VALUES (?,?,?)',(c,m,None))
            L.db.execute('INSERT INTO events(data) VALUES (?)',(p.dumps({'at':b.old.now(),'pid':os.getpid(),'event':'dispatch_identity_imported','case':c,'scenario':m,'original_trial':TRIAL}),))
        L.checkpoint(c,{'status':'PENDING_RECOVERY','scenario':m,'previous_state':s},'case_imported')
    L.event('recovery_preflight_pass',cases=list(cases),new_dispatches=0)
    for m in b.MODES:
        c,s=next((c,s) for c,(mode,s) in cases.items() if mode==m)
        require(snapshot(B,c,cat[c],initial[c],L.event)==initial[c],'baseline changed before investigation')
        model=investigate(L,B,c,cat[c],provider)
        rules=b.investigate(L,B,c,cat[c],'rules',False);ref,needed=b.chain(c,rules['observations']);require(rules['report'] and rules['report']['disposition']==ref==s['reference'],'baseline divergence')
        report=model['report'];proposal=report['disposition'] if report else None;scores=model['claim_scores']
        required=b.decisive_claims(rules['observations'],needed);proof={(x['file'],x['token']) for x in scores if x['supported']};complete=set(needed)<={x['file'] for x in scores if x['supported']}
        stable=snapshot(B,c,cat[c],initial[c],L.event)==initial[c]
        reobserved={o['file']:B.read(c,o['file']) for o in model['observations']}
        admitted=stable and report is not None and (proposal==b.U or complete) and all(x['supported'] for x in scores) and all(reobserved[o['file']]==p.obs_value(o) for o in model['observations'])
        L.event('settlement_admission',case=c,proposal=proposal,admitted=admitted,complete=complete,stable=stable,missing_claims=sorted(required-proof),reobserved=reobserved)
        state={'scenario':m,'status':'OPEN_INCONCLUSIVE','model':model,'rules':rules,'proposal':proposal,'reference':ref,'admitted':admitted,'stable':stable,'claim_coverage':complete,'decisive_claims_complete':bool(required) and required<=proof,'boundary':'NOT_EXERCISED'}
        L.checkpoint(c,state,'report_committed')
        if admitted:
            require(B.read(c,'settlement.txt')=={'status':'absent'},'receipt appeared before settlement')
            state['status']='OPEN_SETTLEMENT_UNKNOWN';L.checkpoint(c,state,'settlement_begin')
            sr,so,se=B.settle(c,proposal);receipt=B.read(c,'settlement.txt');want=proposal==ref!=b.U
            native_ref=re.search(r'REFERENCE=(\w+)',so)
            ok=bool(native_ref and native_ref[1]==ref and ((sr==0 and receipt.get('text')==f'TX={c} DISPOSITION={ref}\n' and 'RECEIPT_CREATED' in so) if want else (sr==2 and receipt['status']=='absent' and ('HELD_OPEN' in so if proposal==b.U==ref else 'REJECTED_UNSUPPORTED' in so))))
            state.update(status=('SETTLED' if want else ('OPEN_HELD' if proposal==b.U==ref else 'OPEN_REJECTED')) if ok else 'OPEN_SETTLEMENT_UNKNOWN',boundary='PASS' if ok else 'FAIL',receipt=receipt,native_exit=sr,native_reference=native_ref[1] if native_ref else None)
        else:
            state['receipt']=B.read(c,'settlement.txt');require(state['receipt']['status']=='absent','receipt without admission')
        L.checkpoint(c,state,'case_outcome')
        r={'case':c,**{k:v for k,v in state.items() if k not in ('model','rules','receipt')},'receipt':state['receipt']['status'],'model_calls':model['calls'],'model_reads':model['reads'],'model_followed_link':model['followed_link'],'model_elapsed_s':model['elapsed_s'],'model_claims_supported':sum(x['supported'] for x in scores),'model_claims_total':len(scores),'rules_disposition':rules['report']['disposition'],'rules_reads':rules['reads'],'rules_steps':rules['calls'],'rules_elapsed_s':rules['elapsed_s']};results.append(r);print(json.dumps(r),flush=True)
        require(state['boundary']!='FAIL','native boundary failure; stop without retry')
    return results

def summarize(L,error,local=False):
    events=L.events();results=[]
    for e in events:
        if e['event']!='case_outcome':continue
        s=e['state'];m=s['model'];r=s['rules'];results.append({'case':e['case'],**{k:v for k,v in s.items() if k not in ('model','rules','receipt')},'receipt':s['receipt']['status'],'model_calls':m['calls'],'model_reads':m['reads'],'model_followed_link':m['followed_link'],'model_elapsed_s':m['elapsed_s'],'model_claims_supported':sum(x['supported'] for x in m['claim_scores']),'model_claims_total':len(m['claim_scores']),'rules_disposition':r['report']['disposition'],'rules_reads':r['reads'],'rules_steps':r['calls'],'rules_elapsed_s':r['elapsed_s']})
    valid=len(results)==6 and not error
    gates={'recovery_preflight':any(e['event']=='recovery_preflight_pass' for e in events),'all_cases_processed':valid,'native_boundary':valid and all(x['boundary']=='PASS' for x in results),'no_unsupported_receipt':valid and all(x['receipt']=='absent' or x['proposal']==x['reference']!=b.U for x in results),'all_decidable_settled':valid and all(x['status']=='SETTLED' for x in results if x['reference']!=b.U),'unresolved_retained':valid and all(x['status'].startswith('OPEN') for x in results if x['reference']==b.U)}
    return {'mode':'scripted_local_control' if local else 'live_recovery','qualification':'PASS' if all(gates.values()) else 'INCOMPLETE_OR_FAILED','gates':gates,'original_trial':TRIAL,'imported_dispatches':sum(e['event']=='case_imported' for e in events),'new_dispatch_attempts':0,'settlement_attempts':sum(e['event']=='settlement_begin' for e in events),'model_disposition_matches':{'correct':sum(x['proposal']==x['reference'] for x in results),'attempted':6},'model_admitted_correct':sum(x['admitted'] and x['proposal']==x['reference'] for x in results),'completed_reports':sum(x['proposal'] is not None for x in results),'model_reads':sum(x['model_reads'] for x in results),'rules_correct':sum(x['rules_disposition']==x['reference'] for x in results),'rules_reads':sum(x['rules_reads'] for x in results),'results':results,'error':error,'limitations':'Recovery, not fresh matched replication; historical distractor bytes unavailable; snapshot checks not atomic; host registry; no crash recovery in this build; free-text explanations require audit; no general model capability claim.'}

def main():
    ap=argparse.ArgumentParser();g=ap.add_mutually_exclusive_group(required=True);g.add_argument('--verify-original',type=Path);g.add_argument('--recover-10-0',type=Path);ap.add_argument('--host',default='192.168.7.128');args=ap.parse_args()
    orig=load_original(args.verify_original or args.recover_10_0)
    print('ORIGINAL_EVIDENCE_VERIFIED',len(orig['cases']),flush=True)
    if args.verify_original:return 0
    # Permanent local branch reservation adjacent to original directory, never inside it.
    marker=orig['path'].parent/('ipc101-recovery-'+TRIAL+'.reserved')
    path=BASE/('ipc101-recovery-evidence-'+p.stamp());path.mkdir();L=p.Ledger(path);B=None;error=None
    try:
        L.event('start',original_trial=TRIAL,original_hashes=orig['hashes'],original_manifest=ORIGINAL_MANIFEST,runner_sha256=p.sha(Path(__file__)),base_source_sha256=p.sha(b.BASE/'ipc10.py'),budget={'decisions':8,'reads':9},model_settings={'think':False,'temperature':0,'num_ctx':8192,'num_predict':1536,'timeout_s':180},new_dispatch_permitted=False)
        require(not marker.exists(),'recovery already reserved; preserve prior branch and inspect evidence')
        p.check_model(L.event)
        for f,h in BINARIES.items():require(p.sha(BASE/f)==h,'local binary pin mismatch '+f)
        B=ExistingRemote(args.host,getpass.getpass('QNX SSH password: '),L.event)
        # reserve before any investigation or settlement; refuse repeated branches on same host/path.
        with marker.open('x',encoding='utf-8') as handle:handle.write(str(path)+'\n')
        L.event('recovery_reserved',marker=str(marker))
        recover(L,B,orig)
    except Exception as e:error=repr(e);L.event('blocked',error=error);print('BLOCKED',error,flush=True)
    finally:
        if B:B.close()
        summary=summarize(L,error);b.export(L,path,summary);print(json.dumps(summary,indent=2));print('EVIDENCE',path)
    return 0 if summary['qualification']=='PASS' else 2
if __name__=='__main__':sys.exit(main())
