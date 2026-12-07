"""Read-only tests on a supplied actual qualification evidence directory or ZIP."""
import argparse, io, json, shutil, sqlite3, tempfile, threading, unittest, zipfile
from pathlib import Path, PurePosixPath
from urllib.request import urlopen, Request
from urllib.error import HTTPError
from http.server import ThreadingHTTPServer
import console as c

class Tests(unittest.TestCase):
    def setUp(self):
        self.tmp=tempfile.TemporaryDirectory();self.root=Path(self.tmp.name)
        for p in FIXTURE.iterdir():
            if p.is_dir() and c.NAME.fullmatch(p.name):shutil.copytree(p,self.root/p.name)
        self.live=next(p.name for p in self.root.iterdir() if '-live-' in p.name)
        self.control=next(p.name for p in self.root.iterdir() if '-controls-' in p.name)
    def tearDown(self):self.tmp.cleanup()
    def test_actual_live(self):
        s=c.snapshot(self.root,self.live)
        self.assertEqual(s['counts'],dict(dispatches=4,registered=4,settled=1,open=3,other=0,model_calls=11,fallbacks=4))
        self.assertEqual(s['summary']['qualification'],'PASS')
        self.assertEqual(s['last_seq'],296)
        self.assertTrue(all(x['admitted'] is False and x['source']=='deterministic_fallback' for x in s['cases']))
        self.assertTrue(all(x['terminated_pid']!=x['replacement_pid'] and x['producer_pid'] for x in s['cases']))
        self.assertEqual(sum(e['event']=='model_response' for e in s['events']),11)
        self.assertEqual(sum(x['receipt']['status']=='present' for x in s['cases']),1)
    def test_actual_controls(self):
        s=c.snapshot(self.root,self.control)
        self.assertEqual(s['counts'],dict(dispatches=4,registered=4,settled=1,open=3,other=0,model_calls=0,fallbacks=3))
        self.assertEqual(s['summary']['native_settlement_attempts'],6)
        self.assertEqual(sum(t['status']=='OPEN_REJECTED' for x in s['cases'] for t in x['attempts']),2)
    def test_export_exact_bytes(self):
        for n in (self.live,self.control):
            p=self.root/n;before={f:c.sha((p/f).read_bytes()) for f in (*c.FILES,'SHA256SUMS')}
            with zipfile.ZipFile(io.BytesIO(c.export_bytes(self.root,n))) as z:
                self.assertEqual(set(z.namelist()),{n+'/'+f for f in before})
                for f,h in before.items():self.assertEqual(c.sha(z.read(n+'/'+f)),h)
            self.assertEqual(before,{f:c.sha((p/f).read_bytes()) for f in before})
    def test_tamper_blocks_export(self):
        p=self.root/self.live/'journal.jsonl';p.write_bytes(p.read_bytes()+b'\n')
        with self.assertRaisesRegex(ValueError,'manifest mismatch'):c.export_bytes(self.root,self.live)
    def test_live_commits_not_uncommitted(self):
        p=self.root/self.live; (p/'summary.json').unlink();(p/'SHA256SUMS').unlink()
        before=c.snapshot(self.root,self.live)['last_seq']
        with sqlite3.connect(p/'ledger.sqlite') as db:
            db.execute('PRAGMA journal_mode=WAL')
            db.execute('INSERT INTO events(data) VALUES (?)',(json.dumps({'event':'test_only_uncommitted'}),))
            self.assertEqual(c.snapshot(self.root,self.live)['last_seq'],before)
            db.commit();s=c.snapshot(self.root,self.live)
            self.assertEqual(s['last_seq'],before+1);self.assertIsNone(s['summary'])
        with self.assertRaises((ValueError,OSError)):c.export_bytes(self.root,self.live)
    def test_invalid_path(self):
        for x in ('../','..','C:\\Windows','foo','/tmp'): 
            with self.assertRaises(ValueError):c.snapshot(self.root,x)
    def test_http(self):
        server=ThreadingHTTPServer(('127.0.0.1',0),None);port=server.server_port;server.RequestHandlerClass=c.handler(self.root,port)
        t=threading.Thread(target=server.serve_forever,daemon=True);t.start();url=f'http://127.0.0.1:{port}'
        try:
            with urlopen(url+'/') as r:self.assertIn(b'Operational console',r.read());self.assertIn("frame-ancestors 'none'",r.headers['Content-Security-Policy'])
            with urlopen(url+'/api/trials') as r:self.assertEqual(len(json.load(r)['trials']),2)
            with urlopen(url+'/api/trial?name='+self.live) as r:self.assertEqual(json.load(r)['counts']['model_calls'],11)
            with urlopen(url+'/api/export?name='+self.live) as r:self.assertEqual(r.headers['Content-Type'],'application/zip');self.assertTrue(r.read().startswith(b'PK'))
            for req,code in [(Request(url+'/api/run',data=b'{}'),405),(Request(url+'/api/trials',headers={'Host':'foreign.invalid'}),403),(Request(url+'/api/trial?name=..'),409)]:
                with self.assertRaises(HTTPError) as cm:urlopen(req)
                self.assertEqual(cm.exception.code,code)
        finally:server.shutdown();server.server_close();t.join()
    def test_runtime_guard(self):
        with self.assertRaises(ValueError):c.run(self.root,'controls')

def extract(src,root):
    with zipfile.ZipFile(src) as z:
        for i in z.infolist():
            path=PurePosixPath(i.filename.replace('\\','/'))
            if path.is_absolute() or '..' in path.parts or any(':' in x for x in path.parts):raise ValueError('unsafe path')
            if len(path.parts)==2 and c.NAME.fullmatch(path.parts[0]) and path.parts[1] in (*c.FILES,'SHA256SUMS'):
                p=root.joinpath(*path.parts);p.parent.mkdir(exist_ok=True);p.write_bytes(z.read(i))
if __name__=='__main__':
    ap=argparse.ArgumentParser();ap.add_argument('fixture',type=Path);a=ap.parse_args()
    with tempfile.TemporaryDirectory() as tmp:
        FIXTURE=a.fixture
        if FIXTURE.is_file():
            FIXTURE=Path(tmp);extract(a.fixture,FIXTURE)
        unittest.main(argv=['test_console'],verbosity=2)
