"""Packaging adapter tests: mocked build/runner only, no QNX commands."""
import json, tempfile, unittest
from pathlib import Path
from unittest.mock import patch
import release as r

class Tests(unittest.TestCase):
    def setUp(self):
        self.tmp=tempfile.TemporaryDirectory(); self.root=Path(self.tmp.name)
        self.rt=self.root/'runtime';self.rt.mkdir(); self.pin=self.rt/'BUILD-PINS.json'
        self.patches=[patch.object(r,'RT',self.rt),patch.object(r,'PIN',self.pin)]
        for p in self.patches:p.start()
    def tearDown(self):
        for p in reversed(self.patches):p.stop()
        self.tmp.cleanup()
    def fake_build(self):
        def compiler(args,**kwargs): Path(args[-1]).write_bytes(('mock '+args[-1]).encode())
        with patch.object(r.shutil,'which',return_value='qcc'),patch.object(r.subprocess,'run',side_effect=compiler):r.build()
    def test_build_and_no_overwrite(self):
        self.fake_build();p=json.loads(self.pin.read_text());self.assertEqual(p['kind'],'new-local-qnx-build')
        self.assertTrue(all(r.sha(self.rt/f)==h for f,h in p['binary_sha256'].items()))
        with self.assertRaises(ValueError):r.build()
    def test_historical_mismatch(self):
        src=self.root/'other';src.mkdir()
        for f in r.c.PINS:(src/f).write_bytes(b'not historical')
        with self.assertRaises(ValueError):r.adopt(src)
        self.assertFalse(self.pin.exists())
    def test_mutated_binary_blocks(self):
        self.fake_build();(self.rt/next(iter(r.c.PINS))).write_bytes(b'mutated')
        with patch.object(r.subprocess,'call') as call:
            with self.assertRaises(ValueError):r.run('controls','lab')
            call.assert_not_called()
    def test_declined_authorization(self):
        self.fake_build()
        with patch.object(r.sys.stdin,'isatty',return_value=True),patch('builtins.input',return_value='NO'),patch.object(r.subprocess,'call') as call:
            self.assertEqual(r.run('controls','lab'),2);call.assert_not_called()
        self.assertFalse((self.rt/'DEMO02-launch.reservation').exists())
    def test_failed_runner_retains_reservation(self):
        self.fake_build()
        with patch.object(r.sys.stdin,'isatty',return_value=True),patch('builtins.input',return_value='START CONTROLS'),patch.object(r.subprocess,'call',return_value=2) as call:
            self.assertEqual(r.run('controls','lab'),2)
            self.assertIn('--host',call.call_args.args[0]);self.assertIn('lab',call.call_args.args[0])
            with self.assertRaises(FileExistsError):r.run('controls','lab')
            self.assertEqual(call.call_count,1)
    def test_success_checks_export(self):
        self.fake_build()
        def runner(args,**kw):
            out=Path(args[args.index('--output')+1]);out.mkdir();(out/'summary.json').write_text('{"qualification":"PASS"}');return 0
        with patch.object(r.sys.stdin,'isatty',return_value=True),patch('builtins.input',return_value='START LIVE'),patch.object(r.subprocess,'call',side_effect=runner),patch.object(r.c,'export_bytes',return_value=b'mock') as export:
            self.assertEqual(r.run('live','lab'),0);export.assert_called_once()
        self.assertFalse((self.rt/'DEMO02-launch.reservation').exists())
if __name__=='__main__':unittest.main(verbosity=2)
