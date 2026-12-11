"""Exercise release packaging without Docker, GitHub writes or product builds."""
from pathlib import Path
import json, os, shutil, subprocess, tarfile, tempfile, unittest

HERE = Path(__file__).resolve().parent
REV = "a" * 40
DIGEST = "example.invalid/block@sha256:" + "b" * 64

class ReleaseAssets(unittest.TestCase):
    def test_active_root_release_contains_tmpfiles(self):
        self.run_active_root()

    def test_active_root_release_refuses_an_archive_without_exec_bits(self):
        # An archive whose binaries lost their exec bits (as a tar made off the
        # Linux job does) stops the job before SHA256SUMS or any upload.
        self.run_active_root(fault='strip-exec')

    def test_active_root_release_stops_when_the_listing_fails(self):
        # Three valid rows and then a failed listing still stop the job.
        self.run_active_root(fault='list-fails')

    def run_active_root(self, fault=None):
        repo = HERE.parents[2]
        workflow = (repo / '.github/workflows/block-release.yml').read_text()
        step = workflow.split('      - name: Publish matching binary tarball\n', 1)[1]
        script = step.split('        run: |\n', 1)[1].split('\n      - name:', 1)[0]
        script = '\n'.join(line[10:] for line in script.splitlines())
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            tools = root / 'tools'; tools.mkdir()
            image = root / 'image'; image.mkdir()
            for name in ('blockmaster', 'blockvolume', 'sw-block'):
                (image / name).write_bytes(('#!/bin/sh\necho '+name+' release\n').encode())
                (image / name).chmod(0o755)
            real = shutil.which('tar')
            if fault == 'strip-exec':
                (tools / 'tar').write_text('#!/bin/sh\ncase "$*" in *-czf*) exec ' + real + ' --mode=a-x "$@";; esac\nexec ' + real + ' "$@"\n')
            elif fault == 'list-fails':
                (tools / 'tar').write_text('#!/bin/sh\ncase "$*" in *-tvzf*) ' + real + ' "$@"; exit 2;; esac\nexec ' + real + ' "$@"\n')
            (tools / 'docker').write_text('''#!/usr/bin/env python3
import os,pathlib,shutil,sys
a=sys.argv[1:]
if a[0]=='create': print('owned-container')
elif a[0]=='cp': shutil.copy2(pathlib.Path(os.environ['IMAGE'])/a[1].rsplit('/',1)[1],a[2])
''')
            (tools / 'gh').write_text('#!/bin/sh\necho "$@" >>"$GH_CALLS"\nexit 0\n')
            for tool in tools.iterdir(): tool.chmod(0o755)
            env = dict(os.environ, PATH=str(tools)+os.pathsep+os.environ['PATH'],
                       IMAGE=str(image), RUNNER_TEMP=str(root), BLOCK_IMAGE='example/block',
                       BLOCK_DIGEST='sha256:'+'b'*64, GITHUB_REF_NAME='seaweed-block/v1.1.2',
                       GITHUB_REPOSITORY='example/block', NOTES=str(root/'notes'),
                       GH_CALLS=str(root/'gh-calls'))
            result = subprocess.run(['bash', '-c', script], cwd=repo, env=env,
                                    capture_output=True, text=True, timeout=15)
            if fault:
                self.assertNotEqual(result.returncode, 0, result.stderr)
                if fault == 'strip-exec':
                    self.assertIn('refusing to publish: blockmaster', result.stderr)
                self.assertFalse((root/'block-release/SHA256SUMS').exists())
                self.assertFalse((root/'gh-calls').exists(), 'gh ran after a refused asset')
                return
            self.assertEqual(result.returncode, 0, result.stderr)
            self.assertTrue((root/'gh-calls').exists(), 'the control never reached gh')
            with tarfile.open(root/'block-release/sw-block-v1.1.2-linux-amd64.tar.gz') as tar:
                for member in tar.getmembers():
                    if member.name != 'sw-block.tmpfiles.conf':
                        self.assertEqual(member.mode & 0o111, 0o111, member.name)
                self.assertEqual(set(tar.getnames()), {'blockmaster', 'blockvolume', 'sw-block', 'sw-block.tmpfiles.conf'})
                self.assertEqual(tar.extractfile('sw-block.tmpfiles.conf').read(),
                                 (repo/'seaweed-block/deploy/systemd/sw-block.tmpfiles.conf').read_bytes())
            subprocess.run(['sha256sum', '--check', 'SHA256SUMS'], cwd=root/'block-release',
                           check=True, capture_output=True)

    def run_case(self, bad=None, mode="revision", existing=True, tag="v1.1.1",
                 docker_rm_rc=0, rm_rc=0, publish_rc=0):
        with tempfile.TemporaryDirectory() as tmp:
            root=Path(tmp); tools=root/"tools"; tools.mkdir(); image=root/"image"; image.mkdir()
            expected={}
            for name in ("blockmaster", "blockvolume", "sw-block"):
                revision=REV; modified="false"; suffix=""; status=0
                if bad == name:
                    if mode == "revision": revision="c"*40
                    elif mode == "dirty": modified="true"
                    elif mode == "unknown": revision="unknown"
                    elif mode == "lab": suffix=" LAB BUILD(example)"
                    elif mode == "provenance-failure": status=17
                    else: self.fail("invalid fixture mode")
                data=(f"#!/bin/sh\necho '{name} revision={revision} modified={modified}{suffix}'\nexit {status}\n").encode()
                (image/name).write_bytes(data); (image/name).chmod(0o755); expected[name]=data
            expected["sw-block.tmpfiles.conf"]=(HERE.parent.parent/"deploy"/"systemd"/"sw-block.tmpfiles.conf").read_bytes()
            log=root/"calls.jsonl"; state=root/"release.json"; state.write_text(json.dumps({"prerelease":"-" not in tag}))
            common="""#!/usr/bin/env python3
import json,os,pathlib,shutil,sys
args=sys.argv[1:]
with open(os.environ['CALLS'],'a') as f: f.write(json.dumps([pathlib.Path(sys.argv[0]).name,*args])+chr(10))
"""
            (tools/"docker").write_text(common+"""
if args[0]=='create': print('owned-container')
elif args[0]=='cp': shutil.copy2(pathlib.Path(os.environ['IMAGE'])/args[1].rsplit('/',1)[1],args[2])
elif args[0]=='rm': sys.exit(int(os.environ['DOCKER_RM_RC']))
""")
            (tools/"rm").write_text(common+"""
if os.environ['RM_RC']!='0': sys.exit(int(os.environ['RM_RC']))
shutil.rmtree(args[-1])
""")
            (tools/"gh").write_text(common+"""
if args[:2]==['release','view']: sys.exit(0 if os.environ['EXISTING']=='1' else 1)
if args[1] in ('edit','create'):
    flag=next((a for a in args if a.startswith('--prerelease')), '--prerelease=false')
    pathlib.Path(os.environ['STATE']).write_text(json.dumps({'prerelease':flag in ('--prerelease','--prerelease=true')}))
if args[1] in ('upload','create'): sys.exit(int(os.environ['PUBLISH_RC']))
""")
            for tool in tools.iterdir(): tool.chmod(0o755)
            out=root/"assets"
            env=dict(os.environ,PATH=str(tools)+os.pathsep+os.environ['PATH'],CALLS=str(log),IMAGE=str(image),
                     EXISTING=str(int(existing)),STATE=str(state),GITHUB_REPOSITORY='example/block',
                     DOCKER_RM_RC=str(docker_rm_rc),RM_RC=str(rm_rc),PUBLISH_RC=str(publish_rc))
            result=subprocess.run(['bash',str(HERE/'release-binary-assets.sh'),DIGEST,REV,tag,str(out)],
                                  env=env,capture_output=True,text=True,timeout=15)
            calls=[json.loads(line) for line in log.read_text().splitlines()] if log.exists() else []
            primary=(17 if mode=='provenance-failure' else 1) if bad else publish_rc
            self.assertEqual(result.returncode,primary or docker_rm_rc or rm_rc,result.stderr)
            if bad:
                self.assertFalse(any(c[0]=='gh' for c in calls),calls)
                self.assertFalse((out/'SHA256SUMS').exists())
            elif not publish_rc:
                archive=out/f'sw-block-{tag}-linux-amd64.tar.gz'
                with tarfile.open(archive) as tar:
                    self.assertEqual(set(tar.getnames()),set(expected))
                    for name,data in expected.items(): self.assertEqual(tar.extractfile(name).read(),data)
                subprocess.run(['sha256sum','--check','SHA256SUMS'],cwd=out,check=True,capture_output=True)
                command='upload' if existing else 'create'
                self.assertTrue(any(c[:3]==['gh','release',command] for c in calls),calls)
                self.assertEqual(json.loads(state.read_text())['prerelease'],'-' in tag)
            self.assertEqual(calls[0],['docker','pull',DIGEST])
            self.assertIn(['docker','create',DIGEST],calls)
            self.assertEqual(calls[-2],['docker','rm','owned-container'])
            self.assertEqual(calls[-1][:4],['rm','-rf','--',calls[-1][-1]])
            if not rm_rc: self.assertFalse(Path(calls[-1][-1]).exists())

    def test_release_kind_on_create_and_existing(self):
        for existing in (False,True):
            for tag in ('v1.1.1','v1.1.1-rc1'):
                with self.subTest(existing=existing,tag=tag): self.run_case(existing=existing,tag=tag)

    def test_every_binary_refuses_invalid_provenance(self):
        for name in ('blockmaster','blockvolume','sw-block'):
            for mode in ('revision','dirty','unknown','lab','provenance-failure'):
                with self.subTest(binary=name,mode=mode): self.run_case(bad=name,mode=mode)

    def test_cleanup_preserves_primary_error_and_tries_both(self):
        self.run_case(publish_rc=37,docker_rm_rc=41,rm_rc=43)
        self.run_case(bad='blockmaster',mode='provenance-failure',docker_rm_rc=41,rm_rc=43)
        self.run_case(docker_rm_rc=41)
        self.run_case(rm_rc=43)

if __name__=='__main__': unittest.main()
