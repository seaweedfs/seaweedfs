# Stage 0 driver: the hypervisor and its device, without the product. Runs as root (in the kit's Lima guest on a
# Mac, on the host on Linux). Official Firecracker v1.15.1, its CI kernel 6.1.155 and ubuntu-24.04 root file system;
# the device is the kernel's NVMe target over a file (TCP 127.0.0.1:4430). Usage: python3 -u s0drv.py ROW
# (ROW: l03 l04 l05 l06 l07 l08). The demonstration imports it for its helpers only.
import os, sys, json, time, stat, socket, subprocess, http.client, hashlib, re, signal
D = '/srv/vm/opt/s0'; V = '/srv/vm/s0'; FC = D + '/fc151'; CFS = '/sys/kernel/config/nvmet'
MAIN = 'nqn.2026-12.lab.local:s0main'; PORT = '4430'; LINK = V + '/data.link'
T0 = time.time()
def log(*a): print('%9.3f %s %s' % (time.time() - T0, time.strftime('%H:%M:%SZ', time.gmtime()), ' '.join(str(x) for x in a)), flush=True)
def sh(cmd, check=False):
    p = subprocess.run(cmd, shell=True, capture_output=True, text=True)
    log('SH', cmd, '-> exit', p.returncode, (p.stdout + p.stderr).strip()[:400])
    if check and p.returncode: raise SystemExit('FAILED: ' + cmd)
    return p
class UC(http.client.HTTPConnection):
    def __init__(s, p): super().__init__('localhost', timeout=60); s.p = p
    def connect(s): s.sock = socket.socket(socket.AF_UNIX); s.sock.settimeout(60); s.sock.connect(s.p)
def sha(path, n=None):
    h = hashlib.sha256()
    with open(path, 'rb') as f:
        while True:
            b = f.read(1 << 20)
            if not b: break
            h.update(b)
    return h.hexdigest()
# ---- the stand-in device (nvmet over files) ----
def nvmet_port():
    sh('modprobe nvmet; modprobe nvmet-tcp; modprobe nvme-tcp')
    p = CFS + '/ports/1'
    if not os.path.isdir(p):
        os.mkdir(p)
        for k, v in (('addr_trtype', 'tcp'), ('addr_adrfam', 'ipv4'), ('addr_traddr', '127.0.0.1'), ('addr_trsvcid', PORT)):
            open(p + '/' + k, 'w').write(v)
def nvmet_subsys(nqn, img, size):
    if not os.path.exists(img):
        with open(img, 'wb') as f: f.truncate(size)
    s = CFS + '/subsystems/' + nqn
    if not os.path.isdir(s):
        os.mkdir(s); open(s + '/attr_allow_any_host', 'w').write('1')
        os.mkdir(s + '/namespaces/1'); open(s + '/namespaces/1/device_path', 'w').write(img); open(s + '/namespaces/1/enable', 'w').write('1')
        os.symlink(s, CFS + '/ports/1/subsystems/' + nqn)
    log('NVMET', nqn, 'over', img, os.path.getsize(img))
def node_of(nqn):
    for n in sorted(os.listdir('/sys/block')):
        if n.startswith('nvme') and 'c' not in n[4:]:
            try:
                if open('/sys/block/%s/device/subsysnqn' % n).read().strip() == nqn: return n
            except OSError: pass
def majmin(path): st = os.stat(path); return '%d:%d' % (os.major(st.st_rdev), os.minor(st.st_rdev))
def connect(nqn):
    sh('nvme connect -t tcp -a 127.0.0.1 -s %s -n %s' % (PORT, nqn), True)
    for _ in range(200):
        n = node_of(nqn)
        if n and os.path.exists('/dev/' + n): return n
        time.sleep(0.02)
    raise SystemExit('no node for ' + nqn)
def disconnect(nqn):
    sh('nvme disconnect -n ' + nqn, True)
    for _ in range(200):
        if not node_of(nqn): return
        time.sleep(0.02)
    raise SystemExit('still connected ' + nqn)
def fsync_node(n): fd = os.open('/dev/' + n, os.O_RDONLY); os.fsync(fd); os.close(fd); log('fsync /dev/' + n, 'done')
def relink(target):
    tmp = LINK + '.new'
    if os.path.lexists(tmp): os.unlink(tmp)
    os.symlink(target, tmp); os.rename(tmp, LINK); log('RENAME (one rename)', LINK, '->', os.readlink(LINK))
# ---- one Firecracker process ----
class VM:
    def __init__(s, tag, cfg=None):
        s.tag = tag; s.sock = '%s/%s.sock' % (V, tag); s.fifo = '%s/%s.in' % (V, tag); s.con = '%s/%s-console.txt' % (V, tag)
        for p in (s.sock, s.fifo):
            if os.path.exists(p): os.unlink(p)
        args = [FC, '--api-sock', s.sock]
        if cfg is not None:
            json.dump(cfg, open('%s/%s.json' % (V, tag), 'w'), indent=1); args += ['--config-file', '%s/%s.json' % (V, tag)]
        os.mkfifo(s.fifo); fin = os.open(s.fifo, os.O_RDWR); s.out = open(s.con, 'w')
        s.t = time.time(); s.p = subprocess.Popen(args, stdin=fin, stdout=s.out, stderr=subprocess.STDOUT); s.w = os.open(s.fifo, os.O_WRONLY)
        for _ in range(500):
            if os.path.exists(s.sock): break
            time.sleep(0.01)
        s.mark = 0; log('START', tag, 'pid', s.p.pid, ' '.join(args))
    def text(s): return open(s.con, errors='replace').read().replace('\r', '')
    def wait(s, pat, tmo=90):
        end = time.time() + tmo
        while time.time() < end:
            t = s.text(); i = t.find(pat, s.mark)
            if i >= 0: s.mark = i + len(pat); return time.time()
            if s.p.poll() is not None: raise SystemExit('%s: process ended (%s) before %r' % (s.tag, s.p.returncode, pat))
            time.sleep(0.005)
        raise SystemExit('%s: TIMEOUT waiting for %r' % (s.tag, pat))
    def run(s, cmd, marker, tmo=120):
        os.write(s.w, (cmd + '; echo ' + marker + '\n').encode()); t = s.wait(marker + '\n', tmo)
        log('GUEST', s.tag, cmd[:160], '->', marker); return t
    def out_between(s, a, b):
        m = re.search(re.escape(a) + r'\n(.*?)' + re.escape(b), s.text(), re.S); return m.group(1) if m else ''
    def api(s, method, path, body=None):
        c = UC(s.sock); c.request(method, path, json.dumps(body) if body is not None else None, {'Content-Type': 'application/json'})
        r = c.getresponse(); d = r.read().decode()
        log('API', s.tag, method, path, json.dumps(body) if body is not None else '', '->', r.status, d); return r.status, d
    def blk_fds(s):
        res = []
        for fd in os.listdir('/proc/%d/fd' % s.p.pid):
            l = '/proc/%d/fd/%s' % (s.p.pid, fd)
            try:
                st = os.stat(l)
                tgt = os.readlink(l)
                if stat.S_ISBLK(st.st_mode): res.append((fd, tgt, '%d:%d' % (os.major(st.st_rdev), os.minor(st.st_rdev))))
                elif tgt.startswith(V) or tgt.startswith(D): res.append((fd, tgt, 'file'))
            except OSError: pass
        return res
    def drive_cache(s):
        st, d = s.api('GET', '/vm/config')
        try: return {x['drive_id']: x.get('cache_type') for x in json.loads(d)['drives']}
        except Exception as e: return 'unreadable: %s' % e
    def end(s, tmo=60):
        try: s.p.wait(tmo)
        except subprocess.TimeoutExpired: log('KILL', s.tag, 'pid', s.p.pid, 'after', tmo, 's'); s.p.kill(); s.p.wait()
        log('END', s.tag, 'returncode', s.p.returncode)
def cfg(data_path, cache=None, mem=512):
    d = {"drive_id": "data", "path_on_host": data_path, "is_root_device": False, "is_read_only": False}
    if cache: d["cache_type"] = cache
    return {"boot-source": {"kernel_image_path": D + "/vmlinux", "boot_args": "console=ttyS0 reboot=k panic=1 init=/opt/s0init.sh"},
            "drives": [{"drive_id": "rootfs", "path_on_host": D + "/rootfs-s0.ext4", "is_root_device": True, "is_read_only": True}, d],
            "machine-config": {"vcpu_count": 2, "mem_size_mib": mem}}
def hashes_from(text):
    return sorted([l for l in text.splitlines() if re.match(r'^[0-9a-f]{64}  \S+$', l)], key=lambda l: l.split()[1])
def host_read(nqn, expected, label):
    """Fresh connection, read-only mount, hashes of every file; compare with the guest's list."""
    n = node_of(nqn)
    if n: fsync_node(n); disconnect(nqn)
    n = connect(nqn); os.makedirs(V + '/ro', exist_ok=True)
    sh('mount -o ro,noload /dev/%s %s/ro' % (n, V), True)
    got = sorted([l for l in sh('cd %s/ro && sha256sum $(ls | grep -v lost+found)' % V).stdout.splitlines() if l], key=lambda l: l.split()[1])
    sh('umount %s/ro' % V, True)
    exp = sorted(expected, key=lambda l: l.split()[1])
    ok = got == exp
    log('HOST READ', label, 'node', n, majmin('/dev/' + n), 'files', len(got), 'guest listed', len(exp), 'EQUAL' if ok else 'DIFFER')
    if not ok:
        g, e = set(got), set(exp); log('only host:', sorted(g - e)[:5], 'only guest:', sorted(e - g)[:5])
    return ok, n
# ---- rows ----
def l03():
    for cache in (None, 'Writeback'):
        tag = 'l03-' + (cache or 'unset'); img = '%s/%s.img' % (V, tag)
        if os.path.exists(img): os.unlink(img)
        with open(img, 'wb') as f: f.truncate(256 << 20)
        vm = VM(tag, cfg(img, cache)); vm.wait('S0 READY')
        log('L0-3', tag, 'hypervisor config cache_type:', vm.drive_cache())
        vm.run('echo WC=$(cat /sys/block/vdb/queue/write_cache) FUA=$(cat /sys/block/vdb/queue/fua)', 'WC-DONE')
        log('L0-3', tag, 'guest sees:', re.findall(r'WC=.*', vm.text())[-1])
        vm.run('mkfs.ext4 -q -F /dev/vdb && mount /dev/vdb /run/d', 'PREP-DONE')
        fds = vm.blk_fds(); log('fds', fds)
        dfd = [fd for fd, t, _ in fds if t == img]
        tids = os.listdir('/proc/%d/task' % vm.p.pid); tr = '%s/%s-strace.txt' % (V, tag)
        st = subprocess.Popen(['strace', '-tt', '-f', '-e', 'trace=fsync,fdatasync,sync_file_range,syncfs,write,pwrite64,writev,pwritev,pwritev2,lseek', '-o', tr] + sum([['-p', t] for t in tids], []), stderr=subprocess.DEVNULL)
        time.sleep(1.5)
        vm.run('dd if=/dev/urandom of=/run/d/a bs=4096 count=256 status=none; sync', 'SYNC-DONE')
        time.sleep(1.0); st.send_signal(signal.SIGINT); st.wait()
        lines = open(tr).read().splitlines()
        fs = [l for l in lines if re.search(r'\b(fsync|fdatasync|sync_file_range|syncfs)\(', l)]
        on = [l for l in fs if any(re.search(r'\(%s[,)]' % fd, l) for fd in dfd)]
        wr = [l for l in lines if re.search(r'\b(p?write|p?writev2?|pwrite64)\(', l) and any(re.search(r'\(%s,' % fd, l) for fd in dfd)]
        log('L0-3 RESULT', tag, 'drive fd', dfd, 'writes on it', len(wr), 'flush calls (any fd)', len(fs), 'flush calls on the drive fd', len(on))
        for l in on[:5]: log('  ', l)
        vm.run('umount /run/d', 'UMOUNT-DONE'); os.write(vm.w, b'reboot -f\n'); vm.end()
def l04():
    nvmet_port(); nvmet_subsys(MAIN, V + '/main.img', 1 << 30)
    if node_of(MAIN): disconnect(MAIN)
    n = connect(MAIN); log('L0-4 node', n, majmin('/dev/' + n), 'size', open('/sys/block/%s/size' % n).read().strip(), 'x512',
                          'write_cache', open('/sys/block/%s/queue/write_cache' % n).read().strip())
    if os.path.lexists(LINK): os.unlink(LINK)
    os.symlink('/dev/' + n, LINK); log('LINK', LINK, '->', os.readlink(LINK))
    vm = VM('l04', cfg(LINK, 'Writeback')); vm.wait('S0 READY')
    log('L0-4 cache', vm.drive_cache(), 'fds', vm.blk_fds())
    vm.run('mkfs.ext4 -q -F /dev/vdb && mount /dev/vdb /run/d && i=1 && while [ $i -le 100 ]; do dd if=/dev/urandom of=/run/d/f$i bs=65536 count=1 conv=fsync status=none; i=$((i+1)); done; sync', 'W-DONE')
    vm.run('echo H-BEGIN; (cd /run/d && sha256sum f*); echo H-END', 'H-DONE')
    exp = hashes_from(vm.out_between('H-BEGIN', 'H-END')); json.dump(exp, open(V + '/expected.json', 'w'))
    vm.run('umount /run/d', 'UMOUNT-DONE'); os.write(vm.w, b'reboot -f\n'); vm.end()
    ok, _ = host_read(MAIN, exp, 'L0-4'); log('L0-4 RESULT', 'PASS' if ok else 'RED', len(exp), 'files')
def sleep_wake(r, mode='way1'):
    """One round. mode: way1 (L0-5), l06 (host changes one file's block between disconnect and connect),
       way2 (L0-7: stand-in file at load, drive update before resume), nofreeze (L0-8)."""
    exp = json.load(open(V + '/expected.json')); tag = 'r%d-%s' % (r, mode)
    old = node_of(MAIN) or connect(MAIN)
    if os.readlink(LINK) != '/dev/' + old: relink('/dev/' + old)
    old_mm = majmin('/dev/' + old); log('ROUND', tag, 'old node', old, old_mm)
    a = VM(tag + 'a', cfg(LINK, 'Writeback')); a.wait('S0 READY')
    log(tag, 'cache before:', a.drive_cache())
    a.run('mount /dev/vdb /run/d && ls /run/d | grep -vc lost+found', 'MOUNTED')
    blk = None
    if mode == 'l06':
        a.run('echo FF-BEGIN; filefrag -v /run/d/f1 | sed -n 4p; echo FF-END', 'FF-DONE')
        a.run('echo P-BEGIN; sha256sum /run/d/f1; grep -E "^(Cached|Buffers)" /proc/meminfo; echo P-END', 'PREREAD')
        log('L0-6 guest read f1 before the freeze (into its page cache):', a.out_between('P-BEGIN', 'P-END').strip().replace(chr(10), ' | '))
        m = re.search(r'^\s*0:\s+0\.\.\s*\d+:\s+(\d+)\.\.', a.out_between('FF-BEGIN', 'FF-END'), re.M)
        blk = int(m.group(1)); log('L0-6 f1 first block (4 KiB units):', blk)
    if mode == 'nofreeze':
        a.run('(i=0; while :; do dd if=/dev/urandom of=/run/d/w$i bs=65536 count=1 status=none; i=$((i+1)); done) >/dev/null 2>&1 & sleep 2', 'WRITER-ON')
    else:
        a.run('sync; fsfreeze -f /run/d', 'FROZEN')
    a.api('PATCH', '/vm', {'state': 'Paused'})
    a.api('PUT', '/snapshot/create', {'snapshot_type': 'Full', 'snapshot_path': V + '/snap.vmstate', 'mem_file_path': V + '/snap.mem'})
    log(tag, 'SNAP mem', os.path.getsize(V + '/snap.mem'), sha(V + '/snap.mem'), 'vmstate', sha(V + '/snap.vmstate'))
    a.p.kill(); a.p.wait(); log(tag, 'process A ended', a.p.returncode)
    fsync_node(old); disconnect(MAIN)
    if mode == 'l06':
        mk = ('L06-HOST-CHANGED-R%d-' % r).encode(); pat = (mk * (4096 // len(mk) + 1))[:4096]
        fd = os.open(V + '/main.img', os.O_RDWR); os.pwrite(fd, pat, blk * 4096); os.fsync(fd); os.close(fd)
        log('L0-6 host wrote 4096 bytes at block', blk, 'of main.img (offset %d), fsync' % (blk * 4096))
    for k in range(1, 9):   # holders take free minors until one holds the old node's major:minor
        hold = 'nqn.2026-12.lab.local:hold%d-%s-%d' % (r, mode, k); nvmet_subsys(hold, '%s/hold%d-%s-%d.img' % (V, r, mode, k), 16 << 20)
        hn = connect(hold); hmm = majmin('/dev/' + hn); log(tag, 'holder', k, hn, hmm)
        if hmm == old_mm: break
    new = connect(MAIN); new_mm = majmin('/dev/' + new)
    log(tag, 'NEW node', new, new_mm, 'old', old, old_mm, 'name changed', new != old, 'major:minor changed', new_mm != old_mm)
    if new_mm == old_mm: raise SystemExit('the next node did not differ')
    if mode == 'way2':
        stand = V + '/standin.img'
        with open(stand, 'wb') as f: f.truncate(1 << 30)
        relink(stand)
    else:
        relink('/dev/' + new)
    b = VM(tag + 'b'); t_load = time.time()
    st, d = b.api('PUT', '/snapshot/load', {'snapshot_path': V + '/snap.vmstate', 'mem_backend': {'backend_type': 'File', 'backend_path': V + '/snap.mem'}, 'resume_vm': False})
    log(tag, 'load answered %.3f s' % (time.time() - t_load))
    if st // 100 != 2: log(tag, 'LOAD REFUSED'); b.p.kill(); b.end(); return 'LOAD REFUSED'
    fds = b.blk_fds(); log(tag, 'process B fds after load:', fds)
    if mode == 'way2':
        st2, d2 = b.api('PATCH', '/drives/data', {'drive_id': 'data', 'path_on_host': '/dev/' + new})
        log('L0-7 drive update answer', st2, d2); fds = b.blk_fds(); log(tag, 'process B fds after the update:', fds)
    ok = any(mm == new_mm for _, _, mm in fds) and not any(mm == old_mm for _, _, mm in fds)
    log(tag, 'PROC CHECK: open file for the drive is the NEW node %s: %s' % (new_mm, 'YES' if ok else 'NO'))
    log(tag, 'cache after load:', b.drive_cache())
    if not ok and mode != 'way2':
        log(tag, 'RED: not resumed'); b.p.kill(); b.end(); return 'RED'
    b.api('PATCH', '/vm', {'state': 'Resumed'})
    try:
        t_io = b.run('dd if=/dev/vdb of=/dev/null bs=4096 count=1 iflag=direct status=none && echo FIRSTIO-OK', 'FIRSTIO', 60)
        log(tag, 'MEASURED load to first completed guest I/O %.3f s (includes the resume call and the command line)' % (t_io - t_load))
    except SystemExit as e:
        log(tag, 'NO GUEST I/O:', e); b.p.kill(); b.end(); return 'NO IO'
    if mode == 'l06':
        b.run('echo C-BEGIN; sha256sum /run/d/f1; echo C-END', 'CACHED-READ')
        cached = re.findall(r'^([0-9a-f]{64})', b.out_between('C-BEGIN', 'C-END'), re.M)
    if mode == 'nofreeze':
        b.run('kill %1 2>/dev/null; kill $(jobs -p) 2>/dev/null; sleep 1; ls /run/d | wc -l; dmesg | tail -5', 'WRITER-OFF')
    else:
        b.run('fsfreeze -u /run/d', 'THAWED')
    b.run('echo K-BEGIN; dmesg | tail -4; echo WC=$(cat /sys/block/vdb/queue/write_cache); echo K-END', 'KLOG')
    b.run('sync; echo 3 > /proc/sys/vm/drop_caches; echo R-BEGIN; (cd /run/d && sha256sum $(ls | grep -v lost+found | grep -v "^w")); echo R-END', 'READ-DONE', 300)
    after = hashes_from(b.out_between('R-BEGIN', 'R-END'))
    if mode == 'l06':
        orig = [l.split()[0] for l in exp if l.endswith('  f1')][0]
        dev = [l.split()[0] for l in after if l.endswith('  f1')]
        log('L0-6 RESULT f1: before the change', orig, '| read from page cache after resume', cached, '| read from the device after drop_caches', dev,
            '| = original' if dev and dev[0] == orig else '| != original (the host change is seen)')
        after = [l for l in after if not l.endswith('  f1')]; exp = [l for l in exp if not l.endswith('  f1')]
    same = all(l in after for l in exp)
    log(tag, 'guest read after wake: %d files, all earlier files equal: %s' % (len(after), same))
    b.run('i=1; while [ $i -le 10 ]; do dd if=/dev/urandom of=/run/d/%s_$i bs=65536 count=1 conv=fsync status=none; i=$((i+1)); done; sync' % tag.replace('-', '_'), 'NEW-WRITTEN')
    b.run('echo H-BEGIN; (cd /run/d && sha256sum $(ls | grep -v lost+found | grep -v "^w")); echo H-END', 'H-DONE')
    exp2 = hashes_from(b.out_between('H-BEGIN', 'H-END'))
    if mode == 'nofreeze':
        b.run('rm -f /run/d/w*; sync', 'W-REMOVED')
    b.run('umount /run/d', 'UMOUNT-DONE'); os.write(b.w, b'reboot -f\n'); b.end()
    hok, _ = host_read(MAIN, exp2, tag)
    json.dump(exp2, open(V + '/expected.json', 'w'))
    res = 'PASS' if (ok and same and hok) else 'RED'
    log('ROUND RESULT', tag, res, '(proc check %s, read-back %s, host read %s)' % (ok, same, hok)); return res
def l05():
    for r in range(1, 6):
        res = sleep_wake(r, 'way1')
        if res != 'PASS': log('L0-5 stops at round', r, res); return
def fsck_cold():
    n = node_of(MAIN) or connect(MAIN)
    if os.readlink(LINK) != '/dev/' + n: relink('/dev/' + n)
    vm = VM('l08-cold', cfg(LINK, 'Writeback')); vm.wait('S0 READY')
    vm.run('echo FSCK-BEGIN; e2fsck -fn /dev/vdb; echo FSCK-EXIT=$?; echo FSCK-END', 'FSCK-DONE', 300)
    log('L0-8 cold boot fsck:', vm.out_between('FSCK-BEGIN', 'FSCK-END').strip()[-600:])
    os.write(vm.w, b'reboot -f\n'); vm.end()
if __name__ == '__main__':
    os.makedirs(V, exist_ok=True); row = sys.argv[1]
    if row == 'l03': l03()
    elif row == 'l04': l04()
    elif row == 'l05': l05()
    elif row == 'l06': log('L0-6 RESULT', sleep_wake(6, 'l06'))
    elif row == 'l06b': log('L0-6 RESULT', sleep_wake(9, 'l06'))
    elif row == 'l07': log('L0-7 RESULT', sleep_wake(7, 'way2'))
    elif row == 'l08': log('L0-8 RESULT', sleep_wake(8, 'nofreeze')); fsck_cold()
