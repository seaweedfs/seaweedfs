# Named-volume driver: a microVM on a Block 1.2 named volume, its rows V1 to V7 and their controls. Runs as root
# (in the kit's Lima guest on a Mac, on the host on Linux). Usage: python3 -u s2drv.py ROW [SUFFIX]. The
# demonstration imports it for its helpers: the store, the volume process, the host path, the hypervisor, the order
# gate, the memory image, the file-set checks.
# How it judges:
#  - decisions come from the vmpair package (pair.go, clone.go, readers.go) through decide/main.go; every product
#    output is passed RAW and decoded by the package's readers; a Read flag is set only on success. Way C's
#    expectation comes from the claiming process's log.
#  - order: a GATE read from the system just before the stop or detach: the hypervisor's pid gone, the node gone,
#    no controller for the name, no process holding the old device, and a NEW kernel "Removing ctrl" line for the
#    name since the fsync. Refused: nothing is stopped or detached; the row ends NOT GONE ON.
#  - every hash list is printed whole into the driver log; the seal in a detach's answer must equal the record read;
#    an old root counts as refused only with exit 78 and opening_refused; every set check needs the expected count
#    and a non-empty list; every hypervisor API answer must be 2xx, else the row stops NOT JUDGED.
#  - every start between a label and guest access runs with --chunk-snapshot-schedule off; the record's generation
#    and snapshots are printed at the label and at both decisions.
#  - the driver's own sha256 is logged first in every run.
import os, sys, json, time, re, signal, subprocess, urllib.request, urllib.error, hashlib
sys.path.insert(0, '/srv/vm/s0'); import s0drv as S
V = S.V = '/srv/vm/s1'; os.makedirs(V, exist_ok=True)
FILER = '127.0.0.1:18888'; CPATH = '/swblock/chunks'; SW = '/srv/sw'
log, sh, VM, majmin = S.log, S.sh, S.VM, S.majmin
S.VM.out_between = lambda s, a, b: (re.findall(re.escape(a) + r'\n(.*?)' + re.escape(b), s.text(), re.S) or [None])[-1]
DECIDE = '/srv/vm/opt/decide/decide.cli'
MUT = '/srv/vm/opt/decide-mut/%s/decide.cli'
SUF = sys.argv[2] if len(sys.argv) > 2 else ''
ROWPORT = {'v1': 4441, 'v2': 4442, 'v3': 4443, 'v4': 4444, 'v5': 4445, 'v7': 4447, 'v7c': 4448, 'v7m': 4463, 'v7o': 4471, 'v7oc': 4472,
           'v7n': 4473, 'ca': 4464, 'cb': 4465, 'v6p': 4474, 'v6s': 4462, 'v6y': 4469, 'v6t': 4460, 'v6o': 4449}
N_SET = 50
class NotJudged(Exception): pass
log('DRIVER sha256', hashlib.sha256(open(__file__, 'rb').read()).hexdigest(), 'row', sys.argv[1:])

# ---- the store and the volume ----
def store_up():
    if 'weed filer' in sh('pgrep -a weed').stdout: return
    sh('cd %s && (nohup weed master -ip=127.0.0.1 -port=9333 -mdir=m -volumeSizeLimitMB=256 -defaultReplication=000 > log/master.log 2>&1 &) && sleep 3 && '
       '(nohup weed volume -ip=127.0.0.1 -port=8080 -dir=v -master=127.0.0.1:9333 -max=32 > log/volume.log 2>&1 &) && sleep 3 && '
       '(nohup weed filer -ip=127.0.0.1 -port=8888 -master=127.0.0.1:9333 -defaultStoreDir=f > log/filer.log 2>&1 &) && sleep 5' % SW)
def show_raw(name):
    p = sh('sw-block ops chunk named-restore-show --name %s --chunk-filer %s --chunk-path %s' % (name, FILER, CPATH))
    ls = p.stdout.strip().splitlines(); return ls[-1] if (p.returncode == 0 and ls) else ''
def show(name):
    try: return json.loads(show_raw(name))
    except Exception: return None
STARTED = []
import atexit
@atexit.register
def _leftovers():
    for p in STARTED:
        if p.poll() is None:
            log('LEFTOVER volume pid', p.pid, 'SIGTERM'); p.send_signal(signal.SIGTERM)
            try: p.wait(30)
            except Exception: pass
class Vol:
    def __init__(s, name):
        s.name = name + SUF; s.port = ROWPORT[name]; s.nqn = 'nqn.2026-12.lab.local:%s-%d' % (s.name, os.getpid())
        s.status_addr = '127.0.0.1:%d' % (s.port + 1000); s.p = None; s.token = None; s.size = (1 << 30, 4096)
    def create(s, size=1 << 30):
        p = sh('sw-block ops chunk named-create --chunk-filer %s --chunk-path %s --name %s --size-bytes %d' % (FILER, CPATH, s.name, size))
        a = json.loads(p.stdout.strip().splitlines()[-1]); s.id = a['id']; s.size = (a.get('size_bytes', size), a.get('block_size', 4096))
        log('CREATED', s.name, json.dumps(a)); return a
    def start(s, at, root, replica='r1', restore=None, sched_off=False):
        os.makedirs(root, exist_ok=True); s.root = root
        s.logf = '%s/%s-%s-%d.log' % (V, s.name, time.strftime('%H%M%S'), len(STARTED))
        how = ['--at', at] if not restore else ['--restore', restore[0], '--restore-from', restore[1], '--restore-fenced', 'off']
        args = ['blockvolume', '--named-volume', s.name] + how + ['--server-id', 's1', '--replica-id', replica,
                '--data-addr', '127.0.0.1:%d' % (s.port + 2000), '--ctrl-addr', '127.0.0.1:%d' % (s.port + 3000), '--status-addr', s.status_addr,
                '--durable-root', root, '--durable-impl', 'walstore-chunk', '--chunk-filer', FILER, '--chunk-path', CPATH,
                '--chunk-collection', 'swblock', '--chunk-control-endpoint', '--nvme-listen', '127.0.0.1:%d' % s.port, '--nvme-subsysnqn', s.nqn]
        if sched_off: args += ['--chunk-snapshot-schedule', 'off']
        s.t_start = time.time(); s.p = subprocess.Popen(args, stdout=open(s.logf, 'w'), stderr=subprocess.STDOUT); STARTED.append(s.p)
        log('VOLUME START', s.name, 'pid', s.p.pid, 'schedule off' if sched_off else 'schedule default', ' '.join(args))
        end = time.time() + 90
        while time.time() < end:
            t = open(s.logf, errors='replace').read()
            if '"phase":"nvme-listening"' in t:
                m = re.search(r'incarnation (\S+,\d+)', t); s.token = m.group(1) if m else None
                log('VOLUME SERVING', s.name, 'after %.2f s, incarnation' % (time.time() - s.t_start), s.token); return True
            if s.p.poll() is not None:
                log('VOLUME ENDED before serving, exit', s.p.returncode, t[-1500:]); return False
            time.sleep(0.05)
        log('VOLUME not serving in 90 s'); return False
    def head_writes(s):
        return [l.strip() for l in open(s.logf, errors='replace') if 'head_write=' in l]
    def stop(s):
        s.p.send_signal(signal.SIGTERM); t = time.time(); rc = s.p.wait(60)
        tail = open(s.logf, errors='replace').read()[-600:]
        reason = re.findall(r'(stop_covered|named_detached|stop_not_committed|stop_outcome_unknown|durability_unknown)', tail)
        log('VOLUME POLITE STOP', s.name, 'SIGTERM -> exit', rc, 'in %.2f s' % (time.time() - t), 'reason', reason); return rc, reason
    def detach(s):
        p = sh('sw-block ops chunk detach --volume %s --status-addr %s --at %s --timeout 120s' % (s.name, s.status_addr, s.token))
        try: a = json.loads(p.stdout.strip().splitlines()[-1])
        except Exception: a = {}
        try: rc = s.p.wait(30)
        except subprocess.TimeoutExpired: rc = None
        log('VOLUME DETACH', s.name, 'exit', p.returncode, 'answer', json.dumps(a), 'process exit', rc); return p.returncode, a, rc
    def cut(s, token=None):
        p = sh('sw-block ops chunk cut --volume %s --status-addr %s --at %s --timeout 120s' % (s.name, s.status_addr, token or s.token)); return p
    def status_raw(s):
        try: return urllib.request.urlopen('http://%s/status/durable?volume=%s' % (s.status_addr, s.name), timeout=10).read().decode()
        except Exception as e: log('STATUS unreadable', e); return ''
    def status(s):
        try: d = json.loads(s.status_raw()); vs = d.get('Volumes') or []; return vs[0] if len(vs) == 1 else None
        except Exception: return None
def cur_at(name):
    r = show(name); a = '%s,%s' % (r.get('id'), r.get('gen')); log('START BY NAME at the record as read', a, 'state', r.get('state')); return a
# ---- the host path ----
def controllers(nqn):
    """None when the listing itself failed (HostRead false)"""
    try: names = sorted(os.listdir('/sys/class/nvme'))
    except OSError: return None
    out = []
    for c in names:
        try:
            if open('/sys/class/nvme/%s/subsysnqn' % c).read().strip() == nqn: out.append(c)
        except OSError: pass
    return out
CONN_AT = {}; GONE = set()
def kdisc_count(nqn):
    return len([l for l in sh('dmesg').stdout.splitlines() if 'Removing ctrl' in l and nqn in l])
def connect(vol):
    before = set(controllers(vol.nqn) or []); t = time.time()
    S.sh('nvme connect -t tcp -a 127.0.0.1 -s %d -n %s' % (vol.port, vol.nqn), True)
    for c in set(controllers(vol.nqn) or []) - before: CONN_AT[c] = t; GONE.discard(c)
    for _ in range(300):
        n = S.node_of(vol.nqn)
        if n and os.path.exists('/dev/' + n):
            log('CONNECT', vol.nqn, 'controllers', controllers(vol.nqn), 'node', n, majmin('/dev/' + n)); return n
        time.sleep(0.02)
    raise SystemExit('no node for ' + vol.nqn)
def disconnect(vol):
    was = controllers(vol.nqn) or []
    S.sh('nvme disconnect -n ' + vol.nqn, True)
    for _ in range(300):
        if not S.node_of(vol.nqn) and not controllers(vol.nqn):
            GONE.update(was); [CONN_AT.pop(c, None) for c in was]; log('DISCONNECTED', vol.nqn, 'controllers', was, 'gone, node gone'); return
        time.sleep(0.02)
    raise SystemExit('still connected ' + vol.nqn)
HOLD = [0]
def pin_minor(old_mm):
    S.nvmet_port()
    for k in range(8):
        HOLD[0] += 1; nq = 'nqn.2026-12.lab.local:s2hold%d-%d' % (os.getpid(), HOLD[0])
        S.nvmet_subsys(nq, '%s/hold%d-%d.img' % (V, os.getpid(), HOLD[0]), 16 << 20); hn = S.connect(nq); mm = majmin('/dev/' + hn)
        log('HOLDER', nq, hn, mm)
        if mm == old_mm: return
def setlink(link, target):
    tmp = link + '.new'
    if os.path.lexists(tmp): os.unlink(tmp)
    os.symlink(target, tmp); os.rename(tmp, link); log('RENAME (one rename)', link, '->', os.readlink(link))
def api(vm, method, path, body=None):
    st, d = vm.api(method, path, body)
    if st // 100 != 2: raise NotJudged('hypervisor API %s %s answered %s %s' % (method, path, st, d[:200]))
    return st, d
def boot(tag, link):
    vm = VM(tag, S.cfg(link, 'Writeback')); vm.wait('S0 READY')
    c = vm.drive_cache(); log(tag, 'drive cache as the hypervisor reports it:', c)
    if not isinstance(c, dict) or c.get('data') != 'Writeback': raise NotJudged('the data drive is not Writeback')
    return vm
def first_io(vm, t0, what):
    t = vm.run('dd if=/dev/vdb of=/dev/null bs=4096 count=1 iflag=direct status=none && echo FIRSTIO-OK', 'FIRSTIO', 120)
    log('MEASURED', what, '%.3f s' % (t - t0)); return t - t0
def write_set(vm, prefix, n):
    vm.run('i=1; while [ $i -le %d ]; do dd if=/dev/urandom of=/run/d/%s$i bs=65536 count=1 conv=fsync status=none; i=$((i+1)); done; sync' % (n, prefix), 'WSET')
def read_set(vm, what):
    vm.run('sync; echo 3 > /proc/sys/vm/drop_caches; echo H-BEGIN; (cd /run/d && sha256sum $(ls | grep -v lost+found)); echo H-END', 'HSET', 300)
    t = vm.out_between('H-BEGIN', 'H-END')
    hs = S.hashes_from(t) if t is not None else []
    log('HASH LIST', what, len(hs), 'files', 'block found' if t is not None else 'BLOCK MISSING'); [log('  ', h) for h in hs]
    return hs
def io_errors(vm):
    vm.run('echo E-BEGIN; dmesg | grep -iE "I/O error|IO error|EXT4-fs (error|warning)|blk_update_request|Buffer I/O|Aborting journal|JBD2|critical|corrupt" ; echo E-END', 'EDONE')
    e = vm.out_between('E-BEGIN', 'E-END')
    if e is None: log('guest error block MISSING: read as an error'); return 'E-BLOCK MISSING'
    e = e.strip(); log('guest I/O or ext4 errors in its log:', repr(e) if e else 'none'); return e
def shutdown(vm):
    vm.run('umount /run/d', 'UMOUNT'); os.write(vm.w, b'reboot -f\n'); vm.end()
def set_ok(got, ref, n, what):
    """equal AND the expected count AND non-empty (F7)"""
    ok = bool(got) and len(got) == n and got == sorted(ref, key=lambda l: l.split()[1])
    log('SET CHECK', what, 'got', len(got), 'want', n, 'ref', len(ref), '->', ok); return ok
def contains_ok(after, exp, n_exp, what):
    ok = bool(exp) and len(exp) == n_exp and all(l in after for l in exp)
    log('SET CHECK', what, 'earlier', len(exp), 'want', n_exp, 'all present in', len(after), '->', ok); return ok
def cold_check(tag, link, expect, n):
    vm = boot(tag, link)
    vm.run('echo F-BEGIN; e2fsck -fn /dev/vdb; echo FSCK-EXIT=$?; echo F-END', 'FSCK', 300)
    f = vm.out_between('F-BEGIN', 'F-END') or ''; rc = re.findall(r'FSCK-EXIT=(\d+)', f); log(tag, 'cold boot fsck -fn exit', rc, f.strip()[-300:])
    vm.run('mount -o ro /dev/vdb /run/d', 'MNT-RO'); got = read_set(vm, tag + ' cold'); vm.run('umount /run/d', 'U'); os.write(vm.w, b'reboot -f\n'); vm.end()
    return rc == ['0'], set_ok(got, expect, n, tag + ' cold set = reference')
def img_hash():
    try:
        h = hashlib.sha256()
        for f in ('snap.vmstate', 'snap.mem'):
            with open('%s/%s' % (V, f), 'rb') as fh:
                for b in iter(lambda: fh.read(1 << 20), b''): h.update(b)
        return True, h.hexdigest()
    except OSError as e:
        log('IMAGE unreadable', e); return False, ''
# ---- the decision (the vmpair package through decide.cli) ----
def cli(req, what, exe=None):
    p = subprocess.run([exe or DECIDE], input=json.dumps(req), capture_output=True, text=True)
    log('DECISION' if req['op'] != 'label' else 'LABEL CLI', what, p.stdout.strip(), p.stderr.strip()[:300])
    try: return json.loads(p.stdout)
    except Exception: return {'resume': False, 'error': p.stdout + p.stderr}
def falses(d): return sorted(d.get('false') or []) if isinstance(d, dict) else None
def make_label(vol, sealed, h):
    raw = show_raw(vol.name); log('LABEL SOURCE show (whole)', raw)
    r = cli({'op': 'label', 'show': raw, 'sealed': sealed, 'image_read': bool(h), 'image_sha': h, 'size_bytes': vol.size[0], 'block_size': vol.size[1]}, 'label')
    return r.get('label')
def observe(vol, conn_new, old_ctrls, since=None):
    raw = show_raw(vol.name); st = vol.status_raw(); now = controllers(vol.nqn); ir, ih = img_hash()
    o = {'show': raw, 'status': st, 'name': vol.name, 'image_read': ir, 'image_sha': ih, 'host_read': now is not None,
         'conn_new': bool(now) and conn_new(now), 'old_alive': any(c in (now or []) and c not in GONE for c in old_ctrls)}
    try: rj = json.loads(raw)
    except Exception: rj = {}
    log('OBSERVED record gen', rj.get('gen'), 'snapshots', json.dumps(rj.get('snapshots')), '| show (whole)', raw)
    log('OBSERVED status (whole)', st, '| controllers now', now, 'old', old_ctrls)
    if since is not None: log('RECORD WRITES since the label (head_write lines of this volume process):', json.dumps(vol.head_writes()))
    return o
def decide(ctx, vol, what, exe=None):
    req = {'op': 'pair', 'label': None if ctx.get('no_label') else ctx['label'], 'way': ctx['way'], 'holder': 's1/r1',
           'sealed_gen': (ctx['label'] or {}).get('Gen', 0), 'claim_log': open(ctx['v'].logf, errors='replace').read() if ctx['way'] == 'C' else ''}
    req.update(observe(vol, ctx['conn_new'], ctx['old_ctrls'], since=True))
    return cli(req, what, exe)
# ---- the order gate ----
def close_path(vm, v, n, ev, killed=False):
    """hypervisor ended -> node synced -> initiator disconnected, each observed; ev collects what the gate reads"""
    if killed: vm.p.kill(); vm.p.wait()
    else: shutdown(vm)
    ev['hv_pid'] = vm.p.pid; ev['hv_exit'] = vm.p.returncode; log('ORDER STEP hypervisor process ended, pid', vm.p.pid, 'exit', vm.p.returncode)
    ev['mm'] = majmin('/dev/' + n); S.fsync_node(n); log('ORDER STEP node /dev/%s %s synced' % (n, ev['mm']))
    ev['kdisc0'] = kdisc_count(v.nqn)
    disconnect(v); ev['kdisc1'] = kdisc_count(v.nqn); log('ORDER STEP initiator disconnected; kernel "Removing ctrl" lines for the name before', ev['kdisc0'], 'after', ev['kdisc1'])
def holders_of(mm):
    out = []
    for pid in os.listdir('/proc'):
        if not pid.isdigit(): continue
        try:
            for fd in os.listdir('/proc/%s/fd' % pid):
                try:
                    st = os.stat('/proc/%s/fd/%s' % (pid, fd))
                    if '%d:%d' % (os.major(st.st_rdev), os.minor(st.st_rdev)) == mm and (st.st_mode & 0o170000) == 0o060000: out.append(pid)
                except OSError: pass
        except OSError: pass
    return out
def order_gate(v, ev, what):
    """read from the world just before the stop or detach; refuse unless the path is closed"""
    hv_alive = os.path.exists('/proc/%s' % ev.get('hv_pid')) if ev.get('hv_pid') else True
    node = S.node_of(v.nqn); ctr = controllers(v.nqn); hold = holders_of(ev['mm']) if ev.get('mm') else ['unknown']
    kd = ev.get('kdisc1', 0) > ev.get('kdisc0', 0)
    ok = (not hv_alive) and not node and ctr == [] and not hold and kd
    log('ORDER GATE', what, '| hypervisor pid', ev.get('hv_pid'), 'alive', hv_alive, '| node for the name', node, '| controllers', ctr,
        '| processes holding', ev.get('mm'), hold, '| new kernel disconnect line', kd, '->', 'OK' if ok else 'REFUSED: the path is not closed; nothing is stopped or detached')
    return ok
# ---- rows ----
def verdict(row, ok, why):
    log('ROW VERDICT', row, 'PASS' if ok else 'FAIL', why); return ok
def prepare(name, link_tag):
    store_up(); v = Vol(name); a = v.create(); at = a['id'] + ',1'
    if not v.start(at, SW + '/r-' + name + SUF): raise SystemExit('the volume did not serve')
    n = connect(v); link = '%s/%s.link' % (V, link_tag); setlink(link, '/dev/' + n)
    vm = boot(name + 'a', link)
    vm.run('mkfs.ext4 -q -F /dev/vdb && mount /dev/vdb /run/d', 'MKFS'); write_set(vm, 'a', N_SET); exp = read_set(vm, name + ' pre-sleep')
    if len(exp) != N_SET: raise NotJudged('the pre-sleep list has %d files, not %d' % (len(exp), N_SET))
    return v, at, n, link, vm, exp
def v1():
    store_up(); v = Vol('v1'); a = v.create()
    if not v.start(a['id'] + ',1', SW + '/r-v1' + SUF): return verdict('V1', False, 'the volume did not serve')
    n = connect(v); link = V + '/v1.link'; setlink(link, '/dev/' + n)
    vm = boot('v1a', link)
    vm.run('mkfs.ext4 -q -F /dev/vdb && mount /dev/vdb /run/d', 'MKFS'); write_set(vm, 'a', N_SET); exp = read_set(vm, 'V1 pre-sleep')
    st0 = v.status(); c0 = ((st0 or {}).get('Chunk') or {}); s0 = c0.get('Stats') or {}
    log('V1 before the sleep: CutTimerNs', c0.get('CutTimerNs'), c0.get('CutTimerSource'), 'LastCutNs', s0.get('LastCutNs'), 'RemoteLSN', c0.get('RemoteLSN'), 'HeadLSN', (st0 or {}).get('HeadLSN'))
    api(vm, 'PATCH', '/vm', {'state': 'Paused'}); t_pause = time.time(); cut = None
    while time.time() - t_pause < 420:
        time.sleep(5); st = v.status(); c = (st or {}).get('Chunk') or {}; s = c.get('Stats') or {}
        if s.get('LastCutNs') and s.get('LastCutNs') != s0.get('LastCutNs') and c.get('RemoteLSN', 0) >= (st0 or {}).get('HeadLSN', 0):
            cut = (s.get('LastCutNs'), c.get('RemoteLSN'), (st or {}).get('HeadLSN')); break
    log('V1 while asleep (%.0f s): the TIMER cut committed:' % (time.time() - t_pause), cut, 'process alive', v.p.poll() is None)
    pc = v.cut(); st2 = v.status() or {}
    log('V1 while asleep: CUT BY COMMAND exit', pc.returncode, 'answer (whole)', pc.stdout.strip(), pc.stderr.strip()[-300:], '| status after: LastCutNs', ((st2.get('Chunk') or {}).get('Stats') or {}).get('LastCutNs'), 'RemoteLSN', (st2.get('Chunk') or {}).get('RemoteLSN'), 'HeadLSN', st2.get('HeadLSN'))
    cmd_ok = pc.returncode == 0
    t_wake = time.time(); api(vm, 'PATCH', '/vm', {'state': 'Resumed'}); w = first_io(vm, t_wake, 'V1 wake to first completed guest I/O')
    same = contains_ok(read_set(vm, 'V1 after wake (earlier)'), exp, N_SET, 'V1 earlier files after the wake')
    write_set(vm, 'b', 10); after = read_set(vm, 'V1 after wake + 10'); errs = io_errors(vm); shutdown(vm)
    # the cold check on a NEW connection, not the node the guest used
    S.fsync_node(n); disconnect(v); n2 = connect(v); setlink(link, '/dev/' + n2)
    fok, eq = cold_check('v1cold', link, after, N_SET + 10)
    v.stop(); disconnect(v)
    return verdict('V1', bool(cut) and cmd_ok and same and not errs and fok and eq, 'timer cut while asleep %s; cut by command while asleep %s; earlier set equal %s; errors %s; fsck clean %s; cold set equal %s; wake to first I/O %.3f s' % (bool(cut), cmd_ok, same, bool(errs), fok, eq, w))
def cold_after(tag, v, link, t0, expect, n, what):
    vm = boot(tag, link); w = first_io(vm, t0, what)
    vm.run('echo F-BEGIN; e2fsck -fn /dev/vdb; echo FSCK-EXIT=$?; echo F-END', 'FSCK', 300)
    f = vm.out_between('F-BEGIN', 'F-END') or ''; rc = re.findall(r'FSCK-EXIT=(\d+)', f); log(tag, 'fsck -fn:', f.strip()[-400:])
    vm.run('mount -o ro /dev/vdb /run/d', 'MNT-RO'); got = read_set(vm, tag + ' cold'); errs = io_errors(vm)
    vm.run('umount /run/d', 'U'); os.write(vm.w, b'reboot -f\n'); vm.end()
    return rc == ['0'], set_ok(got, expect, n, tag + ' cold set = pre list'), w, errs
def v2():
    v, at, n, link, vm, exp = prepare('v2', 'v2'); ev = {}
    close_path(vm, v, n, ev)
    if not order_gate(v, ev, 'V2 before the polite stop'): v.stop(); return verdict('V2', False, 'the order gate refused (row not gone on)')
    rc, reason = v.stop(); log('V2 record after the stop', show_raw(v.name))
    if rc != 0: return verdict('V2', False, 'the stop did not exit 0')
    t0 = time.time()
    if not v.start(cur_at(v.name), v.root): return verdict('V2', False, 'the start by name did not serve')
    log('V2 record after the start', show_raw(v.name))
    n2 = connect(v); setlink(link, '/dev/' + n2)
    fok, eq, w, errs = cold_after('v2cold', v, link, t0, exp, N_SET, 'V2 start of the volume process to the first completed guest I/O')
    v.stop(); disconnect(v)
    return verdict('V2', fok and eq and not errs, 'order gate OK; fsck clean %s; file set equal %s; errors %s; volume start to first I/O %.3f s' % (fok, eq, bool(errs), w))
def v4():
    v, at, n, link, vm, exp = prepare('v4', 'v4'); ev = {}
    old_token, old_root = v.token, v.root
    close_path(vm, v, n, ev)
    if not order_gate(v, ev, 'V4 before the detach'): v.stop(); return verdict('V4', False, 'the order gate refused (row not gone on)')
    rc, ans, prc = v.detach(); rec = show(v.name); log('V4 record after the detach', json.dumps(rec))
    if rc != 0 or not ans.get('sealed'): return verdict('V4', False, 'the detach did not confirm')
    sealed = ans['sealed']; seq = sealed == '%s,%s' % (rec.get('id'), rec.get('gen')); log('V4 seal from the answer', sealed, 'record', '%s,%s' % (rec.get('id'), rec.get('gen')), 'equal', seq)
    if not seq: return verdict('V4', False, 'the seal in the answer is not the record read (D4)')
    t0 = time.time()
    if not v.start(sealed, SW + '/r-v4-fresh' + SUF): return verdict('V4', False, 'the claim did not serve')
    log('V4 claim writes', json.dumps(v.head_writes())); log('V4 record after the claim', show_raw(v.name))
    n2 = connect(v); setlink(link, '/dev/' + n2)
    fok, eq, w, errs = cold_after('v4cold', v, link, t0, exp, N_SET, 'V4 claim to the first completed guest I/O')
    p = v.cut(old_token); tok_ref = p.returncode != 0 and 'named_incarnation_mismatch' in (p.stdout + p.stderr)
    p2 = sh('sw-block ops chunk detach --volume %s --status-addr %s --at %s --named-volume %s --chunk-filer %s --chunk-path %s --timeout 30s' % (v.name, v.status_addr, old_token, v.name, FILER, CPATH))
    tok_ref2 = p2.returncode != 0 and 'named_incarnation_mismatch' in (p2.stdout + p2.stderr)
    v.stop(); disconnect(v)
    cur = show(v.name); cat = '%s,%s' % (cur.get('id'), cur.get('gen'))
    old = Vol('v4'); old.nqn = v.nqn; ok_old = old.start(cat, old_root)
    tail = open(old.logf, errors='replace').read(); reasons = re.findall(r'"reason":"([^"]+)"|reason=(\S+)', tail)
    rcode = old.p.returncode; root_ref = (not ok_old) and rcode == 78 and 'opening_refused' in tail
    log('V4 the OLD root started by name AFTER the claimant\'s stop, at', cat, '-> exit', rcode, 'reasons', reasons[-4:], '| counted as the record\'s refusal (exit 78 + opening_refused):', root_ref)
    if ok_old: old.stop()
    return verdict('V4', fok and eq and not errs and tok_ref and tok_ref2 and root_ref,
                   'order gate OK; fsck clean %s; file set equal %s; errors %s; old token refused (cut %s, offline detach %s); old root refused with exit 78 opening_refused %s; claim to first I/O %.3f s' % (fok, eq, bool(errs), tok_ref, tok_ref2, root_ref, w))
# ---- the memory image line (steps 1-11), ways B and C ----
def snap(vm, tag):
    vm.run('sync; fsfreeze -f /run/d', 'FROZEN'); log(tag, 'STEP 1 guest file system frozen from inside')
    api(vm, 'PATCH', '/vm', {'state': 'Paused'})
    for f in ('snap.vmstate', 'snap.mem'):
        if os.path.exists('%s/%s' % (V, f)): os.unlink('%s/%s' % (V, f))
    api(vm, 'PUT', '/snapshot/create', {'snapshot_type': 'Full', 'snapshot_path': V + '/snap.vmstate', 'mem_file_path': V + '/snap.mem'})
    ok, h = img_hash(); log(tag, 'STEP 2 paused, memory image written, sha256', h); return h
def load(tag, link, n2):
    b = VM(tag + 'b'); t = time.time()
    st, d = b.api('PUT', '/snapshot/load', {'snapshot_path': V + '/snap.vmstate', 'mem_backend': {'backend_type': 'File', 'backend_path': V + '/snap.mem'}, 'resume_vm': False})
    log(tag, 'STEP 9 load answered %s in %.3f s (vCPUs not running)' % (st, time.time() - t))
    if st // 100 != 2: b.p.kill(); b.end(); return None, 'NOT JUDGED: load refused %s' % st
    mm = majmin('/dev/' + n2); fds = b.blk_fds(); blk = [x for x in fds if x[2] != 'file']
    l1 = len(blk) == 1 and blk[0][2] == mm
    c = b.drive_cache(); l2 = isinstance(c, dict) and c.get('data') == 'Writeback'
    log(tag, 'L1 hypervisor open files', fds, '| block devices open', blk, '| step-7 node', n2, mm, '| exactly that one:', l1, '| L2 cache after load', c, 'Writeback:', l2)
    if not l1: b.p.kill(); b.end(); return None, 'BLOCKED: the hypervisor does not hold exactly the step-7 node (L1/L3)'
    if not l2: b.p.kill(); b.end(); return None, 'NOT JUDGED: cache after load is not Writeback (L2)'
    return b, None
def mem_line(row, way, hook=None):
    """way B (polite stop, start by name) or C (detach, claim on a fresh root); hook methods run at named points"""
    H = hook or Hook(); name = row
    v, at, n, link, vm, exp = prepare(name, name); tag = row.upper(); ev = {}
    if getattr(H, 'before1', None): H.before1(vm)
    if getattr(H, 'alt', False):
        vm.run('sync; fsfreeze -f /run/d', 'FROZEN0'); api(vm, 'PATCH', '/vm', {'state': 'Paused'})
        api(vm, 'PUT', '/snapshot/create', {'snapshot_type': 'Full', 'snapshot_path': V + '/alt.vmstate', 'mem_file_path': V + '/alt.mem'})
        api(vm, 'PATCH', '/vm', {'state': 'Resumed'}); time.sleep(1); vm.run('fsfreeze -u /run/d', 'THAW0'); log(tag, 'the OTHER image of the same guest taken (alt.*)')
    h = snap(vm, tag); old_mm = majmin('/dev/' + n); old_ctrls = controllers(v.nqn) or []
    ctx = {'v': v, 'at': at, 'link': link, 'exp': exp, 'old_ctrls': old_ctrls, 'old_mm': old_mm, 'tag': tag, 'way': way, 'label': None}
    if getattr(H, 'keep_conn', False):
        vm.p.kill(); vm.p.wait(); log(tag, 'ORDER STEP hypervisor ended (killed after the image)', vm.p.returncode); S.fsync_node(n)
        log(tag, 'STEP 3 the old connection is KEPT (control): no gate'); gate = True
    else:
        close_path(vm, v, n, ev, killed=True); gate = order_gate(v, ev, tag + ' step 3-4')
    if not gate: log(tag, 'STEP 4 not done: the gate refused; NO LABEL'); v.stop(); return ctx
    if way == 'B':
        rc, reason = v.stop(); ok4 = rc == 0; ans = {'exit': rc, 'reason': reason}
    else:
        rc, ans, prc = v.detach(); ok4 = rc == 0 and bool(ans.get('sealed'))
    if not ok4: log(tag, 'STEP 4 not confirmed: NO LABEL'); return ctx
    if way == 'C':
        rec = show(v.name) or {}; seq = ans.get('sealed') == '%s,%s' % (rec.get('id'), rec.get('gen'))
        log(tag, 'seal from the answer', ans.get('sealed'), 'record', '%s,%s' % (rec.get('id'), rec.get('gen')), 'equal', seq)
        if not seq: log(tag, 'STEP 5 the seal is not the record: NO LABEL (D4)'); return ctx
    lab = make_label(v, way == 'C', h); ctx['label'] = lab
    log(tag, 'STEP 5 LABEL', json.dumps(lab), '| beside the answer', json.dumps(ans))
    if lab is None: return ctx
    if getattr(H, 'mutate_label', None): H.mutate_label(ctx)
    if getattr(H, 'step6', None): ok6 = H.step6(ctx)
    elif way == 'B': ok6 = v.start(cur_at(v.name), v.root, sched_off=True)
    else: ok6 = v.start(ans['sealed'], SW + '/r-%s-fresh-%d' % (name, int(time.time())), sched_off=True)
    log(tag, 'STEP 6', 'start' if way == 'B' else 'claim', 'serving' if ok6 else 'FAILED', '| record writes of this process', json.dumps(v.head_writes()))
    if not ok6: return ctx
    if getattr(H, 'after6', None): H.after6(ctx)
    if not getattr(H, 'keep_conn', False):
        pin_minor(old_mm); n2 = connect(v)
    else:
        n2 = S.node_of(v.nqn); log(tag, 'old connection KEPT', controllers(v.nqn), n2)
    ctx['n2'] = n2; log(tag, 'STEP 7 new connection', controllers(v.nqn), 'node', n2, majmin('/dev/' + n2) if n2 else None)
    ctx['conn_new'] = lambda now: bool(now) and all(CONN_AT.get(c, 0) > v.t_start for c in now)
    if getattr(H, 'after7', None): H.after7(ctx)
    d1 = decide(ctx, ctx.get('obs_vol', v), tag + ' STEP 8 first decision'); ctx['d1'] = d1
    if getattr(H, 'at8', None): H.at8(ctx)
    if H.stop_at8: log(tag, 'STEP 8: the attempt ends here (nothing loaded)'); return ctx
    if not d1.get('resume') and not ctx.get('force_load'): log(tag, 'STEP 8 REFUSED: nothing handed over'); return ctx
    setlink(link, '/dev/' + n2); b, why = load(tag, link, n2); ctx['why'] = why
    if not b: return ctx
    if getattr(H, 'before10', None): H.before10(ctx)
    if ctx.get('skip_d2'): log(tag, 'STEP 10 LEFT OUT (control): no second read'); d2 = {'resume': True, 'left_out': True}
    else: d2 = decide(ctx, v, tag + ' STEP 10 second decision')
    ctx['d2'] = d2
    if not d2.get('resume') and not ctx.get('force_resume'): log(tag, 'STEP 10 REFUSED: the loaded guest is discarded without running'); b.p.kill(); b.end(); return ctx
    t_w = time.time(); api(b, 'PATCH', '/vm', {'state': 'Resumed'}); ctx['resumed'] = True
    ctx['wake'] = first_io(b, t_w, tag + ' wake to first completed guest I/O')
    b.run('fsfreeze -u /run/d', 'THAWED'); ctx['same'] = contains_ok(read_set(b, tag + ' after wake (earlier)'), exp, N_SET, tag + ' earlier files after the wake vs PRE-SLEEP list')
    write_set(b, 'z', 10); ctx['after'] = read_set(b, tag + ' after wake + 10'); ctx['errs'] = io_errors(b); shutdown(b)
    return ctx
def mem_finish(row, ctx):
    v, link = ctx['v'], ctx['link']
    fok = eq = None
    if ctx.get('resumed'): fok, eq = cold_check(row + 'cold', link, ctx['after'], N_SET + 10)
    try: v.stop()
    except Exception as e: log('stop', e)
    if controllers(v.nqn): disconnect(v)
    return fok, eq
class Hook:
    stop_at8 = False
    def __init__(s, **k): s.__dict__.update(k)
def v3_v5(row, way):
    ctx = mem_line(row, way); fok, eq = mem_finish(row, ctx); R = row.upper()
    if ctx.get('why'): return verdict(R, False, ctx['why'])
    if not ctx.get('resumed'): return verdict(R, False, 'not resumed: first decision %s second %s' % (falses(ctx.get('d1')), falses(ctx.get('d2'))))
    return verdict(R, ctx['same'] and not ctx['errs'] and fok and eq, 'both decisions resume; earlier files = pre-sleep list %s; errors %s; cold fsck clean %s; cold set equal %s; wake to first I/O %.3f s'
                   % (ctx['same'], bool(ctx['errs']), fok, eq, ctx['wake']))
def v3(): store_up(); return v3_v5('v3', 'B')
def v5(): store_up(); return v3_v5('v5', 'C')
# ---- V6 (b): the attempts, none resumed ----
def guest_cold_write(ctx, n):
    setlink(ctx['link'], '/dev/' + n); vm = boot(ctx['tag'].lower() + 'w', ctx['link'])
    vm.run('mount /dev/vdb /run/d && dd if=/dev/urandom of=/run/d/foreign bs=65536 count=1 conv=fsync status=none && sync && umount /run/d', 'CW'); os.write(vm.w, b'reboot -f\n'); vm.end()
    S.fsync_node(n); log(ctx['tag'], 'cold boot wrote /run/d/foreign, synced, hypervisor ended, node synced')
def foreign_block(n, what):
    fd = os.open('/dev/' + n, os.O_RDWR); sz = os.lseek(fd, 0, 2); off = sz - 2 * 4096
    os.pwrite(fd, b'FOREIGN-' * 512, off); os.fsync(fd); os.close(fd); log(what, 'harness wrote one 4 KiB block at offset', off, 'of /dev/' + n, '(fsync)')
def attempt(k, way, pred, hook, note):
    name = 'v6a%d' % k; ROWPORT[name] = 4450 + k; hook.stop_at8 = True
    ctx = mem_line(name, way, hook); mem_finish(name, ctx)
    if ctx.get('other'):
        o = ctx['other']; o.stop(); disconnect(o)
    d1 = ctx.get('d1'); got = None if d1 is None else ('NO LABEL' if d1.get('no_label') else falses(d1))
    resumed = bool(ctx.get('resumed'))
    ok = (d1 is not None) and not d1.get('resume') and not resumed and got == pred
    log('V6 ATTEMPT %d' % k, note, '| predicted', pred, '| refused with false set', got, '| a VM was started on it:', resumed, '|', 'MATCH' if ok else 'NO MATCH')
    return ok, got
def v6():
    store_up(); res = {}
    def swap(ctx):
        for f in ('snap.vmstate', 'snap.mem'): os.replace('%s/alt.%s' % (V, f.split('.')[1]), '%s/%s' % (V, f))
        log('V6-1 image files swapped for the other image of the same guest; sha256 now', img_hash()[1])
    res[1] = attempt(1, 'B', ['image hash'], Hook(mutate_label=swap, alt=True), 'another image of the same guest')
    res[2] = attempt(2, 'B', 'NO LABEL', Hook(mutate_label=lambda c: c.update(no_label=True)), 'the label removed')
    def other(ctx):
        o = Vol('v6o'); a = o.create(); o.start(a['id'] + ',1', SW + '/r-v6o' + SUF); connect(o); ctx['obs_vol'] = o; ctx['other'] = o
        log('V6-3 the decision reads ANOTHER volume v6o (record, status, connection)')
    res[3] = attempt(3, 'B', ['generation', 'holder and copy', 'id', 'position', 'root'], Hook(after7=other), 'another volume offered (the set fixed from the first run)')
    def a4(ctx):
        v = ctx['v']; v.start(cur_at(v.name), v.root, sched_off=True); n = connect(v); guest_cold_write(ctx, n); disconnect(v); v.stop()
    res[4] = attempt(4, 'B', ['generation', 'position', 'root'], Hook(mutate_label=a4), 'start, cold boot writes, path closed, stop, start')
    def a5(ctx):
        v = ctx['v']; v.start(cur_at(v.name), v.root, sched_off=True); n = connect(v); foreign_block(n, 'V6-5'); log('V6-5 cut answer', v.cut().stdout.strip()[-400:]); disconnect(v); v.stop()
    res[5] = attempt(5, 'B', ['generation', 'position', 'root'], Hook(mutate_label=a5), 'foreign write, cut by command, path closed, stop, start')
    def r6(ctx):
        v = ctx['v']; r = show(v.name); log('V6 restore at the record as shown after the label', json.dumps(r))
        ok = v.start(None, SW + '/r-%s-restore-%d' % (v.name, int(time.time())), restore=('%s,%s,%s' % (r['id'], r['gen'], r['history']), r['holder']), sched_off=True)
        log('V6 restore process log tail', open(v.logf, errors='replace').read()[-700:].replace(chr(10), ' | ')); return ok
    res[6] = attempt(6, 'B', ['history', 'holder and copy'], Hook(step6=r6), 'restore directly after the label, on a fresh root; the restore is the opening')
    res[7] = attempt(7, 'B', ['connection', 'history', 'holder and copy'], Hook(step6=r6, keep_conn=True), 'the same restore, the old connection kept')
    def a8(ctx):
        v = ctx['v']; n = connect(v); guest_cold_write(ctx, n); disconnect(v)
    res[8] = attempt(8, 'B', ['position'], Hook(after6=a8), 'cold boot writes and syncs, no stop, no cut, new connection, old image (NO control here)')
    res[9] = attempt(9, 'B', ['connection'], Hook(keep_conn=True), 'the connection case: stop and start, old connection kept (real refusal; its control is the table test)')
    log('V6 SUMMARY attempts', json.dumps({k: v for k, v in res.items()}))
    return verdict('V6b', all(v[0] for v in res.values()), 'every attempt refused with exactly the predicted set; no VM started on any (see the ATTEMPT lines)')
# ---- V6 (c): each control its own run ----
def v6p():
    """POSITION control: attempt 8's case; the decision without the position term resumes the old image; the page names the detector"""
    store_up()
    def a8(ctx):
        v = ctx['v']; n = connect(v); guest_cold_write(ctx, n); disconnect(v)
    def at8(ctx):
        d = decide(ctx, ctx['v'], 'V6P decision WITHOUT the position term', MUT % 'TermPosition'); ctx['mut'] = d
        log('V6P the real decision false set', falses(ctx['d1']), '| without the position term:', 'RESUME' if d.get('resume') else 'REFUSE')
        if d.get('resume'): ctx.update(force_load=True, force_resume=True, skip_d2=True)
    ctx = mem_line('v6p', 'B', Hook(after6=a8, at8=at8)); fok, eq = mem_finish('v6p', ctx)
    errs = ctx.get('errs') or ''
    log('V6P READINGS: real decision', falses(ctx.get('d1')), '| resumed', bool(ctx.get('resumed')), '| guest I/O error', bool(re.search(r'I/O error|IO error|Buffer I/O|blk_update', errs)),
        '| ext4 error', bool(re.search(r'EXT4-fs error', errs)), '| earlier files = pre-sleep', ctx.get('same'), '| cold fsck clean', fok, '| cold set = post-wake list', eq, '| guest log', repr(errs)[:400])
    red = ctx.get('resumed') and (not ctx.get('same') or bool(errs) or fok is False)
    return verdict('V6P', falses(ctx.get('d1')) == ['position'] and bool(red), 'real refusal on {position} alone; with the term left out the judged readings went red: %s' % bool(red))
def v6s():
    """SECOND READ control (refusal): first read true; one block INSIDE a7 (found before the freeze) through the device, a cut; second read"""
    store_up(); H = Hook()
    def b1(vm):
        vm.run('echo FF-BEGIN; filefrag -v /run/d/a7 | sed -n 4p; echo FF-END', 'FF')
        m = re.search(r'^\s*0:\s+0\.\.\s*\d+:\s+(\d+)\.\.', vm.out_between('FF-BEGIN', 'FF-END') or '', re.M); H.blk = int(m.group(1)); log('file a7 first block', H.blk)
    def sr(ctx):
        v = ctx['v']; log('BEFORE the move: record', show_raw(v.name), '| status', v.status_raw())
        fd = os.open('/dev/' + ctx['n2'], os.O_RDWR); os.pwrite(fd, b'SECOND-READ-BLK-' * 256, H.blk * 4096); os.fsync(fd); os.close(fd)
        log('the harness wrote one 4 KiB block INSIDE a7 at block', H.blk); p = v.cut()
        log('cut answer (whole)', p.returncode, p.stdout.strip(), p.stderr.strip()[-300:]); log('AFTER the move: record', show_raw(v.name), '| status', v.status_raw())
        if H.leave_out: ctx['skip_d2'] = True
    H.before1 = b1; H.before10 = sr; H.leave_out = False
    ctx = mem_line('v6s', 'B', H); mem_finish('v6s', ctx)
    d1, d2 = ctx.get('d1') or {}, ctx.get('d2') or {}
    return verdict('V6S', bool(d1.get('resume')) and d2.get('resume') is False and not ctx.get('resumed'), 'first read %s; second read false set %s; resumed %s' % (d1.get('resume'), falses(d2), bool(ctx.get('resumed'))))
def v6y():
    """SECOND READ LEFT OUT, resumed: red is the earlier files vs the PRE-SLEEP list"""
    store_up(); H = Hook()
    def b1(vm):
        vm.run('echo FF-BEGIN; filefrag -v /run/d/a7 | sed -n 4p; echo FF-END', 'FF')
        m = re.search(r'^\s*0:\s+0\.\.\s*\d+:\s+(\d+)\.\.', vm.out_between('FF-BEGIN', 'FF-END') or '', re.M); H.blk = int(m.group(1)); log('file a7 first block', H.blk)
    def sr(ctx):
        v = ctx['v']; fd = os.open('/dev/' + ctx['n2'], os.O_RDWR); os.pwrite(fd, b'SECOND-READ-BLK-' * 256, H.blk * 4096); os.fsync(fd); os.close(fd)
        log('the harness wrote one 4 KiB block INSIDE a7 at block', H.blk); p = v.cut(); log('cut answer (whole)', p.returncode, p.stdout.strip()); ctx['skip_d2'] = True
    H.before1 = b1; H.before10 = sr
    ctx = mem_line('v6y', 'B', H); fok, eq = mem_finish('v6y', ctx)
    log('V6Y READINGS: resumed', bool(ctx.get('resumed')), '| earlier files = PRE-SLEEP list', ctx.get('same'), '| errors', repr(ctx.get('errs'))[:300], '| cold fsck', fok, '| cold set = post-wake', eq)
    return verdict('V6Y', bool(ctx.get('resumed')) and ctx.get('same') is False, 'with the second read left out the file-set hash against the pre-sleep list went red: %s' % (ctx.get('same') is False))
def v6t():
    store_up(); ctx = mem_line('v6t', 'B'); fok, eq = mem_finish('v6t', ctx)
    return verdict('V6T', bool(ctx.get('resumed')) and ctx.get('same') and not ctx.get('errs') and fok and eq, 'true case: decisions %s %s; resumed %s; earlier = pre-sleep %s; cold fsck %s; cold set %s' % ((ctx.get('d1') or {}).get('resume'), (ctx.get('d2') or {}).get('resume'), bool(ctx.get('resumed')), ctx.get('same'), fok, eq))
# ---- V7: the clone ----
def named(cmd):
    p = sh('sw-block ops chunk %s --chunk-filer %s --chunk-path %s' % (cmd, FILER, CPATH))
    ls = p.stdout.strip().splitlines(); raw = ls[-1] if ls else ''
    try: a = json.loads(raw)
    except Exception: a = {}
    log('NAMED', cmd.split()[0], 'exit', p.returncode, raw if a else (p.stdout + p.stderr)[-600:]); return p.returncode, a, raw
def v7():
    store_up(); ev = {}
    v, at, n, link, vm, exp = prepare('v7', 'v7')
    h = snap(vm, 'V7'); close_path(vm, v, n, ev, killed=True)
    if not order_gate(v, ev, 'V7 before the detach'): v.stop(); return verdict('V7', False, 'the order gate refused')
    rc, ans, prc = v.detach()
    if rc != 0 or not ans.get('sealed'): return verdict('V7', False, 'the detach did not confirm')
    rec = show(v.name) or {}
    if ans['sealed'] != '%s,%s' % (rec.get('id'), rec.get('gen')): return verdict('V7', False, 'the seal is not the record (D4)')
    lab = make_label(v, True, h); log('V7 LABEL', json.dumps(lab))
    if lab is None: return verdict('V7', False, 'no label')
    json.dump({'label': lab, 'exp': exp, 'image': v.name}, open(V + '/v7-label%s.json' % SUF, 'w'))
    prc_, pub, _ = named('named-publish --name %s --at %s' % (v.name, ans['sealed']))
    if prc_ != 0: return verdict('V7', False, 'the publish was refused')
    log('V7 the published image as read', show_raw(v.name))
    t0 = time.time(); src, a, _ = named('named-start-from --name v7c%s --image %s' % (SUF, v.name))
    if src != 0: return verdict('V7', False, 'start-from refused')
    c = Vol('v7c'); c.id = a.get('id')
    if not c.start('%s,%s' % (a['id'], a['gen']), SW + '/r-v7c' + SUF): return verdict('V7', False, 'the clone did not serve')
    log('V7 clone record after its first opening', show_raw(c.name))
    n2 = connect(c); setlink(link, '/dev/' + n2)
    fok, eq, w, errs = cold_after('v7cold', c, link, t0, exp, N_SET, 'V7 start-from to the clone first completed I/O')
    c.stop(); disconnect(c)
    return verdict('V7', fok and eq and not errs, 'cold clone: order gate OK; fsck clean %s; file set equal to the SOURCE pre-image list %s; errors %s; start-from to first I/O %.3f s' % (fok, eq, bool(errs), w))
def clone_decide(c, lab, birth_raw, src_name, conn_new, what, exe=None):
    src_raw = show_raw(src_name)
    log(what, 'RAW 1 the start-from answer (whole):', birth_raw)
    log(what, 'RAW 2 the published image\'s record by the IMAGE\'s name', src_name, '(whole):', src_raw)
    req = {'op': 'clone', 'label': lab, 'birth': birth_raw, 'source_show': src_raw}
    req.update(observe(c, conn_new, []))
    log(what, 'RAW 3 the clone\'s record by the CLONE\'s name', c.name, '(whole):', req['show'])
    return cli(req, what, exe)
def clone_resume(row, src_suffix, sched_off, other_image=None):
    """memory onto a clone of the V7 image (D14); other_image: clone that published image instead (the refused attempt)"""
    store_up(); L = json.load(open(V + '/v7-label%s.json' % src_suffix)); lab, exp = L['label'], L['exp']
    img = other_image or L['image']; log(row, 'label (V7, from its file)', json.dumps(lab), '| cloning image', img)
    rc, birth, braw = named('named-start-from --name %s%s --image %s' % (row, SUF, img))
    if rc != 0: return verdict(row.upper(), False, 'start-from refused')
    c = Vol(row); c.id = birth.get('id')
    if not c.start('%s,%s' % (birth['id'], birth['gen']), SW + '/r-' + row + SUF, sched_off=sched_off): return verdict(row.upper(), False, 'the clone did not serve')
    log(row, 'clone record writes', json.dumps(c.head_writes()))
    n2 = connect(c); conn_new = lambda now: bool(now) and all(CONN_AT.get(x, 0) > c.t_start for x in now)
    d1 = clone_decide(c, lab, braw, img, conn_new, row + ' FIRST clone decision (DecideClone)')
    if not d1.get('resume'):
        c.stop(); disconnect(c); log(row, 'REFUSED at the first decision with false set', falses(d1), '; nothing loaded'); return 'REFUSED', falses(d1)
    link = V + '/%s.link' % row; setlink(link, '/dev/' + n2); b, why = load(row.upper(), link, n2)
    if not b: c.stop(); disconnect(c); return 'NOT JUDGED', why
    d2 = clone_decide(c, lab, braw, img, conn_new, row + ' SECOND clone decision (DecideClone)')
    if not d2.get('resume'): b.p.kill(); b.end(); c.stop(); disconnect(c); return 'REFUSED at second', falses(d2)
    t_w = time.time(); api(b, 'PATCH', '/vm', {'state': 'Resumed'}); w = first_io(b, t_w, row + ' wake on the clone to first completed guest I/O')
    b.run('fsfreeze -u /run/d', 'THAWED'); same = contains_ok(read_set(b, row + ' after wake (earlier)'), exp, N_SET, row + ' post-wake vs V7 PRE-IMAGE list (F1)')
    write_set(b, 'm', 10); after2 = read_set(b, row + ' after wake + 10'); errs = io_errors(b); shutdown(b)
    S.fsync_node(n2); disconnect(c); n3 = connect(c); setlink(link, '/dev/' + n3)
    fok, eq = cold_check(row + 'cold', link, after2, N_SET + 10); c.stop(); disconnect(c)
    return ('RESUMED', same and not errs and fok and eq, 'post-wake = V7 pre-image list %s; errors %s; cold fsck %s; cold set %s; wake %.3f s' % (same, bool(errs), fok, eq, w))
def v7m():
    r = clone_resume('v7m', SUF, True)
    return verdict('V7M', r[0] == 'RESUMED' and r[1], 'memory onto the clone, schedule off, DecideClone: %s' % (r,))
def v7o():
    """one real refused attempt: a clone of ANOTHER published image of the same size, with V7's label and image"""
    store_up(); o = Vol('v7o'); a = o.create()
    if not o.start(a['id'] + ',1', SW + '/r-v7o' + SUF): return verdict('V7O', False, 'the other volume did not serve')
    rc, ans, prc = o.detach(); prc_, pub, _ = named('named-publish --name %s --at %s' % (o.name, ans.get('sealed')))
    log('V7O the other published image', show_raw(o.name))
    r = clone_resume('v7oc', SUF, True, other_image=o.name)
    return verdict('V7O', r[0] == 'REFUSED', 'clone of another published image: %s (predicted: {birth}; the set is fixed from this run)' % (r,))
def v7n():
    r = clone_resume('v7n', SUF, False)
    return verdict('V7N', r[0].startswith('REFUSED'), 'no-flag control (schedule default): %s (predicted {first opening} alone)' % (r,))
# ---- controls outside V6 ----
def ca():
    """C-a: V2 with ONE block of a7 changed behind the guest's back (host side, before the cold boot)"""
    ev = {}; v, at, n, link, vm, exp = prepare('ca', 'ca')
    vm.run('echo FF-BEGIN; filefrag -v /run/d/a7 | sed -n 4p; echo FF-END', 'FF')
    m = re.search(r'^\s*0:\s+0\.\.\s*\d+:\s+(\d+)\.\.', vm.out_between('FF-BEGIN', 'FF-END') or '', re.M); blk = int(m.group(1)); log('C-a file a7 first block', blk)
    close_path(vm, v, n, ev)
    if not order_gate(v, ev, 'C-a before the stop'): v.stop(); return verdict('C-a', False, 'the order gate refused')
    rc, reason = v.stop(); v.start(cur_at(v.name), v.root); n2 = connect(v)
    fd = os.open('/dev/' + n2, os.O_RDWR); os.pwrite(fd, b'C-A-HOST-CHANGE-' * 256, blk * 4096); os.fsync(fd); os.close(fd)
    log('C-a the harness wrote 4096 bytes at block', blk, 'of /dev/' + n2, '(host side), fsync')
    setlink(link, '/dev/' + n2); fok, eq, w, errs = cold_after('cacold', v, link, time.time(), exp, N_SET, 'C-a cold boot')
    v.stop(); disconnect(v)
    return verdict('C-a', not eq, 'the hash check went %s; fsck clean %s' % ('RED as it must' if not eq else 'GREEN: a finding about the harness', fok))
def cb():
    """C-b (HARNESS SELF-CHECK): the polite stop asked BEFORE the path is closed: the gate must refuse and nothing is stopped"""
    ev = {}; v, at, n, link, vm, exp = prepare('cb', 'cb')
    ev['hv_pid'] = vm.p.pid; ev['mm'] = majmin('/dev/' + n); ev['kdisc0'] = ev['kdisc1'] = kdisc_count(v.nqn)
    ok = order_gate(v, ev, 'C-b: the stop asked while the guest runs on the device')
    log('C-b the gate', 'OK (did NOT refuse)' if ok else 'REFUSED; the volume process is alive:', v.p.poll() is None)
    close_path(vm, v, n, {}); v.stop()
    return verdict('C-b', not ok, 'the order gate %s' % ('refused to go on' if not ok else 'did NOT refuse'))
if __name__ == '__main__':
    row = sys.argv[1]
    try: globals()[row]()
    except NotJudged as e: log('ROW VERDICT', row, 'NOT JUDGED', e)
