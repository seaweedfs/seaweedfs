# The demonstration driver: one microVM's whole life on a 1.2 named volume, acts 1 to 8, one run.
# Runs as root (in the kit's Lima guest on a Mac, on the host on Linux), beside s2drv.py and s3drv.py (imported,
# unchanged, for their helpers: the store, the volume process, the host path, the hypervisor, the order gate, the
# image, the set checks, the kept decision's process). Usage: python3 -u demo.py FIRECRACKER_BINARY OUT_DIR
# Hosts: H1 = this machine; H2 and H3 = one private mount namespace each, with its own /run/sw-block (the product's
# host lock directory) and its own data directory, and their own --server-id (s2, s3). One machine, three stand-in
# hosts. Every volume process runs with --chunk-snapshot-schedule off; the checkpoint timer stays at its default.
# Decisions: the vmpair package: keptd (MakeKeptLabel, DecideKept) for act 4; decide.cli op pair (Decide) for acts
# 5 and 6; act 7 boots cold, so no clone decision is used.
import os, sys, json, time, re, subprocess, hashlib, shlex
FC, OUT = sys.argv[1], sys.argv[2]
sys.argv = [sys.argv[0], 'demo']                      # s3drv reads its kind from argv; none of its rows runs here
sys.path.insert(0, '/srv/vm/s1'); import s3drv as M3
D, S = M3.D, M3.S
DECIDE = os.environ.get('DECIDE', '/srv/vm/opt/demo/decide.cli'); D.DECIDE = DECIDE
S.FC = FC                                               # the hypervisor binary: a parameter
os.makedirs(OUT + '/sets', exist_ok=True)
RUN = time.strftime('%m%d%H%M', time.gmtime()); NAME = 'demo' + RUN
ROOT = '%s/demo-%s' % (D.SW, RUN)
log = D.log

# ---- the timeline and the commands ----
TLF = open(OUT + '/timeline.txt', 'a')
def utc(t=None):
    t = time.time() if t is None else t
    return time.strftime('%Y-%m-%dT%H:%M:%S', time.gmtime(t)) + '.%03dZ' % int(t % 1 * 1000)
def TL(act, text):
    line = '%s  act %s  %s' % (utc(), act, text); TLF.write(line + '\n'); TLF.flush(); log('TIMELINE ' + line)
CMDS = []
def note(kind, cmd): CMDS.append((kind, cmd))
_sh = S.sh
ASRUN = []; CUR = [0]
def sh(cmd, check=False):
    p = _sh(cmd, check)
    if cmd.startswith('sw-block ') or 'weed ' in cmd:
        if cmd.startswith('sw-block '): note('cli', cmd)
        last = ((p.stdout or '').strip().splitlines() or [''])[-1] or ((p.stderr or '').strip().splitlines() or [''])[-1]
        ASRUN.append({'act': CUR[0], 'at': utc(), 'cmd': cmd, 'exit': p.returncode, 'answer': last[:600]})
    return p
S.sh = D.sh = M3.sh = sh
_status_raw = D.Vol.status_raw
def status_raw(s): note('http', 'GET http://<status-addr>/status/durable?volume=N'); return _status_raw(s)
D.Vol.status_raw = status_raw
_ctl = M3.ctl
def ctl(v, path, body=None):
    note('http', ('POST ' if body else 'GET ') + 'http://<status-addr>' + path.split('?')[0] + (' body ' + json.dumps(sorted(body)) if body else '')); return _ctl(v, path, body)
M3.ctl = ctl
def write_commands():
    by = {}
    for kind, c in CMDS:
        if kind in ('cli', 'server'):
            t = shlex.split(c); head = []
            for x in t:
                if x.startswith('--'): break
                head.append(x)
            flags = sorted(set(x.split('=')[0] for x in t if x.startswith('--')))
            by.setdefault(' '.join(head), [set(), c])[0].update(flags)
        else: by.setdefault(c, [set(), c])
    with open(OUT + '/commands.txt', 'w') as f:
        f.write('# every product command and flag this run used, once each (values elided; one example line each)\n')
        for k in sorted(by):
            f.write('%s %s\n    e.g. %s\n' % (k, ' '.join(sorted(by[k][0])), by[k][1]))
        f.write('\n# AS RUN, in order: act | time | exit | the command exactly as run | its answer line\n')
        f.write('# [5] = one of the five commands not confirmed by a run (create, start by name, detach, claim on a fresh root, delete)\n')
        f.write('# QS = a line of the quick start on ONE host (store up, create, start, checkpoint, polite stop, start again by name)\n')
        first_start = first_cut = True
        for e in ASRUN:
            c, a = e['cmd'], e['act']; tags = []
            if 'named-create' in c or 'named-delete' in c or ' detach ' in c: tags.append('[5]')
            if c.startswith('blockvolume') and '--at' in c and a in (1, 7, 9): tags.append('[5] start by name')
            if c.startswith('blockvolume') and '--at' in c and a == 5: tags.append('[5] claim on a fresh root')
            qs = (a == 0 and 'weed ' in c) or (a == 1 and ('named-create' in c or c.startswith('blockvolume'))) or (a == 9 and (c.startswith('blockvolume') or 'kill -TERM' in c or 'named-restore-show' in c))
            if a == 3 and ' cut ' in c and first_cut: qs = True; first_cut = False
            if qs: tags.append('QS')
            f.write('act %s | %s | exit %s | %s %s\n    answer: %s\n' % (a, e['at'], e['exit'], ' '.join(tags) + ' |' if tags else '|', c, e['answer']))
        f.write('\n# QS, the guest and host side (not product commands), as run: attach  nvme connect -t tcp -a 127.0.0.1 -s PORT -n NQN | '
                'a file with fsync (in the guest)  dd if=/dev/urandom of=/run/d/FILE bs=65536 count=1 conv=fsync | '
                'read back (in the guest)  mount -o ro /dev/vdb /run/d; sha256sum FILE\n')

# ---- the stand-in hosts ----
PORT = {'H1': 4600, 'H2': 4610, 'H3': 4620, 'c1': 4630, 'c2': 4640}
def vol(host, name):
    D.ROWPORT[host] = PORT[host]; v = D.Vol(host); v.name = name
    v.nqn = 'nqn.2026-12.lab.local:%s-%s-%d' % (name, host.lower(), os.getpid()); v.host = host; return v
def start_on(server, v, at, root, restore=None):
    """D.Vol.start, schedule off; on H2/H3 inside a private mount namespace with its own /run/sw-block"""
    real = D.subprocess.Popen
    def pop(args, **k):
        if args and args[0] == 'blockvolume':
            args = [server if a == 's1' and args[i - 1] == '--server-id' else a for i, a in enumerate(args)]
            note('server', ' '.join(args))
            if server != 's1':
                args = ['unshare', '-m', '--propagation', 'private', 'sh', '-c',
                        'mount -t tmpfs demo-%s /run/sw-block && exec "$@"' % server, 'sh'] + args
                log('STAND-IN HOST', server, '(mount namespace, own /run/sw-block): exec', ' '.join(args))
        return real(args, **k)
    D.subprocess.Popen = pop
    try: ok = v.start(at, root, restore=restore, sched_off=True)
    finally: D.subprocess.Popen = real
    srv = [x for x in CMDS if x[0] == 'server'][-1][1]
    ans = [l.strip() for l in open(v.logf, errors='replace') if '"phase":"nvme-listening"' in l or 'exiting status' in l][-1:] or ['(no serving line; process exit %s)' % v.p.poll()]
    ASRUN.append({'act': CUR[0], 'at': utc(), 'cmd': srv, 'exit': 'serving' if ok else v.p.poll(), 'answer': ans[0][:600]}); return ok
LASTCUT = {}
def timer_note(v, act):
    """a timer checkpoint that happened since the last command cut is printed (the timer stays at its default)"""
    if v.p is None or v.p.poll() is not None: return
    c = M3.status_parts(v).get('LastCutNs')
    if c and LASTCUT.get(v.status_addr) not in (None, c):
        TL(act, 'a TIMER checkpoint happened on %s (completed at %s)' % (v.host, utc(c / 1e9)))
    if c: LASTCUT[v.status_addr] = c
def cut(v, act, what):
    timer_note(v, act); t = time.time(); p = v.cut()
    try: a = json.loads(p.stdout.strip().splitlines()[-1])
    except Exception: a = {}
    up = (a.get('stats') or {}).get('uploadedBytes'); rec = D.show(v.name) or {}
    LASTCUT[v.status_addr] = M3.status_parts(v).get('LastCutNs')
    log('CUT', what, 'exit', p.returncode, 'answer (whole)', p.stdout.strip(), p.stderr.strip()[-300:])
    TL(act, '%s: checkpoint by command, exit %d, uploaded %s bytes, cut position %s, record generation %s position %s (%.2f s)'
       % (what, p.returncode, up, a.get('cutLSN'), rec.get('gen'), rec.get('position'), time.time() - t))
    return p.returncode == 0 and bool(a), up, a.get('cutLSN'), rec

# ---- guest data ----
def write_named(vm, prefix, n, bs):
    vm.run('i=1; while [ $i -le %d ]; do dd if=/dev/urandom of=/run/d/%s_$i bs=%d count=1 conv=fsync status=none; i=$((i+1)); done; sync' % (n, prefix, bs), 'W' + prefix)
def keep(vm, setname, what):
    """the set's hashes read by the guest and kept OUTSIDE it, in OUT/sets, before any act tests them"""
    allh = D.read_set(vm, what); mine = [l for l in allh if l.split()[1].startswith(setname.lower() + '_')]
    open('%s/sets/%s.sha256' % (OUT, setname), 'w').write('\n'.join(mine) + '\n'); return mine
def kept(setname): return [l for l in open('%s/sets/%s.sha256' % (OUT, setname)).read().splitlines() if l]
def polite_stop(v, act):
    pid = v.p.pid; rc, reason = v.stop()
    tail = [l.strip() for l in open(v.logf, errors='replace') if 'exiting' in l or 'stop_covered' in l or 'named_detached' in l][-1:] or ['']
    ASRUN.append({'act': CUR[0], 'at': utc(), 'cmd': 'kill -TERM <pid of blockvolume> (polite stop; pid %d)' % pid, 'exit': rc, 'answer': tail[0][:600]})
    TL(act, 'polite stop of %s: exit %s %s' % (v.host, rc, reason)); return rc, reason
def check_sets(got, names, what):
    ok = True
    for s in names:
        exp = kept(s); r = D.contains_ok(got, exp, len(exp), '%s %s' % (what, s)); ok = ok and r
    return ok
def ls(vm, tag):
    vm.run('echo L-BEGIN; ls /run/d; echo L-END', 'LS' + tag); return (vm.out_between('L-BEGIN', 'L-END') or '').split()
def gate_after(vm, v, n, act, killed):
    ev = {}; D.close_path(vm, v, n, ev, killed=killed); return D.order_gate(v, ev, 'act %s' % act)
def gate_after_shutdown(vm, v, n, act):
    """the guest was already shut down from inside: the rest of the path closed, then the same gate"""
    ev = {'hv_pid': vm.p.pid, 'hv_exit': vm.p.returncode, 'mm': D.majmin('/dev/' + n)}; S.fsync_node(n)
    ev['kdisc0'] = D.kdisc_count(v.nqn); D.disconnect(v); ev['kdisc1'] = D.kdisc_count(v.nqn)
    return D.order_gate(v, ev, 'act %s' % act)
def pair(label, v, holder, conn_new, old_ctrls, what):
    req = {'op': 'pair', 'label': label, 'way': 'C', 'holder': holder, 'sealed_gen': (label or {}).get('Gen', 0),
           'claim_log': open(v.logf, errors='replace').read()}
    req.update(D.observe(v, conn_new, old_ctrls)); d = D.cli(req, what); return d

R = {}
def verdict(act, ok, number, shown, why=''):
    R[act] = {'verdict': 'PASS' if ok else 'RED', 'number': number, 'shown': shown, 'why': why}
    TL(act, 'VERDICT %s | %s | %s %s' % (R[act]['verdict'], number, shown, why)); return ok

# ---- the acts ----
def act1(st):
    TL(1, 'START create a named thin volume of 2 GiB, start it on H1, connect')
    t0 = time.time(); v = st['v'] = vol('H1', NAME); a = v.create(2 << 30)
    if not start_on('s1', v, a['id'] + ',1', ROOT + '/h1'): raise SystemExit('act 1: the volume did not serve')
    n = D.connect(v); t1 = time.time(); size = int(open('/sys/block/%s/size' % n).read()) * 512
    st.update(n=n, link=D.V + '/demo.link'); D.setlink(st['link'], '/dev/' + n); LASTCUT[v.status_addr] = M3.status_parts(v).get('LastCutNs')
    TL(1, 'volume %s id %s, node /dev/%s of %d bytes' % (v.name, a['id'], n, size))
    return verdict(1, size == 2 << 30, 'create to device node %.2f s' % (t1 - t0), 'a node of %d bytes (declared %d)' % (size, 2 << 30))
def act2(st):
    TL(2, 'START boot a microVM on the node (Writeback, through a link the driver owns), mkfs, write S1')
    vm = st['vm'] = D.boot('d2', st['link']); vm.run('mkfs.ext4 -q -F /dev/vdb && mount /dev/vdb /run/d', 'MKFS')
    t = vm.run('dd if=/dev/urandom of=/run/d/s1_1 bs=65536 count=1 conv=fsync status=none', 'W1FIRST'); w = t - vm.t
    TL(2, 'first completed guest write %.2f s after the hypervisor started (mkfs and mount included)' % w)
    vm.run('i=2; while [ $i -le 100 ]; do dd if=/dev/urandom of=/run/d/s1_$i bs=65536 count=1 conv=fsync status=none; i=$((i+1)); done; sync', 'W1')
    s1 = keep(vm, 'S1', 'act 2 S1'); got = D.read_set(vm, 'act 2 read back')
    return verdict(2, len(s1) == 100 and check_sets(got, ['S1'], 'act 2'), 'boot to first guest write %.2f s' % w, 'S1: %d files read back by the guest' % len(s1))
def act3(st):
    TL(3, 'START checkpoint by command, write S2, checkpoint again')
    v, vm = st['v'], st['vm']; ok1, up1, p1, r1 = cut(v, 3, 'checkpoint 1')
    write_named(vm, 's2', 10, 4096); keep(vm, 'S2', 'act 3 S2')
    ok2, up2, p2, r2 = cut(v, 3, 'checkpoint 2')
    ok = ok1 and ok2 and up1 is not None and up2 is not None and up2 < up1
    return verdict(3, ok, 'uploaded %s then %s bytes; position %s then %s' % (up1, up2, p1, p2), 'both committed: %s; the second uploads less: %s' % (ok1 and ok2, up2 is not None and up1 is not None and up2 < up1))
def act4(st):
    TL(4, 'START sleep and wake on the same host: the volume process stays')
    v, vm, n = st['v'], st['vm'], st['n']
    K = M3.Keptd(); pr, pid, sta = M3.proc(v.p.pid)
    srv = K.call({'op': 'serving', 'status': v.status_raw(), 'log': open(v.logf, errors='replace').read(), 'name': v.name, 'pid': pid, 'start': sta}, 'act 4 serving process')
    if 'serving' not in srv: raise SystemExit('act 4: the serving process could not be recorded')
    h = D.snap(vm, 'A4'); old_mm = D.majmin('/dev/' + n); old_ctrls = D.controllers(v.nqn) or []
    TL(4, 'guest frozen, paused, memory image written (sha256 %s...)' % h[:12])
    if not gate_after(vm, v, n, 4, True): raise SystemExit('act 4: the order gate refused')
    TL(4, 'the hypervisor process ended; host path closed; volume process pid %d still serving' % v.p.pid)
    t_lab = time.time(); smp = M3.sample(v); lab = K.call(dict(op='label', **smp), 'act 4 MakeKeptLabel')
    if not lab.get('label_written'): raise SystemExit('act 4: no label, false %s' % lab.get('false'))
    st['lab4pair'] = D.cli({'op': 'label', 'show': smp['show'], 'sealed': False, 'image_read': smp['image_read'], 'image_sha': smp['image_sha'],
                            'size_bytes': v.size[0], 'block_size': v.size[1]}, 'act 4 the same moment in the pairing form (kept for act 5)').get('label')
    TL(4, 'kept label issued')
    okc, up, p, rec = cut(v, 4, 'checkpoint while the VM sleeps')
    D.pin_minor(old_mm); n2 = D.connect(v); t_conn = time.time(); TL(4, 'new connection: node /dev/%s' % n2)
    conn_new = lambda now: bool(now) and all(D.CONN_AT.get(c, 0) > t_lab for c in now)
    def dec(what):
        now = D.controllers(v.nqn); o = M3.sample(v)
        o.update(host_read=now is not None, conn_new=bool(now) and conn_new(now), old_alive=any(c in (now or []) and c not in D.GONE for c in old_ctrls))
        return K.call(dict(op='decide', **o), 'act 4 ' + what)
    d1 = dec('decision 1'); TL(4, 'kept decision 1: %s, false %s' % ('RESUME' if d1.get('resume') else 'REFUSE', d1.get('false')))
    if not d1.get('resume'): raise SystemExit('act 4: decision 1 refused')
    D.setlink(st['link'], '/dev/' + n2); b, why = D.load('A4', st['link'], n2)
    if not b: raise SystemExit('act 4: ' + why)
    d2 = dec('decision 2'); TL(4, 'kept decision 2: %s, false %s' % ('RESUME' if d2.get('resume') else 'REFUSE', d2.get('false')))
    if not d2.get('resume'): b.p.kill(); b.end(); raise SystemExit('act 4: decision 2 refused')
    t_r = time.time(); D.api(b, 'PATCH', '/vm', {'state': 'Resumed'}); D.first_io(b, t_r, 'act 4 resume to first I/O'); t_io = time.time()
    b.run('fsfreeze -u /run/d', 'THAWED'); got = D.read_set(b, 'act 4 after wake'); same = check_sets(got, ['S1', 'S2'], 'act 4')
    write_named(b, 's3', 10, 65536); keep(b, 'S3', 'act 4 S3'); errs = D.io_errors(b)
    st.update(vm=b, n=n2); timer_note(v, 4)
    n8 = lambda d: '%d of 8' % (8 - len(d.get('false') or [])) if 'resume' in d else 'none'
    return verdict(4, d1.get('resume') and d2.get('resume') and same and not errs and okc, 'wake %.3f s (new connection to first guest I/O)' % (t_io - t_conn),
                   'decisions %s and %s; S1, S2 equal %s; errors %s' % (n8(d1), n8(d2), same, bool(errs)))
def act5(st):
    TL(5, 'START move with the memory image: H1 -> H2')
    v, vm, n = st['v'], st['vm'], st['n']
    h = D.snap(vm, 'A5'); old_mm = D.majmin('/dev/' + n); old_ctrls = D.controllers(v.nqn) or []
    if not gate_after(vm, v, n, 5, True): raise SystemExit('act 5: the order gate refused')
    t_det = time.time(); rc, ans, prc = v.detach(); rec = D.show(v.name) or {}
    seal = ans.get('sealed'); seq = seal == '%s,%s' % (rec.get('id'), rec.get('gen'))
    TL(5, 'DETACH exit %s: the seal (id,version) %s; the record reads %s,%s; equal %s; process exit %s' % (rc, seal, rec.get('id'), rec.get('gen'), seq, prc))
    if rc != 0 or not seq: raise SystemExit('act 5: the detach did not confirm or the seal is not the record')
    lab5 = st['lab5'] = D.make_label(v, True, h)
    if not lab5: raise SystemExit('act 5: no label')
    v2 = st['v2'] = vol('H2', v.name)
    if not start_on('s2', v2, seal, ROOT + '/h2'): raise SystemExit('act 5: the claim on H2 did not serve')
    TL(5, 'claimed and started by name on H2 on a fresh directory (pid %d)' % v2.p.pid)
    D.pin_minor(old_mm); n2 = D.connect(v2); TL(5, 'new connection on H2: node /dev/%s' % n2)
    conn_new = lambda now: bool(now) and all(D.CONN_AT.get(c, 0) > v2.t_start for c in now)
    da = pair(st.get('lab4pair'), v2, 's2/r1', conn_new, old_ctrls, 'act 5 REFUSED ATTEMPT: the OLD label (act 4)')
    old_ref = da.get('resume') is False
    TL(5, 'the old label (act 4): %s, false terms %s; nothing loaded' % ('REFUSED' if old_ref else 'NOT REFUSED', da.get('false')))
    d1 = pair(lab5, v2, 's2/r1', conn_new, old_ctrls, 'act 5 decision 1 (true label)')
    TL(5, 'the true label, decision 1: %s, false %s' % ('RESUME' if d1.get('resume') else 'REFUSE', d1.get('false')))
    if not d1.get('resume'): raise SystemExit('act 5: decision 1 refused')
    D.setlink(st['link'], '/dev/' + n2); b, why = D.load('A5', st['link'], n2)
    if not b: raise SystemExit('act 5: ' + why)
    d2 = pair(lab5, v2, 's2/r1', conn_new, old_ctrls, 'act 5 decision 2 (true label)')
    TL(5, 'the true label, decision 2: %s, false %s' % ('RESUME' if d2.get('resume') else 'REFUSE', d2.get('false')))
    if not d2.get('resume'): b.p.kill(); b.end(); raise SystemExit('act 5: decision 2 refused')
    t_r = time.time(); D.api(b, 'PATCH', '/vm', {'state': 'Resumed'}); D.first_io(b, t_r, 'act 5 resume to first I/O'); t_io = time.time()
    b.run('fsfreeze -u /run/d', 'THAWED'); got = D.read_set(b, 'act 5 after wake on H2'); same = check_sets(got, ['S1', 'S2', 'S3'], 'act 5')
    write_named(b, 's4', 10, 65536); keep(b, 'S4', 'act 5 S4'); errs = D.io_errors(b)
    st.update(vm=b, n=n2); LASTCUT[v2.status_addr] = M3.status_parts(v2).get('LastCutNs')
    return verdict(5, old_ref and d1.get('resume') and d2.get('resume') and same and not errs, 'detach to first guest I/O on H2 %.3f s' % (t_io - t_det),
                   'old label refused %s (false %s); true label passed twice; S1-S3 equal %s; errors %s' % (old_ref, da.get('false'), same, bool(errs)))
def act6(st):
    TL(6, 'START the host is lost: H2 dies, restore on H3 (never held it)')
    v2, vm, n = st['v2'], st['vm'], st['n']
    okc, up, p, rec = cut(v2, 6, 'checkpoint on H2 after S4')
    write_named(vm, 's5', 10, 65536); keep(vm, 'S5', 'act 6 S5 (no checkpoint after it)'); TL(6, 'S5 written and synced by the guest; NO checkpoint taken')
    old_ctrls = D.controllers(v2.nqn) or []
    vm.p.kill(); vm.p.wait(); v2.p.kill(); v2.p.wait()
    TL(6, 'FENCE: kill -9 of the hypervisor (exit %s) and of H2\'s volume process (exit %s)' % (vm.p.returncode, v2.p.returncode))
    lost = ROOT + '/h2-lost-moved-aside-%d' % int(time.time()); os.rename(ROOT + '/h2', lost)
    TL(6, 'H2\'s data directory moved out of reach (renamed; nothing starts from it again)')
    D.disconnect(v2); TL(6, 'the host\'s initiator disconnected from the dead H2 target')
    t_sh = time.time(); p = sh('sw-block ops chunk named-restore-show --name %s --chunk-filer %s' % (v2.name, D.FILER))
    log('RESTORE SHOW (whole, kept):', p.stdout, p.stderr); r = json.loads(p.stdout.strip().splitlines()[-1])
    TL(6, 'SHOW: record id %s gen %s history %s holder %s position %s' % (r.get('id'), r.get('gen'), r.get('history'), r.get('holder'), r.get('position')))
    v3 = st['v3'] = vol('H3', v2.name); t_res = time.time()
    if not start_on('s3', v3, None, ROOT + '/h3', restore=('%s,%s,%s' % (r['id'], r['gen'], r['history']), r['holder'])):
        raise SystemExit('act 6: the restore on H3 did not serve')
    TL(6, 'RESTORE on H3 serving (pid %d)' % v3.p.pid); n3 = D.connect(v3); TL(6, 'new connection on H3: node /dev/%s' % n3)
    conn_new = lambda now: bool(now) and all(D.CONN_AT.get(c, 0) > v3.t_start for c in now)
    dm = pair(st['lab5'], v3, 's3/r1', conn_new, old_ctrls, 'act 6 the memory image of act 5 offered')
    img_ref = dm.get('resume') is False
    TL(6, 'the memory image of act 5 offered to the decision: %s, false terms %s' % ('REFUSED' if img_ref else 'NOT REFUSED', dm.get('false')))
    D.setlink(st['link'], '/dev/' + n3); c = D.boot('d6', st['link']); w = D.first_io(c, t_res, 'act 6 restore to first guest read'); t_io = time.time()
    c.run('echo F-BEGIN; e2fsck -fn /dev/vdb; echo FSCK-EXIT=$?; echo F-END', 'FSCK1', 300); f1 = c.out_between('F-BEGIN', 'F-END') or ''
    c.run('mount /dev/vdb /run/d && umount /run/d', 'REPLAY')
    c.run('echo F-BEGIN; e2fsck -fn /dev/vdb; echo FSCK-EXIT=$?; echo F-END', 'FSCK2', 300); f2 = c.out_between('F-BEGIN', 'F-END') or ''
    rc1, rc2 = re.findall(r'FSCK-EXIT=(\d+)', f1), re.findall(r'FSCK-EXIT=(\d+)', f2)
    TL(6, 'cold boot on H3: fsck before mount exit %s; mount (journal replay if any); fsck after exit %s' % (rc1, rc2))
    c.run('mount /dev/vdb /run/d', 'MNT'); got = D.read_set(c, 'act 6 after restore'); s14 = check_sets(got, ['S1', 'S2', 'S3', 'S4'], 'act 6')
    s5 = kept('S5'); there = [l for l in s5 if l in got]; names = [l.split()[1] for l in got if l.split()[1].startswith('s5_')]
    TL(6, 'S5 after the restore: %d of %d files present with their written content; S5 names present: %s' % (len(there), len(s5), names or 'none'))
    TL(6, 'S5 missing is the STATED promise: a restore gives the last checkpoint; writes after it are given up')
    errs = D.io_errors(c); st.update(vm=c, n=n3)
    replay_only = rc2 == ['0'] and (rc1 == ['0'] or 'recover' in f1.lower() or 'journal' in f1.lower())
    return verdict(6, img_ref and s14 and replay_only and not errs, 'restore command to first guest read on H3 %.3f s' % w,
                   'act-5 image refused %s; S1-S4 equal %s; fsck %s/%s; S5 present %d of %d' % (img_ref, s14, rc1, rc2, len(there), len(s5)))
def act7(st):
    TL(7, 'START fork: shut down, detach, publish, two clones, two microVMs at once')
    v3, c, n = st['v3'], st['vm'], st['n']
    D.shutdown(c); TL(7, 'guest shut down from inside')
    if not gate_after_shutdown(c, v3, n, 7): raise SystemExit('act 7: the order gate refused')
    rc, ans, prc = v3.detach(); seal = ans.get('sealed'); TL(7, 'DETACH on H3 exit %s: the seal %s' % (rc, seal))
    if rc != 0 or not seal: raise SystemExit('act 7: the detach did not confirm')
    p = sh('sw-block ops chunk named-publish --name %s --at %s --chunk-filer %s' % (v3.name, seal, D.FILER))
    TL(7, 'PUBLISH exit %d: %s' % (p.returncode, p.stdout.strip().splitlines()[-1][:200] if p.stdout.strip() else p.stderr.strip()[-200:]))
    if p.returncode != 0: raise SystemExit('act 7: the publish was refused')
    clones = {}
    for cn in ('c1', 'c2'):
        nm = '%s-%s' % (v3.name, cn); t0 = time.time()
        q = sh('sw-block ops chunk named-start-from --name %s --image %s --chunk-filer %s' % (nm, v3.name, D.FILER))
        a = json.loads(q.stdout.strip().splitlines()[-1]) if q.returncode == 0 else {}
        TL(7, 'START-FROM %s exit %d: new id %s' % (nm, q.returncode, a.get('id')))
        if q.returncode != 0: raise SystemExit('act 7: start-from refused for ' + cn)
        cv = vol(cn, nm); cv.id = a['id']
        if not start_on('s1', cv, '%s,%s' % (a['id'], a['gen']), ROOT + '/' + cn): raise SystemExit('act 7: clone %s did not serve' % cn)
        cn_ = D.connect(cv); link = '%s/demo-%s.link' % (D.V, cn); D.setlink(link, '/dev/' + cn_)
        clones[cn] = {'v': cv, 'n': cn_, 'link': link, 't0': t0}; TL(7, 'clone %s serving on H1, node /dev/%s' % (cn, cn_))
    for cn, k in clones.items(): k['vm'] = S.VM('d7' + cn, S.cfg(k['link'], 'Writeback'))
    TL(7, 'two microVMs started at once')
    ok = True
    for cn, k in clones.items():
        k['vm'].wait('S0 READY'); k['w'] = D.first_io(k['vm'], k['t0'], 'act 7 %s start-from to first guest read' % cn)
        k['vm'].run('mount /dev/vdb /run/d', 'MNT'); got = D.read_set(k['vm'], 'act 7 ' + cn); k['ok'] = check_sets(got, ['S1', 'S2', 'S3', 'S4'], 'act 7 ' + cn)
        k['vm'].run('dd if=/dev/urandom of=/run/d/own_%s bs=65536 count=1 conv=fsync status=none; sync' % cn, 'OWN')
    for cn, k in clones.items():
        k['ls'] = ls(k['vm'], cn); other = 'own_c2' if cn == 'c1' else 'own_c1'
        k['sep'] = ('own_' + cn) in k['ls'] and other not in k['ls']; k['errs'] = D.io_errors(k['vm'])
        TL(7, 'clone %s: S1-S4 equal %s; its own file present, the other clone\'s absent: %s' % (cn, k['ok'], k['sep']))
        ok = ok and k['ok'] and k['sep'] and not k['errs']
    st['clones'] = clones
    return verdict(7, ok, 'start-from to first guest read: c1 %.2f s, c2 %.2f s' % (clones['c1']['w'], clones['c2']['w']), 'both read S1-S4; each own file absent in the other')
def act8(st):
    TL(8, 'START delete clone c2; c1 unharmed')
    k1, k2 = st['clones']['c1'], st['clones']['c2']; v = k2['v']
    D.shutdown(k2['vm']); TL(8, 'c2\'s microVM shut down')
    if not gate_after_shutdown(k2['vm'], v, k2['n'], 8): raise SystemExit('act 8: the order gate refused')
    r0 = D.show(v.name) or {}
    p0 = sh('sw-block ops chunk named-delete --chunk-filer %s --chunk-path %s --name %s --at %s,%s' % (D.FILER, D.CPATH, v.name, r0.get('id'), r0.get('gen')))
    TL(8, 'DELETE c2 while its process is LIVE (at the record %s,%s): exit %d: %s' % (r0.get('id'), r0.get('gen'), p0.returncode, ((p0.stdout + p0.stderr).strip().splitlines() or [''])[-1][:300]))
    rc, ans, prc = v.detach(); seal = ans.get('sealed'); TL(8, 'DETACH c2 exit %s: the seal %s' % (rc, seal))
    p = sh('sw-block ops chunk named-delete --chunk-filer %s --chunk-path %s --name %s --at %s' % (D.FILER, D.CPATH, v.name, seal))
    log('DELETE c2 answer (whole):', p.stdout, p.stderr)
    TL(8, 'DELETE c2 exit %d: %s' % (p.returncode, (p.stdout.strip().splitlines() or [''])[-1][:300]))
    s = sh('sw-block ops chunk named-restore-show --name %s --chunk-filer %s' % (v.name, D.FILER)); last = (s.stdout.strip().splitlines() or [''])[-1]
    TL(8, 'what is left of c2 (its record): %s' % last[:300])
    deleted = p.returncode == 0 and 'DELETED' in p.stdout and 'deleted' in last.lower()
    vm = k1['vm']; got = D.read_set(vm, 'act 8 c1 again'); s14 = check_sets(got, ['S1', 'S2', 'S3', 'S4'], 'act 8 c1')
    errs = D.io_errors(vm); D.shutdown(vm); TL(8, 'c1 read S1-S4 again: equal %s; shut down' % s14)
    S.fsync_node(k1['n']); D.disconnect(k1['v']); n2 = D.connect(k1['v']); D.setlink(k1['link'], '/dev/' + n2)
    vc = D.boot('d8cold', k1['link']); vc.run('echo F-BEGIN; e2fsck -fn /dev/vdb; echo FSCK-EXIT=$?; echo F-END', 'FSCK', 300)
    rc_ = re.findall(r'FSCK-EXIT=(\d+)', vc.out_between('F-BEGIN', 'F-END') or ''); vc.run('umount /run/d 2>/dev/null; true', 'U'); os.write(vc.w, b'reboot -f\n'); vc.end()
    TL(8, 'cold fsck of c1 on a new connection: exit %s' % rc_)
    srs, reason = polite_stop(k1['v'], 8); D.disconnect(k1['v']) if D.controllers(k1['v'].nqn) else None
    st['c1stop'] = srs
    return verdict(8, deleted and s14 and not errs and rc_ == ['0'], '-', 'c2 deleted, its record kept: %s; c1 S1-S4 equal %s; c1 cold fsck %s' % (deleted, s14, rc_))

def qs_tail(st):
    """AFTER the acts, not one of the eight: the quick start's last steps on ONE host: c1, stopped
    politely at the end of act 8, is started again by name on the same host and directory; a file is read back."""
    TL(9, 'START after the acts (the tail): start c1 again by name on H1, read a file back')
    k1 = st['clones']['c1']; v = k1['v']
    if st.get('c1stop') != 0: raise SystemExit('the polite stop of c1 did not exit 0')
    at = D.cur_at(v.name); t0 = time.time()
    if not start_on('s1', v, at, ROOT + '/c1'): raise SystemExit('the start by name of c1 did not serve')
    n = D.connect(v); D.setlink(k1['link'], '/dev/' + n); vm = D.boot('d9', k1['link']); w = D.first_io(vm, t0, 'start by name to first guest read')
    vm.run('mount -o ro /dev/vdb /run/d', 'MNT'); got = D.read_set(vm, 'after the restart by name')
    own = [l for l in got if l.split()[1] == 'own_c1']; s1 = check_sets(got, ['S1'], 'restart by name')
    vm.run('umount /run/d', 'U'); os.write(vm.w, b'reboot -f\n'); vm.end(); S.fsync_node(n); D.disconnect(v)
    rc, reason = polite_stop(v, 9)
    TL(9, 'after the start by name: own_c1 present %s, S1 equal %s; start to first read %.2f s; stopped again exit %s' % (bool(own), s1, w, rc))
    R['qs'] = {'verdict': 'PASS' if own and s1 and rc == 0 else 'RED', 'number': 'start by name to first guest read %.2f s' % w, 'shown': 'own_c1 present %s, S1 equal %s' % (bool(own), s1), 'why': ''}

ACTS = [act1, act2, act3, act4, act5, act6, act7, act8]
def main():
    log('DEMO DRIVER sha256', hashlib.sha256(open(__file__, 'rb').read()).hexdigest(), '| s2drv', hashlib.sha256(open('/srv/vm/s1/s2drv.py', 'rb').read()).hexdigest(),
        '| s3drv', hashlib.sha256(open('/srv/vm/s1/s3drv.py', 'rb').read()).hexdigest(), '| decide.cli', hashlib.sha256(open(DECIDE, 'rb').read()).hexdigest(),
        '| keptd.cli', hashlib.sha256(open(M3.KEPTD, 'rb').read()).hexdigest(), '| hypervisor', FC, hashlib.sha256(open(FC, 'rb').read()).hexdigest())
    busy = sh('pgrep -ax blockvolume; pgrep -ax %s' % os.path.basename(FC)[:15]).stdout.strip()
    if busy: log('NOT A CLEAN STATE: processes running:', busy); raise SystemExit(2)
    D.store_up(); os.makedirs(ROOT, exist_ok=True)
    TL(0, 'RUN %s begins: one machine, three stand-in hosts (H2 and H3 are mount namespaces); hypervisor %s' % (NAME, FC))
    st = {}; stopped = None
    for i, f in enumerate(ACTS, 1):
        if stopped:
            R[i] = {'verdict': 'NOT RUN', 'number': '-', 'shown': '', 'why': 'the state after act %d does not allow it' % stopped}; TL(i, 'NOT RUN: ' + R[i]['why']); continue
        t0 = time.time(); CUR[0] = i
        try: f(st)
        except (SystemExit, D.NotJudged, Exception) as e:
            R[i] = {'verdict': 'RED', 'number': '-', 'shown': '', 'why': 'stopped: %s' % e}; TL(i, 'RED: %s' % e); stopped = i
        R[i]['start'], R[i]['end'] = utc(t0), utc()
    CUR[0] = 9
    if not stopped:
        try: qs_tail(st)
        except (SystemExit, D.NotJudged, Exception) as e: R['qs'] = {'verdict': 'RED', 'number': '-', 'shown': '', 'why': str(e)}; TL(9, 'RED: %s' % e)
    TL(0, 'RUN ends')
    json.dump(R, open(OUT + '/results.json', 'w'), indent=1); write_commands()
if __name__ == '__main__':
    try: main()
    finally:
        try: write_commands()
        except Exception as e: log('commands.txt not written', e)
