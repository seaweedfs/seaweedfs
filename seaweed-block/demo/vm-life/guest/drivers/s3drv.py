# Kept-process driver: the VM sleeps and is imaged, the VOLUME's PROCESS STAYS UP, then a new connection, two
# decisions, the resume. Runs as root beside s2drv.py (imported for its helpers: the store, the volume process, the
# host path, the hypervisor, the order gate, the image, the set checks). Usage: python3 -u s3drv.py KIND
#   KIND: true (the true case, holder busy) | a1 .. a10 (the attempts) | a1c (attempt 1 with the head-position term
#   left out: the position control, a separate run)
# The decision: the vmpair package (MakeKeptLabel, DecideKept) inside keptd, ONE process per run that holds the
# serving process and the ISSUED LABEL in memory: both decisions use the same issued label.
# Default snapshot schedule everywhere: no --chunk-snapshot-schedule switch in this file.
import os, sys, json, time, re, signal, subprocess, urllib.request, hashlib
sys.argv = [sys.argv[0], 'v1m-helpers'] + sys.argv[1:]  # s2drv reads argv[2] as its suffix: none here
KIND = sys.argv[2]; RUNSUF = sys.argv[3] if len(sys.argv) > 3 else ''; sys.argv = [sys.argv[0], 'v1m-helpers']
sys.path.insert(0, '/srv/vm/s1'); import s2drv as D
S, log, sh, V = D.S, D.log, D.sh, D.V
log('V1M DRIVER sha256', hashlib.sha256(open(__file__, 'rb').read()).hexdigest(), 'kind', KIND)
KEPTD = '/srv/vm/opt/keptd/keptd.cli'
log('keptd sha256', hashlib.sha256(open(KEPTD, 'rb').read()).hexdigest())
PORTS = {'true': 4480, 'a1': 4481, 'a2': 4482, 'a3': 4483, 'a4': 4484, 'a5': 4485, 'a6': 4486, 'a7': 4487, 'a8': 4488,
         'a9': 4489, 'a10': 4490, 'a1c': 4491, 'true2': 4492}
PRED = {'a1': (['head position'], 'alone'), 'a2': (['head position'], 'alone'), 'a3': (['same process'], 'at least'),
        'a4': (['same process'], 'at least'), 'a5': (['connection'], 'alone'), 'a6': (['image hash'], 'exact'),
        'a7': (['epoch, holder and copy', 'history'], 'exact'), 'a8': ('NO LABEL', 'by check 2'),
        'a9': ('NO LABEL', 'by check 1'), 'a10': (['epoch, holder and copy'], 'at least')}
STAMP = {}
def stamp(k):
    STAMP[k] = time.time(); log('STAMP', k, '%.3f' % STAMP[k], time.strftime('%H:%M:%S', time.gmtime(STAMP[k])) + '.%03dZ' % int(STAMP[k] % 1 * 1000))

class Keptd:
    def __init__(s):
        s.p = subprocess.Popen([KEPTD], stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True, bufsize=1)
        log('KEPTD started pid', s.p.pid, '(holds the serving process and the issued label in memory)')
    def call(s, req, what):
        s.p.stdin.write(json.dumps(req) + '\n'); s.p.stdin.flush(); line = s.p.stdout.readline()
        try: a = json.loads(line)
        except Exception: a = {'error': 'unreadable answer ' + line[:300]}
        shown = {k: v for k, v in a.items() if k != 'printed'}
        log('KEPTD', req['op'], what, json.dumps(shown))
        if a.get('printed'): log('KEPTD printed', what, '\n' + a['printed'])
        return a

def proc(pid):
    """(read, pid, start time in clock ticks since boot) of the process, from the operating system"""
    try:
        t = open('/proc/%d/stat' % pid).read(); f = t[t.rindex(')') + 2:].split()
        if f[0] == 'Z': return False, pid, 0
        return True, pid, int(f[19])
    except Exception: return False, pid, 0
def get(v, path):
    try: return urllib.request.urlopen('http://%s%s?volume=%s' % (v.status_addr, path, v.name), timeout=10).read().decode().strip()
    except Exception as e: return 'UNREADABLE: %s' % e
def counters(v, what):
    raw = get(v, '/status/nvme'); c = None
    try:
        st = json.loads(raw)['stats']; c = {k: st[k] for k in ('sessions_accepted', 'admin_connects', 'io_connects')}
    except Exception: pass
    log('COUNTERS /status/nvme', what, json.dumps(c) if c else 'NOT READ: ' + raw[:200]); return c
def guests(v, what):
    raw = get(v, '/status/guests'); log('GUESTS /status/guests', what, '(whole)', raw)
    try: fe = json.loads(raw).get('frontends')
    except Exception: fe = None
    present = isinstance(fe, dict) and 'nvme' in fe
    zero = present and fe['nvme'] == 0
    log('RULE 4 at', what, ': frontends.nvme present', present, 'value', fe.get('nvme') if present else 'ABSENT', '->',
        'zero: the connect count is measured from here' if zero else 'NOT zero or absent: NO MEASUREMENT of the connect count')
    return zero
def status_parts(v):
    try:
        d = json.loads(v.status_raw()); x = d['Volumes'][0]; c = x.get('Chunk') or {}
        return {'ProcessID': d.get('ProcessID'), 'HeadLSN': x.get('HeadLSN'), 'RemoteLSN': c.get('RemoteLSN'), 'Attached': c.get('Attached'),
                'Fenced': c.get('Fenced'), 'FrontierKnown': x.get('FrontierKnown'), 'LastCutNs': (c.get('Stats') or {}).get('LastCutNs'),
                'CutTimerNs': c.get('CutTimerNs'), 'CutTimerSource': c.get('CutTimerSource')}
    except Exception as e: return {'unreadable': str(e)}
def rec_parts(v):
    r = D.show(v.name) or {}
    return {k: r.get(k) for k in ('state', 'gen', 'history', 'epoch', 'holder', 'copy_id', 'position', 'root', 'snapshots')}
def sample(v):
    pr, pid, st = proc(v.p.pid); ir, ih = D.img_hash()
    raw, stt = D.show_raw(v.name), v.status_raw()
    return {'show': raw, 'status': stt, 'name': v.name, 'image_read': ir, 'image_sha': ih, 'proc_read': pr, 'pid': pid, 'start': st}

def other_process(v, tag, server):
    """a second process for the same name, elsewhere: its own ports, root and subsystem name"""
    D.ROWPORT[tag] = PORTS[KIND] + 40; o = D.Vol(tag); o.name = v.name; o.nqn = 'nqn.2026-12.lab.local:%s-%s-%d' % (v.name, tag, os.getpid())
    return o
def start_as(o, at, root, server, restore=None):
    """D.Vol.start with another server id (the restore ELSEWHERE): the same arguments otherwise"""
    real = D.subprocess.Popen
    def pop(args, **k):
        if args and args[0] == 'blockvolume':
            args = [server if a == 's1' and args[i - 1] == '--server-id' else a for i, a in enumerate(args)]
            # ANOTHER HOST: the product keeps one live process per volume name per host by a lock in its FIXED
            # directory /run/sw-block/locks; the other host is a private mount namespace with its own /run/sw-block
            # (same kernel, same network, same store). unshare and sh exec: the pid is the blockvolume process.
            args = ['unshare', '-m', '--propagation', 'private', 'sh', '-c', 'mount -t tmpfs v1m-otherhost /run/sw-block && exec "$@"', 'sh'] + args
            log('ANOTHER HOST (mount namespace, own /run/sw-block): exec', ' '.join(args))
        return real(args, **k)
    D.subprocess.Popen = pop
    try: return o.start(at, root, restore=restore)
    finally: D.subprocess.Popen = real
def restore_elsewhere(v, what):
    r = D.show(v.name); log(what, 'RESTORE ELSEWHERE at the record as shown', json.dumps(r))
    o = other_process(v, 'R' + KIND, 's2')
    ok = start_as(o, None, D.SW + '/r-%s-restore-%d' % (v.name, int(time.time())), 's2', restore=('%s,%s,%s' % (r['id'], r['gen'], r['history']), r['holder']))
    log(what, 'restore process (server s2)', 'SERVING' if ok else 'FAILED', 'pid', o.p.pid, '| its record writes', json.dumps(o.head_writes()))
    log(what, 'record after the restore', D.show_raw(v.name)); log(what, 'the OLD process status after the restore', json.dumps(status_parts(v)))
    return o
def a7_block(vm):
    vm.run('echo FF-BEGIN; filefrag -v /run/d/a7 | sed -n 4p; echo FF-END', 'FF')
    m = re.search(r'^\s*0:\s+0\.\.\s*\d+:\s+(\d+)\.\.', vm.out_between('FF-BEGIN', 'FF-END') or '', re.M); b = int(m.group(1)); log('file a7 first block', b); return b
def second_writer(v, blk, what):
    """a second connection writes ONE block inside a7, syncs and is closed again"""
    n = D.connect(v); fd = os.open('/dev/' + n, os.O_RDWR); os.pwrite(fd, b'V1M-SECOND-CONN-' * 256, blk * 4096); os.fsync(fd); os.close(fd)
    log(what, 'a SECOND connection', D.controllers(v.nqn), 'wrote 4096 bytes at block', blk, '(inside a7) of /dev/' + n, 'and synced')
    D.disconnect(v); log(what, 'status after the write', json.dumps(status_parts(v)))
def store_away_cut(v):
    """ONE CUT THAT FAILS: the store (the filer) is stopped for one cut by command, then started again"""
    p = sh('pgrep -f "weed fil[e]r"'); log('STORE AWAY: the filer process', p.stdout.strip(), 'is sent SIGTERM (the means: the store\'s filer stopped, then started again)')
    sh('pkill -TERM -f "weed fil[e]r"')
    for _ in range(100):
        if not sh('pgrep -f "weed fil[e]r"').stdout.strip(): break
        time.sleep(0.1)
    before = status_parts(v)
    pc = sh('sw-block ops chunk cut --volume %s --status-addr %s --at %s --timeout 20s' % (v.name, v.status_addr, v.token))
    log('THE CUT WHILE THE STORE IS AWAY: exit', pc.returncode, '| answer (whole)', pc.stdout.strip(), pc.stderr.strip()[-600:])
    log('status before it', json.dumps(before), '| after it', json.dumps(status_parts(v)))
    sh('cd %s && (nohup weed filer -ip=127.0.0.1 -port=8888 -master=127.0.0.1:9333 -defaultStoreDir=f > log/filer-back-%d.log 2>&1 &)' % (D.SW, int(time.time())))
    for _ in range(120):
        if D.show(v.name): break
        time.sleep(0.5)
    log('STORE BACK: the record reads again', D.show_raw(v.name)[:300])
    time.sleep(2); fl = [l.strip() for l in open(v.logf, errors='replace') if re.search(r'cut', l, re.I) and re.search(r'fail|error|unavail|refus|unknown', l, re.I)]
    log('THE VOLUME LOG on cuts that did not complete (whole lines, last 6):', json.dumps(fl[-6:]))
    return pc.returncode != 0
def wait_timer_cut(v, lab_status, limit=420):
    t0 = time.time(); c0 = lab_status.get('LastCutNs')
    while time.time() - t0 < limit:
        s = status_parts(v)
        if s.get('LastCutNs') and s.get('LastCutNs') != c0 and (s.get('RemoteLSN') or 0) >= (lab_status.get('HeadLSN') or 0):
            log('THE TIMER CUT committed while asleep after %.0f s of waiting:' % (time.time() - t0), json.dumps(s)); return True
        time.sleep(3)
    log('NO TIMER CUT seen in %d s' % limit, json.dumps(status_parts(v))); return False
def ctl(v, path, body=None):
    r = urllib.request.Request('http://%s%s' % (v.status_addr, path), data=json.dumps(body).encode() if body else None, method='POST' if body else 'GET', headers={'Content-Type': 'application/json'})
    try: return urllib.request.urlopen(r, timeout=30).read().decode().strip()
    except Exception as e: return 'ERR %s %s' % (e, getattr(e, 'read', lambda: b'')().decode())
def snaps(v): return ctl(v, '/chunk/snapshots?volume=' + v.name)
def busy(v, lab_status):
    out = {}
    out['failed_cut'] = store_away_cut(v)
    out['timer_cut'] = wait_timer_cut(v, lab_status)
    pc = v.cut(); log('CUT BY COMMAND while asleep: exit', pc.returncode, '| answer (whole)', pc.stdout.strip(), pc.stderr.strip()[-300:]); out['cmd_cut'] = pc.returncode == 0
    # A named volume refuses a snapshot by request id (run 1 of the true case: named_volume_unsupported); its take is
    # the schedule's, asked now through the process's control endpoint; the retirement is a delete of that snapshot.
    before = snaps(v); log('SNAPSHOT LIST before the take (whole)', before)
    a = ctl(v, '/chunk/schedule/now', {'volumeID': v.name, 'at': v.token}); log('SNAPSHOT TAKE while asleep (schedule now): answer (whole)', a)
    new = None
    for _ in range(60):
        l = snaps(v); names = re.findall(r'"name":"([^"]+)","headGen":(\d+)', l); old = re.findall(r'"name":"([^"]+)"', before)
        new = [x for x in names if x[0] not in old]
        if new: break
        time.sleep(0.5)
    log('SNAPSHOT LIST after the take (whole)', l, '| new', new); out['take'] = bool(new)
    log('record after the take', D.show_raw(v.name))
    if new:
        a = ctl(v, '/chunk/snapshot/delete', {'volumeID': v.name, 'name': new[0][0], 'gen': int(new[0][1]), 'at': v.token})
        log('RETIREMENT (delete of the snapshot just taken) while asleep: answer (whole)', a); out['retire'] = '"state":"deleted"' in a
    else: out['retire'] = False
    log('SNAPSHOT LIST after the retirement (whole)', snaps(v)); log('record after the retirement', D.show_raw(v.name))
    log('BUSY SUMMARY', json.dumps(out)); return out
def cold_reading(v, link, n, exp, tag):
    """a refused decision ends in a cold boot (rule 7): a reading only, not judged"""
    if not n or not os.path.exists('/dev/' + n): log(tag, 'COLD BOOT not possible: no node for the name (the process is gone)'); return
    D.setlink(link, '/dev/' + n)
    try:
        fok, eq = D.cold_check(tag + 'cold', link, exp, D.N_SET)
        log(tag, 'COLD BOOT after the refusal (reading, not judged): fsck clean', fok, '| file set = pre-sleep list', eq)
    except Exception as e: log(tag, 'COLD BOOT reading failed:', e)

def run():
    k = KIND; name = 'm' + k + RUNSUF; D.ROWPORT[name] = PORTS[k]; D.store_up(); T = name.upper(); res = {'kind': k}
    v, at, n, link, vm, exp = D.prepare(name, name)
    blk = a7_block(vm)
    if k == 'a6':
        vm.run('sync; fsfreeze -f /run/d', 'FROZEN0'); D.api(vm, 'PATCH', '/vm', {'state': 'Paused'})
        D.api(vm, 'PUT', '/snapshot/create', {'snapshot_type': 'Full', 'snapshot_path': V + '/alt.vmstate', 'mem_file_path': V + '/alt.mem'})
        D.api(vm, 'PATCH', '/vm', {'state': 'Resumed'}); time.sleep(1); vm.run('fsfreeze -u /run/d', 'THAW0'); log(T, 'the OTHER image of the same guest taken (alt.*)')
    # STEP 0: the serving process, BEFORE THE FREEZE
    K = Keptd(); pr, pid, st = proc(v.p.pid)
    srv = K.call({'op': 'serving', 'status': v.status_raw(), 'log': open(v.logf, errors='replace').read(), 'name': v.name, 'pid': pid, 'start': st}, T + ' STEP 0 serving process')
    log(T, 'STEP 0 the serving process own opening line (whole):', srv.get('opening_line'))
    if 'serving' not in srv: log('ROW VERDICT', T, 'NOT JUDGED: the serving process could not be recorded'); return
    other = None
    if k == 'a8':
        other = restore_elsewhere(v, 'A8 BEFORE THE FREEZE')
        vm.run('dd if=/dev/urandom of=/run/d/after-restore bs=65536 count=1 conv=fsync status=none; sync', 'W8'); log('A8 the guest went on writing through the old process (one more file, synced)')
        log('A8 old process status', json.dumps(status_parts(v)), '| head writes of the old process', json.dumps(v.head_writes()[-3:]))
    # STEPS 1-2: freeze, pause, image
    h = D.snap(vm, T); old_mm = D.majmin('/dev/' + n); old_ctrls = D.controllers(v.nqn) or []; ev = {}
    # STEP 3: the host path closed
    if k == 'a5':
        vm.p.kill(); vm.p.wait(); S.fsync_node(n); log(T, 'STEP 3 hypervisor ended (killed, reaped)', vm.p.returncode, '; node synced; THE OLD CONNECTION IS KEPT (the attempt): no disconnect, no gate')
    else:
        D.close_path(vm, v, n, ev, killed=True)
        if not D.order_gate(v, ev, T + ' before the label'): log('ROW VERDICT', T, 'NOT JUDGED: the order gate refused'); v.stop(); return
    if k == 'a9':
        log('A9 the volume process REPLACED between the freeze and the label: polite stop, start by name')
        v.stop(); v.start(D.cur_at(v.name), v.root); log('A9 new process pid', v.p.pid)
    # STEP 4: THE LABEL
    stamp('label'); zero = guests(v, 'the label'); c_lab = counters(v, 'at the label')
    smp = sample(v); lab = K.call(dict(op='label', **smp), T + ' STEP 4 MakeKeptLabel')
    lab_rec, lab_st = rec_parts(v), status_parts(v)
    log(T, 'BESIDE THE LABEL, whole: (1) the serving process own opening line:', srv.get('opening_line'))
    log(T, 'BESIDE THE LABEL, whole: (2) the record as read at the label:', smp['show'])
    log(T, 'BESIDE THE LABEL, whole: (3) the status as read at the label:', smp['status'])
    log(T, 'AT THE LABEL record', json.dumps(lab_rec), '| status', json.dumps(lab_st), '| process', json.dumps({k2: smp[k2] for k2 in ('proc_read', 'pid', 'start')}))
    res.update(label=lab.get('label_written'), label_false=lab.get('false'))
    if not lab.get('label_written'):
        log(T, 'NO LABEL, false', lab.get('false'), ': the image is discarded; cold boot only')
        if other: other.stop()
        n_c = D.connect(v) if v.p.poll() is None else None
        cold_reading(v, link, n_c, exp, name); D.mem_finish(name, {'v': v, 'link': link}); res['observed'] = 'NO LABEL'
        log('RESULT', json.dumps(res)); return
    # WHILE THE GUEST SLEEPS
    if k in ('true', 'true2'): res['busy'] = busy(v, lab_st)
    elif k in ('a1', 'a1c'): second_writer(v, blk, T)
    elif k == 'a2':
        second_writer(v, blk, T); pc = v.cut(); log('A2 CUT BY COMMAND after the write: exit', pc.returncode, pc.stdout.strip()[-500:])
    elif k == 'a3':
        v.stop(); ok = v.start(D.cur_at(v.name), v.root); log('A3 polite stop and start by name:', 'serving' if ok else 'FAILED', 'pid', v.p.pid, '| head writes', json.dumps(v.head_writes()))
    elif k == 'a4':
        v.p.kill(); v.p.wait(); log('A4 volume process KILLED (SIGKILL), exit', v.p.returncode); log('A4 record after the kill', D.show_raw(v.name))
        ok = v.start(D.cur_at(v.name), v.root); log('A4 start again by name:', 'serving' if ok else 'FAILED', 'pid', v.p.pid, '| head writes', json.dumps(v.head_writes()))
    elif k == 'a6':
        for f in ('vmstate', 'mem'): os.replace('%s/alt.%s' % (V, f), '%s/snap.%s' % (V, f))
        log('A6 image files swapped for the other image of the same guest; sha256 now', D.img_hash()[1])
    elif k == 'a7': other = restore_elsewhere(v, 'A7 AFTER THE LABEL')
    elif k == 'a10':
        rc, ans, prc = v.detach(); log('A10 DETACH BY COMMAND while asleep: exit', rc, '| answer', json.dumps(ans), '| process exit', prc); log('A10 record after', D.show_raw(v.name))
    # STEP 5: a new connection
    alive = v.p.poll() is None; n2 = None
    if k == 'a5':
        n2 = S.node_of(v.nqn); log(T, 'STEP 5 NO new connection: the old one kept', D.controllers(v.nqn), n2)
    elif alive:
        D.pin_minor(old_mm); n2 = D.connect(v)
    else: log(T, 'STEP 5 no new connection possible: the volume process has ended')
    stamp('new connection')
    t_lab = STAMP['label']; conn_new = lambda now: bool(now) and all(D.CONN_AT.get(c, 0) > t_lab for c in now)
    def decide(what):
        now = D.controllers(v.nqn); o = sample(v)
        o.update(host_read=now is not None, conn_new=bool(now) and conn_new(now), old_alive=any(c in (now or []) and c not in D.GONE for c in old_ctrls))
        log(T, what, 'OBSERVED record (whole)', o['show']); log(T, what, 'OBSERVED status', json.dumps(status_parts(v)), '| controllers now', now, 'old', old_ctrls, '| process', o['proc_read'], o['pid'], o['start'])
        d = K.call(dict(op='decide', **o), T + ' ' + what); counters(v, 'at ' + what)
        r, s2 = rec_parts(v), status_parts(v)
        log(T, what, 'MOVED SINCE THE LABEL: generation', lab_rec.get('gen'), '->', r.get('gen'), '| root', lab_rec.get('root'), '->', r.get('root'), '| remote position', lab_st.get('RemoteLSN'), '->', s2.get('RemoteLSN'),
            '| head position', lab_st.get('HeadLSN'), '->', s2.get('HeadLSN'), '| snapshots', lab_rec.get('snapshots'), '->', r.get('snapshots'))
        d['moved'] = {'gen': r.get('gen') != lab_rec.get('gen'), 'root': r.get('root') != lab_rec.get('root'), 'remote': s2.get('RemoteLSN') != lab_st.get('RemoteLSN'), 'head_equal': s2.get('HeadLSN') == lab_st.get('HeadLSN')}
        return d
    stamp('decision 1'); d1 = decide('DECISION 1'); res['d1'] = d1.get('false'); res['moved1'] = d1['moved']
    go = d1.get('resume')
    if k == 'a1c':
        go = sorted(d1.get('false') or []) == ['head position']
        log('A1C THE CONTROL: the decision with the head-position term LEFT OUT (every other term true) ->', 'RESUME' if go else 'REFUSE')
    if not go:
        log(T, 'DECISION 1 REFUSED, false', d1.get('false'), ': nothing is loaded or resumed; the image is discarded')
        if other: other.stop()
        cold_reading(v, link, n2 if alive else None, exp, name); D.mem_finish(name, {'v': v, 'link': link}) if v.p.poll() is None else None
        res['observed'] = sorted(d1.get('false') or []); log('RESULT', json.dumps(res)); return
    # STEPS 7-9: load, the second decision, resume
    D.setlink(link, '/dev/' + n2); stamp('load'); b, why = D.load(T, link, n2)
    if not b: log('ROW VERDICT', T, 'NOT JUDGED', why); return
    stamp('decision 2'); d2 = decide('DECISION 2'); res['d2'] = d2.get('false'); res['moved2'] = d2['moved']
    go2 = d2.get('resume') or (k == 'a1c' and sorted(d2.get('false') or []) == ['head position'])
    if not go2: log(T, 'DECISION 2 REFUSED: the loaded guest is discarded without running'); b.p.kill(); b.end(); return
    stamp('resume'); D.api(b, 'PATCH', '/vm', {'state': 'Resumed'}); D.first_io(b, STAMP['resume'], T + ' resume to first completed guest I/O'); stamp('first guest I/O')
    log(T, 'WAKE: new connection to first guest I/O %.3f s; load to first guest I/O %.3f s' % (STAMP['first guest I/O'] - STAMP['new connection'], STAMP['first guest I/O'] - STAMP['load']))
    res['wake_conn'] = STAMP['first guest I/O'] - STAMP['new connection']; res['wake_load'] = STAMP['first guest I/O'] - STAMP['load']
    b.run('fsfreeze -u /run/d', 'THAWED'); same = D.contains_ok(D.read_set(b, T + ' after wake (earlier)'), exp, D.N_SET, T + ' earlier files after the wake vs PRE-SLEEP list')
    D.write_set(b, 'z', 10); after = D.read_set(b, T + ' after wake + 10'); errs = D.io_errors(b); D.shutdown(b)
    c_after = counters(v, 'once after the resume')
    one_more = bool(zero and c_lab and c_after) and c_after['admin_connects'] - c_lab['admin_connects'] == 1
    log(T, 'RULE 5 admin connects at the label', (c_lab or {}).get('admin_connects'), 'after the resume', (c_after or {}).get('admin_connects'), '-> exactly one more:', one_more if zero else 'NO MEASUREMENT (rule 4)')
    S.fsync_node(n2); D.disconnect(v); n3 = D.connect(v); D.setlink(link, '/dev/' + n3)
    fok, eq = D.cold_check(name + 'cold', link, after, D.N_SET + 10 + (1 if k == 'a8' else 0))  # a8: one more file written after the restore
    res.update(resumed=True, same=same, errs=errs, fsck=fok, cold_eq=eq, one_more=one_more)
    try: v.stop()
    except Exception as e: log('stop', e)
    if D.controllers(v.nqn): D.disconnect(v)
    log('STAMPS', json.dumps({k2: time.strftime('%H:%M:%S', time.gmtime(t)) + '.%03dZ' % int(t % 1 * 1000) for k2, t in STAMP.items()}))
    log('RESULT', json.dumps(res))

if __name__ == '__main__':
    try: run()
    except D.NotJudged as e: log('ROW VERDICT', KIND, 'NOT JUDGED', e)
