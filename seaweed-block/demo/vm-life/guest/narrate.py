# Narration of one demo run, for a reader at the terminal. PRINTING ONLY: it reads the demo driver's log as it is
# written (stdin) and prints, per act: a header, every product command as run with its answer, the block (the
# volume's record as `show` prints it, its local directory, NVMe target and NQN, the device node and size), the VM
# state at each change, and the act's time. The only thing it runs itself is the read-only `show` and a read of a
# device's size in /sys. The driver and what the acts do are unchanged.
import sys, re, json, subprocess, time, datetime

FILER = '127.0.0.1:18888'
HOST = {'s1': 'H1', 's2': 'H2', 's3': 'H3'}
ACT = {
    '1': 'Create a named thin volume of 2 GiB, start its volume process on host H1, connect it as an NVMe disk. '
         'The volume lives by name in the store, not on one machine.',
    '2': 'Boot a microVM on that disk, make a file system, write 100 files (set S1). A normal VM on a 1.2 volume.',
    '3': 'Two checkpoints by command, with set S2 written between them. A checkpoint uploads what changed to the '
         'store; the second uploads less.',
    '4': 'Sleep and wake on the same host: freeze the guest, pause it, write its memory image, end the hypervisor, '
         'then resume from the image. The volume process keeps serving; a kept label proves the image still fits the disk.',
    '5': 'Move to host H2 with the memory image: detach seals the volume on H1, H2 claims it by name on a fresh '
         'directory, the VM resumes there. An out-of-date image (from act 4) is refused.',
    '6': 'Host H2 is lost (killed; set S5 written after the last checkpoint). Restore on H3, which never held the '
         'volume, from the last checkpoint, and cold boot. S5 is gone, as promised; everything checkpointed is there.',
    '7': 'Publish the volume once and start two independent copies, c1 and c2. Each sees the published data; '
         'each one\'s own writes stay its own.',
    '8': 'Retire copy c2: a delete while it is live is refused; after a detach it is deleted and its record kept. '
         'Copy c1 is unharmed.',
    '9': 'After the acts: stop copy c1 politely, start it again by name, read a file back.',
}
VMSTATE = [
    (re.compile(r'^START (\S+) pid (\d+) .*--config-file'), lambda m: 'VM %s: hypervisor started (pid %s), booting' % m.groups()),
    (re.compile(r'^START (\S+) pid (\d+) '), lambda m: 'VM %s: hypervisor started (pid %s), empty, waiting for a memory image' % m.groups()),
    (re.compile(r'^API (\S+) PATCH /vm \{"state": "Paused"\}'), lambda m: 'VM %s: paused' % m.group(1)),
    (re.compile(r'^API (\S+) PATCH /vm \{"state": "Resumed"\}'), lambda m: 'VM %s: resumed, running' % m.group(1)),
    (re.compile(r'^API (\S+) PUT /snapshot/create .*"mem_file_path": "([^"]+)"'), lambda m: 'VM %s: memory image written (%s)' % m.groups()),
    (re.compile(r'^API (\S+) PUT /snapshot/load '), lambda m: 'VM %s: memory image loaded (vCPUs not running yet)' % m.group(1)),
    (re.compile(r'^GUEST (\S+) mkfs'), lambda m: 'VM %s: running; makes a file system on its data disk and mounts it' % m.group(1)),
    (re.compile(r'^GUEST (\S+) .*fsfreeze -f'), lambda m: 'VM %s: file system frozen from inside the guest' % m.group(1)),
    (re.compile(r'^GUEST (\S+) .*fsfreeze -u'), lambda m: 'VM %s: file system thawed, writing again' % m.group(1)),
    (re.compile(r'^GUEST (\S+) mount /dev/vdb /run/d && umount'), lambda m: 'VM %s: cold booted; mounts its disk (journal replay if any)' % m.group(1)),
    (re.compile(r'^GUEST (\S+) .*reboot'), lambda m: 'VM %s: shut down' % m.group(1)),
    (re.compile(r'^ORDER STEP hypervisor process ended, pid (\d+)'), lambda m: 'VM: hypervisor process ended (pid %s)' % m.group(1)),
    (re.compile(r'^END (\S+)'), lambda m: 'VM %s: hypervisor ended' % m.group(1)),
]
T0 = {}; CUR = ['0']; LASTSHOW = {}

def tsec(ts):
    return datetime.datetime.strptime(ts, '%Y-%m-%dT%H:%M:%S.%fZ').timestamp()

def card(r, why):
    name = r.get('name'); key = (r.get('state'), r.get('gen'), r.get('holder'), r.get('epoch'))
    if LASTSHOW.get(name) == key: return
    LASTSHOW[name] = key
    out('      BLOCK %s (%s), as show prints it: id %s | state %s | holder %s | epoch %s | generation %s | position %s'
        % (name, why, r.get('id'), r.get('state'), r.get('holder'), r.get('epoch'), r.get('gen'), r.get('position')))

def out(s=''):
    sys.stdout.write(s + '\n'); sys.stdout.flush()

def trim(s, n=400):
    s = s.strip(); return s if len(s) <= n else s[:n] + ' ...(%d more characters; whole answer in run.log)' % (len(s) - n)

def show(name, why):
    try:
        p = subprocess.run(['sw-block', 'ops', 'chunk', 'named-restore-show', '--name', name, '--chunk-filer', FILER],
                           capture_output=True, text=True, timeout=15)
        r = json.loads(p.stdout.strip().splitlines()[-1])
    except Exception as e:
        out('      BLOCK %s: show did not answer (%s)' % (name, e)); return
    card(r, why)

def flag(cmd, f):
    m = re.search(r'%s[ =](\S+)' % re.escape(f), cmd); return m.group(1) if m else '-'

def devsize(node):
    try: return int(open('/sys/block/%s/size' % node).read()) * 512
    except Exception: return '-'

for raw in sys.stdin:
    line = raw.rstrip('\n')
    m = re.match(r'^\s*[0-9.]+ [0-9:]+Z (.*)$', line)
    if not m: continue
    body = m.group(1)
    if body.startswith('TIMELINE '):
        t = body[9:]; mm = re.match(r'(\S+)\s+act (\d+)\s+(.*)$', t)
        if not mm: continue
        ts, act, text = mm.groups()
        if text.startswith('START '):
            CUR[0] = act; T0[act] = tsec(ts)
            out(''); out('=' * 100)
            out('ACT %s  %s  %s' % (act if act != '9' else 'tail', ts, text[6:]))
            out('  ' + ACT.get(act, ''))
            out('=' * 100)
        elif 'VERDICT' in text:
            out('  >> %s   (act took %.1f s)' % (text, tsec(ts) - T0.get(act, tsec(ts))))
        elif act == '0':
            out(''); out('### ' + text)
        else:
            out('  > ' + text)
        continue
    if body.startswith('SH '):
        cmd, _, ans = body[3:].partition(' -> exit ')
        if cmd.startswith(('sw-block', 'nvme connect', 'nvme disconnect', 'cd /srv/sw && (nohup weed')):
            rc, _, a = ans.partition(' ')
            if cmd.startswith('cd /srv/sw'): out('    (the store, SeaweedFS: master, volume server and filer, started once for all the acts)')
            out('    $ ' + cmd + ('    (a test fixture of the driver: it holds a device number; not a volume)' if ':s2hold' in cmd else ''))
            if ' named-restore-show ' in cmd:
                r = dict((k, v.strip('"')) for k, v in re.findall(r'"(name|id|state|gen|holder|epoch|position|size_bytes)":("[^"]*"|\d+)', a))
                if r.get('name') and r.get('gen'): card(r, 'read by the act'); continue
            out('      exit %s: %s' % (rc, trim(a) or '(no output)'))
            if cmd.startswith('sw-block') and ' named-create ' in cmd:
                show(flag(cmd, '--name'), 'just created')
            elif cmd.startswith('sw-block') and (' cut ' in cmd or ' detach ' in cmd or ' named-delete ' in cmd or ' named-publish ' in cmd or ' named-start-from ' in cmd):
                n = flag(cmd, '--volume') if (' cut ' in cmd or ' detach ' in cmd) else flag(cmd, '--name')
                show(n, 'after this command')
        continue
    if body.startswith('VOLUME START '):
        mm = re.match(r'VOLUME START (\S+) pid (\d+) schedule off (.*)$', body)
        if mm:
            name, pid, cmd = mm.groups()
            out('    $ ' + cmd)
            out('      volume process pid %s on host %s | local directory %s | NVMe target %s | NQN %s'
                % (pid, {'h2': 'H2', 'h3': 'H3'}.get(flag(cmd, '--durable-root').rstrip('/').split('/')[-1], 'H1'), flag(cmd, '--durable-root'),
                   flag(cmd, '--nvme-listen'), flag(cmd, '--nvme-subsysnqn')))
        continue
    if body.startswith('VOLUME SERVING '):
        mm = re.match(r'VOLUME SERVING (\S+) after (\S+) s, incarnation (\S+)', body)
        if mm:
            out('      serving after %s s, incarnation %s' % (mm.group(2), mm.group(3))); show(mm.group(1), 'now serving')
        continue
    if body.startswith('VOLUME DETACH '):
        out('      detach answer: ' + trim(body.split(' answer ', 1)[-1], 300)); continue
    if body.startswith('VOLUME '):
        out('      ' + trim(body[7:], 300)); continue
    if body.startswith('STAND-IN HOST '):
        out('      (host %s is a private mount namespace with its own /run/sw-block)' % HOST.get(body.split()[2], body.split()[2])); continue
    if body.startswith('CONNECT '):
        mm = re.match(r'CONNECT (\S+) controllers \[([^\]]*)\] node (\S+) (\S+)', body)
        if mm:
            out('      DEVICE /dev/%s (%s bytes, %s) for %s' % (mm.group(3), devsize(mm.group(3)), mm.group(4), mm.group(1)))
        continue
    if body.startswith('DISCONNECTED '):
        out('      disconnected: ' + body.split(' controllers ')[0][13:] + ' (device gone)'); continue
    if body.startswith('RENAME (one rename) '):
        out('      the VM\'s disk link now points at ' + body.split(' -> ')[-1]); continue
    for rx, f in VMSTATE:
        mm = rx.match(body)
        if mm: out('    [vm] ' + f(mm)); break
    else:
        if body.startswith(('DECISION ', 'KEPTD decide ', 'KEPTD label ')):
            mm = re.search(r'"false":\s*(null|\[[^\]]*\])', body)
            out('    [decision] ' + trim(body.split(' {')[0], 160) + ('  false terms: ' + mm.group(1) if mm else ''))
        elif body.startswith(('A4 STEP 2', 'A5 STEP 2')):
            out('    [vm] ' + body[10:])
        elif body.startswith('ORDER GATE '):
            out('    [order gate] ' + body.split('|', 1)[-1].strip())
        elif body.startswith('MEASURED '):
            out('    [time] ' + body[9:])
