"""The filer contract's disposition per cell, settled from the go test -json
events of the real-filer integration run and checked against the declared
cell set (the contractCells table of
core/frontend/chunkstore/contract_suite_test.go).

A cell is the event Test "TestIntegration_FilerContract_Weed/<name>" of the
chunkstore package; only its Action settles it, never Output text, so a
t.Log line that prints a result is no result. Each declared cell is
  PASS        its terminal event is pass
  FAIL        its terminal event is fail
  UNKNOWN     its terminal event is skip: the cell could not show its row
              (such as E9 on a release whose master retries an unplaceable
              assign until the deadline)
  INCOMPLETE  it has a run event and no terminal event
  MISSING     it has no event
and a terminal event for a name the table does not declare is UNDECLARED.
An inner subtest is not a cell.

The event file is the job's (record-go-test.sh appends every run to it):
--since-byte names where this run's events begin. Lines that are not
events are skipped. No event of the suite since then is NO EVIDENCE, a
failure: the recorder appended nothing or the suite did not run.

The suite's own pass and go's exit status never stand for every cell
passing: "every contract cell PASS" is printed only when every declared
cell is PASS. The table goes to the job summary. A skip does not fail the
step; lost evidence does (INCOMPLETE, MISSING or UNDECLARED, or a suite run
with no cell event), and so does a table that declares no cell.

  contract-cells.py --cells contract_suite_test.go [--since-byte N] go-test.json
"""
import argparse
import json
import os
import re
import sys

SUITE = 'TestIntegration_FilerContract_Weed'
PACKAGE = 'github.com/seaweedfs/seaweed-block/core/frontend/chunkstore'
TABLE_START = re.compile(r'^var contractCells = \[\]contractCell\{')
TABLE_ROW = re.compile(r'^\s*\{"([A-Za-z0-9_]+)",')
TERMINAL = {'pass': 'PASS', 'fail': 'FAIL', 'skip': 'UNKNOWN'}
LOST = ('INCOMPLETE', 'MISSING', 'UNDECLARED')


def declared(path):
    """The cell names of the contractCells table, in order."""
    names, inside = [], False
    with open(path, encoding='utf-8', errors='replace') as f:
        for line in f:
            if not inside:
                inside = bool(TABLE_START.match(line))
                continue
            if line.strip() == '}':
                break
            m = TABLE_ROW.match(line)
            if m:
                names.append(m.group(1))
    return names


def read_events(path, since, package):
    """This run's events of the suite in the package."""
    with open(path, 'rb') as f:
        f.seek(since)
        text = f.read().decode('utf-8', errors='replace')
    out = []
    for line in text.splitlines():
        try:
            e = json.loads(line)
        except ValueError:
            continue
        if not isinstance(e, dict) or e.get('Package') != package:
            continue
        t = e.get('Test')
        if isinstance(t, str) and (t == SUITE or t.startswith(SUITE + '/')):
            out.append(e)
    return out


def main(argv):
    ap = argparse.ArgumentParser()
    ap.add_argument('--cells', required=True, help='the Go file holding the contractCells table')
    ap.add_argument('--since-byte', type=int, default=0, help='where this run begins in the event file')
    ap.add_argument('--package', default=PACKAGE)
    ap.add_argument('events', help='the go test -json event file')
    a = ap.parse_args(argv)
    names = declared(a.cells)
    if not names:
        print('filer contract: no declared contract cell in %s: the cells cannot be qualified' % a.cells)
        return 1
    terminal, started, reasons, suite = {}, set(), {}, None
    for e in read_events(a.events, a.since_byte, a.package):
        t, act = e['Test'], e.get('Action')
        if t == SUITE:
            if act in TERMINAL:
                suite = act
            elif suite is None:
                suite = 'started'
            continue
        name = t[len(SUITE) + 1:]
        if '/' in name:
            continue                      # an inner subtest is not a cell
        if act == 'run':
            started.add(name)
        elif act in TERMINAL:
            terminal[name] = TERMINAL[act]
        elif act == 'output' and name not in reasons and '.go:' in (e.get('Output') or ''):
            reasons[name] = e['Output'].strip()
    if suite is None and not terminal and not started:
        print('filer contract: NO EVIDENCE: no event of %s in %s since byte %d (the recorder appended nothing, or the suite '
              'did not run): the %d declared cells are not qualified' % (SUITE, a.events, a.since_byte, len(names)))
        return 1
    if not terminal:
        print('filer contract: the suite reported %s but no contract cell ended: the cells are not qualified' % (suite or 'nothing'))
        return 1
    cells = {}
    for n in names:
        cells[n] = terminal.get(n) or ('INCOMPLETE' if n in started else 'MISSING')
    for n in sorted(set(terminal) - set(names)):
        cells[n] = 'UNDECLARED'
    order = names + sorted(set(cells) - set(names))
    passed = sum(1 for n in names if cells[n] == 'PASS')
    if passed == len(names) and len(cells) == len(names):
        head = 'filer contract: every contract cell PASS (%d)' % passed
    else:
        bad = ['%s %s' % (n, cells[n]) for n in order if cells[n] != 'PASS']
        head = 'filer contract: not every contract cell passed (%d of %d declared PASS; %s); the suite reported %s' % (
            passed, len(names), ', '.join(bad), suite or 'nothing')
    print(head)
    for n in order:
        row = '%s %s' % (n, cells[n])
        if cells[n] != 'PASS' and n in reasons:
            row += '  (%s)' % reasons[n]
        print('  ' + row)
    summary = os.environ.get('GITHUB_STEP_SUMMARY')
    if summary:
        with open(summary, 'a', encoding='utf-8') as f:
            f.write('\n### %s\n\n| cell | disposition |\n|---|---|\n' % head.replace('filer contract: ', 'Filer contract: '))
            for n in order:
                f.write('| %s | %s |\n' % (n, cells[n]))
    lost = [n for n in order if cells[n] in LOST]
    if lost:
        print('filer contract: evidence lost for %s: the events do not settle every declared cell' % ', '.join(lost))
        return 1
    return 0


if __name__ == '__main__':
    sys.exit(main(sys.argv[1:]))
