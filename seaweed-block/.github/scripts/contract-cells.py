"""The filer contract's disposition per cell, read from the go test -v log of
the real-filer integration run and checked against the declared cell set
(the contractCells table of core/frontend/chunkstore/contract_suite_test.go).

Each declared cell is
  PASS        its terminal line says PASS
  FAIL        its terminal line says FAIL
  UNKNOWN     it skipped: the cell could not show its row (such as E9 on a
              release whose master retries an unplaceable assign until the
              deadline)
  INCOMPLETE  it started (=== RUN) and no terminal line was read
  MISSING     no trace of it in the log
and a terminal line for a name the table does not declare is UNDECLARED.
Only a cell's own terminal line counts (an inner subtest is not a cell), by
its full name, so interleaved records settle correctly.

The suite's own PASS and go's exit status never stand for every cell
passing: "every contract cell PASS" is printed only when every declared
cell is PASS. The table goes to the job summary. A skip does not fail the
step; lost evidence does (INCOMPLETE, MISSING or UNDECLARED, or a suite run
with no cell line), and so does a table that declares no cell.

  contract-cells.py --cells contract_suite_test.go INTEGRATION.log
"""
import argparse
import os
import re
import sys

SUITE = 'TestIntegration_FilerContract_Weed'
CELL = re.compile(r'^\s*--- (PASS|FAIL|SKIP): ' + SUITE + r'/([^/\s]+) \(')
SUITE_LINE = re.compile(r'^--- (PASS|FAIL|SKIP): ' + SUITE + r' \(')
RUN = re.compile(r'^=== (RUN|CONT|PAUSE)\s+' + SUITE + r'/([^/\s]+)\s*$')
TABLE_START = re.compile(r'^var contractCells = \[\]contractCell\{')
TABLE_ROW = re.compile(r'^\s*\{"([A-Za-z0-9_]+)",')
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


def main(argv):
    ap = argparse.ArgumentParser()
    ap.add_argument('--cells', required=True, help='the Go file holding the contractCells table')
    ap.add_argument('log')
    a = ap.parse_args(argv)
    names = declared(a.cells)
    if not names:
        print('filer contract: no declared contract cell in %s: the cells cannot be qualified' % a.cells)
        return 1
    with open(a.log, encoding='utf-8', errors='replace') as f:
        lines = f.read().splitlines()
    terminal, started, reasons, suite, current = {}, set(), {}, None, None
    for line in lines:
        m = RUN.match(line)
        if m:
            started.add(m.group(2))
            current = m.group(2)
            continue
        m = CELL.match(line)
        if m:
            terminal[m.group(2)] = {'PASS': 'PASS', 'FAIL': 'FAIL', 'SKIP': 'UNKNOWN'}[m.group(1)]
            current = None
            continue
        m = SUITE_LINE.match(line)
        if m:
            suite = m.group(1)
            current = None
            continue
        if current and line.startswith('    ') and current not in reasons and '.go:' in line:
            reasons[current] = line.strip()
    if suite is None and not terminal and not started:
        print('filer contract: the suite did not run in this log (nothing to qualify)')
        return 0
    if not terminal:
        print('filer contract: the suite reported %s but no contract cell line was read: the cells are not qualified'
              % (suite or 'nothing'))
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
        print('filer contract: evidence lost for %s: the log does not settle every declared cell' % ', '.join(lost))
        return 1
    return 0


if __name__ == '__main__':
    sys.exit(main(sys.argv[1:]))
