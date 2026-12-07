"""The filer contract's disposition per cell, read from the go test -v log of
the real-filer integration run: each TestIntegration_FilerContract_Weed
cell PASS, FAIL or UNKNOWN (it skipped: the cell could not show its row,
such as E9 on a release whose master retries an unplaceable assign until
the deadline). The suite's own PASS and go's exit status never stand for
every cell passing: this names each cell, says when not every cell passed,
and writes the table to the job summary. It does not fail on a skip; it
fails when the suite ran and no cell line can be read.

  contract-cells.py INTEGRATION.log
"""
import os
import re
import sys

SUITE = 'TestIntegration_FilerContract_Weed'
CELL = re.compile(r'^\s*--- (PASS|FAIL|SKIP): ' + SUITE + r'/(\S+)')
SUITE_LINE = re.compile(r'^--- (PASS|FAIL|SKIP): ' + SUITE + r'\b')
RUN = re.compile(r'^=== (?:RUN|CONT)\s+' + SUITE + r'/(\S+)')


def main(argv):
    if len(argv) != 1:
        print('usage: contract-cells.py INTEGRATION.log', file=sys.stderr)
        return 2
    with open(argv[0], encoding='utf-8', errors='replace') as f:
        lines = f.read().splitlines()
    cells, reasons, suite, current = {}, {}, None, None
    for line in lines:
        m = RUN.match(line)
        if m:
            current = m.group(1)
            continue
        m = CELL.match(line)
        if m:
            cells[m.group(2)] = {'PASS': 'PASS', 'FAIL': 'FAIL', 'SKIP': 'UNKNOWN'}[m.group(1)]
            current = None
            continue
        m = SUITE_LINE.match(line)
        if m:
            suite = m.group(1)
            current = None
            continue
        if current and line.startswith('    ') and current not in reasons and '.go:' in line:
            reasons[current] = line.strip()
    if suite is None and not cells:
        print('filer contract: the suite did not run in this log (nothing to qualify)')
        return 0
    if not cells:
        print('filer contract: the suite reported %s but no contract cell line was read: the cells are not qualified' % suite)
        return 1
    out = []
    for name in sorted(cells):
        v = cells[name]
        row = '%s %s' % (name, v)
        if v != 'PASS' and name in reasons:
            row += '  (%s)' % reasons[name]
        out.append(row)
    passed = sum(1 for v in cells.values() if v == 'PASS')
    if passed == len(cells):
        head = 'filer contract: every contract cell PASS (%d)' % passed
    else:
        bad = ['%s %s' % (n, v) for n, v in sorted(cells.items()) if v != 'PASS']
        head = 'filer contract: not every contract cell passed (%d of %d PASS; %s); the suite reported %s' % (
            passed, len(cells), ', '.join(bad), suite or 'nothing')
    print(head)
    for row in out:
        print('  ' + row)
    summary = os.environ.get('GITHUB_STEP_SUMMARY')
    if summary:
        with open(summary, 'a', encoding='utf-8') as f:
            f.write('\n### %s\n\n| cell | disposition |\n|---|---|\n' % head.replace('filer contract: ', 'Filer contract: '))
            for name in sorted(cells):
                f.write('| %s | %s |\n' % (name, cells[name]))
    return 0


if __name__ == '__main__':
    sys.exit(main(sys.argv[1:]))
