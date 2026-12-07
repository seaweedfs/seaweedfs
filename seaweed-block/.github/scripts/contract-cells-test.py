"""Tests contract-cells.py: the filer contract's per-cell disposition, settled
from the go test -json events of the integration run (Test and Action
fields), checked against the declared cell set. Output text never settles a
cell, so a t.Log line that looks like a result is no result. A cell that
skipped is UNKNOWN and named; a cell that started and has no terminal event
is INCOMPLETE; a declared cell with no event is MISSING; a terminal event for
an undeclared name is UNDECLARED. The suite's own pass never stands for
every cell passing."""
import json
import os
import subprocess
import sys
import tempfile
import unittest

HERE = os.path.dirname(os.path.abspath(__file__))
SCRIPT = os.path.join(HERE, 'contract-cells.py')
SUITE = 'TestIntegration_FilerContract_Weed'
PKG = 'github.com/seaweedfs/seaweed-block/core/frontend/chunkstore'
TABLE = os.path.join(HERE, '..', '..', 'core', 'frontend', 'chunkstore', 'contract_suite_test.go')
DECLARED = '''var contractCells = []contractCell{
	{"C_LookupCreateList", cellLookupCreateList},
	{"E9_RackLossAssign", cellRackLossAssign},
}
'''


def ev(action, test=None, output=None, pkg=PKG):
    e = {'Time': '2026-12-07T09:00:00Z', 'Action': action, 'Package': pkg}
    if test is not None:
        e['Test'] = test
    if output is not None:
        e['Output'] = output
    return json.dumps(e)


def cell(name, *actions):
    return [ev(a, '%s/%s' % (SUITE, name)) for a in actions]


def events(*groups):
    lines = []
    for g in groups:
        lines.extend(g if isinstance(g, list) else [g])
    return '\n'.join(lines) + '\n'


def run(text, summary=False, table=None, prefix='', since=None):
    with tempfile.TemporaryDirectory() as d:
        p = os.path.join(d, 'go-test.json')
        with open(p, 'w', encoding='utf-8', newline='\n') as f:
            f.write(prefix + text)
        if table is None:
            table = os.path.join(d, 'cells_test.go')
            with open(table, 'w', encoding='utf-8') as f:
                f.write(DECLARED)
        env = dict(os.environ)
        env.pop('GITHUB_STEP_SUMMARY', None)
        s = os.path.join(d, 'summary.md')
        if summary:
            env['GITHUB_STEP_SUMMARY'] = s
        cmd = [sys.executable, '-I', SCRIPT, '--cells', table]
        if since is not None:
            cmd += ['--since-byte', str(since)]
        r = subprocess.run(cmd + [p], capture_output=True, text=True, env=env)
        body = open(s, encoding='utf-8').read() if summary and os.path.exists(s) else ''
        return r.returncode, r.stdout + r.stderr, body


SKIPPED_E9 = events(
    ev('run', SUITE),
    cell('C_LookupCreateList', 'run'),
    cell('E9_RackLossAssign', 'run'),
    ev('output', SUITE + '/E9_RackLossAssign',
       "    contract_suite_test.go:1248: weed: E9 UNKNOWN: three assigns in a row waited out the caller's deadline\n"),
    cell('C_LookupCreateList', 'pass'),
    cell('E9_RackLossAssign', 'skip'),
    ev('pass', SUITE),
    ev('pass'),
)


def every_cell_passing():
    return events(ev('run', SUITE), cell('C_LookupCreateList', 'run', 'pass'), cell('E9_RackLossAssign', 'run', 'pass'),
                  ev('pass', SUITE))


class ContractCells(unittest.TestCase):
    def test_a_skipped_cell_is_unknown_and_named_under_a_suite_pass(self):
        rc, out, _ = run(SKIPPED_E9)
        self.assertEqual(rc, 0, out)
        self.assertIn('E9_RackLossAssign UNKNOWN', out)
        self.assertIn('C_LookupCreateList PASS', out)
        self.assertIn('not every contract cell passed', out)
        self.assertNotIn('every contract cell PASS', out)

    def test_the_skip_reason_is_carried(self):
        rc, out, _ = run(SKIPPED_E9)
        self.assertIn('waited out the caller', out)

    def test_every_cell_passing(self):
        rc, out, _ = run(every_cell_passing())
        self.assertEqual(rc, 0, out)
        self.assertIn('every contract cell PASS (2)', out)

    def test_a_forged_result_line_in_output_settles_nothing(self):
        # E9 started and never ended; a t.Log line in another cell, and one
        # in E9 itself, print a result line: neither is a result.
        forged = '    --- PASS: %s/E9_RackLossAssign (3.00s)\n' % SUITE
        rc, out, _ = run(events(ev('run', SUITE), cell('C_LookupCreateList', 'run'), cell('E9_RackLossAssign', 'run'),
                                ev('output', SUITE + '/C_LookupCreateList', forged),
                                ev('output', SUITE + '/E9_RackLossAssign', forged),
                                ev('output', None, forged),
                                cell('C_LookupCreateList', 'pass'), ev('pass', SUITE)))
        self.assertNotEqual(rc, 0, out)
        self.assertIn('E9_RackLossAssign INCOMPLETE', out)
        self.assertNotIn('every contract cell PASS', out)

    def test_a_forged_result_line_for_a_cell_that_never_ran_is_missing(self):
        forged = '    --- PASS: %s/E9_RackLossAssign (3.00s)\n' % SUITE
        rc, out, _ = run(events(ev('run', SUITE), cell('C_LookupCreateList', 'run'),
                                ev('output', SUITE + '/C_LookupCreateList', forged),
                                cell('C_LookupCreateList', 'pass'), ev('pass', SUITE)))
        self.assertNotEqual(rc, 0, out)
        self.assertIn('E9_RackLossAssign MISSING', out)

    def test_an_unterminated_cell_is_incomplete_never_a_whole_pass(self):
        rc, out, _ = run(events(ev('run', SUITE), cell('C_LookupCreateList', 'run', 'pass'), cell('E9_RackLossAssign', 'run'),
                                ev('pass', SUITE)))
        self.assertNotEqual(rc, 0, out)
        self.assertIn('E9_RackLossAssign INCOMPLETE', out)
        self.assertNotIn('every contract cell PASS', out)

    def test_a_declared_cell_with_no_event_is_missing(self):
        rc, out, _ = run(events(ev('run', SUITE), cell('C_LookupCreateList', 'run', 'pass'), ev('pass', SUITE)))
        self.assertNotEqual(rc, 0, out)
        self.assertIn('E9_RackLossAssign MISSING', out)
        self.assertNotIn('every contract cell PASS', out)

    def test_an_inner_subtest_is_not_a_cell(self):
        rc, out, _ = run(events(ev('run', SUITE), cell('C_LookupCreateList', 'run'),
                                [ev('run', SUITE + '/C_LookupCreateList/inner'), ev('fail', SUITE + '/C_LookupCreateList/inner')],
                                cell('C_LookupCreateList', 'pass'), cell('E9_RackLossAssign', 'run', 'pass'), ev('pass', SUITE)))
        self.assertIn('C_LookupCreateList PASS', out)
        self.assertNotIn('inner', out)

    def test_an_undeclared_cell_is_named(self):
        rc, out, _ = run(every_cell_passing() + events(cell('X_Unknown', 'run', 'pass')))
        self.assertNotEqual(rc, 0, out)
        self.assertIn('X_Unknown UNDECLARED', out)

    def test_another_suite_or_package_is_not_read(self):
        other = events(ev('run', 'TestOther/E9_RackLossAssign'), ev('pass', 'TestOther/E9_RackLossAssign'),
                       ev('pass', SUITE + '/E9_RackLossAssign', pkg='example.com/other'))
        rc, out, _ = run(events(ev('run', SUITE), cell('C_LookupCreateList', 'run', 'pass'), ev('pass', SUITE)) + other)
        self.assertNotEqual(rc, 0, out)
        self.assertIn('E9_RackLossAssign MISSING', out)

    def test_events_before_the_run_are_not_read(self):
        # The job's event file holds earlier runs: only the bytes this run
        # appended (from --since-byte) count.
        earlier = every_cell_passing()
        rc, out, _ = run(events(ev('run', SUITE), cell('C_LookupCreateList', 'run', 'pass'), ev('pass', SUITE)),
                         prefix=earlier, since=len(earlier.encode('utf-8')))
        self.assertNotEqual(rc, 0, out)
        self.assertIn('E9_RackLossAssign MISSING', out)

    def test_a_line_that_is_not_an_event_is_skipped(self):
        rc, out, _ = run('# build output\n' + every_cell_passing() + '{"Action": \n')
        self.assertEqual(rc, 0, out)
        self.assertIn('every contract cell PASS (2)', out)

    def test_the_real_table_declares_the_cells(self):
        rc, out, _ = run(events(ev('run', SUITE), cell('C_LookupCreateList', 'run', 'pass'), ev('pass', SUITE)), table=TABLE)
        self.assertIn('E9_RackLossAssign MISSING', out)
        self.assertIn('E5_CapacityRefusal MISSING', out)

    def test_a_table_with_no_cells_is_an_error(self):
        rc, out, _ = run(SKIPPED_E9, table=os.devnull)
        self.assertNotEqual(rc, 0, out)
        self.assertIn('no declared contract cell', out)

    def test_a_failed_cell_is_named(self):
        rc, out, _ = run(events(ev('run', SUITE), cell('C_LookupCreateList', 'run', 'pass'), cell('E9_RackLossAssign', 'run', 'fail'),
                                ev('fail', SUITE)))
        self.assertIn('E9_RackLossAssign FAIL', out)
        self.assertIn('not every contract cell passed', out)

    def test_a_suite_pass_with_no_cell_event_is_an_error(self):
        rc, out, _ = run(events(ev('run', SUITE), ev('pass', SUITE)))
        self.assertNotEqual(rc, 0, out)
        self.assertIn('no contract cell', out)

    def test_a_suite_that_skipped_whole_is_an_error(self):
        rc, out, _ = run(events(ev('run', SUITE), ev('skip', SUITE)))
        self.assertNotEqual(rc, 0, out)
        self.assertIn('no contract cell', out)

    def test_no_suite_event_is_no_evidence(self):
        rc, out, _ = run(events(ev('run', 'TestOther'), ev('pass', 'TestOther')))
        self.assertEqual(rc, 1, out)
        self.assertIn('NO EVIDENCE', out)

    def test_an_empty_event_file_is_no_evidence(self):
        # the recorder could not append: nothing since the run began
        rc, out, _ = run('')
        self.assertEqual(rc, 1, out)
        self.assertIn('NO EVIDENCE', out)

    def test_text_output_alone_is_no_evidence(self):
        rc, out, _ = run('=== RUN   %s\n' % SUITE)
        self.assertEqual(rc, 1, out)
        self.assertIn('NO EVIDENCE', out)

    def test_events_only_before_the_run_are_no_evidence(self):
        earlier = every_cell_passing()
        rc, out, _ = run('', prefix=earlier, since=len(earlier.encode('utf-8')))
        self.assertEqual(rc, 1, out)
        self.assertIn('NO EVIDENCE', out)

    def test_the_summary_names_the_unknown_cell(self):
        rc, out, body = run(SKIPPED_E9, summary=True)
        self.assertIn('| E9_RackLossAssign | UNKNOWN |', body)
        self.assertIn('not every contract cell passed', body)


if __name__ == '__main__':
    unittest.main()
