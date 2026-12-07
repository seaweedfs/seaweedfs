"""Tests contract-cells.py: the filer contract's per-cell disposition, read
from the integration log. A cell that skipped is UNKNOWN and named; the
suite's own PASS never stands for every cell passing. Any failure exits
nonzero."""
import os
import subprocess
import sys
import tempfile
import unittest

HERE = os.path.dirname(os.path.abspath(__file__))
SCRIPT = os.path.join(HERE, 'contract-cells.py')
SUITE = 'TestIntegration_FilerContract_Weed'
TABLE = os.path.join(HERE, '..', '..', 'core', 'frontend', 'chunkstore', 'contract_suite_test.go')
DECLARED = '''var contractCells = []contractCell{
	{"C_LookupCreateList", cellLookupCreateList},
	{"E9_RackLossAssign", cellRackLossAssign},
}
'''


def log(*lines):
    return '\n'.join(lines) + '\n'


def run(text, summary=False, table=None):
    with tempfile.TemporaryDirectory() as d:
        p = os.path.join(d, 'integration.log')
        with open(p, 'w', encoding='utf-8') as f:
            f.write(text)
        if table is None:
            table = os.path.join(d, 'cells_test.go')
            with open(table, 'w', encoding='utf-8') as f:
                f.write(DECLARED)
        env = dict(os.environ)
        env.pop('GITHUB_STEP_SUMMARY', None)
        s = os.path.join(d, 'summary.md')
        if summary:
            env['GITHUB_STEP_SUMMARY'] = s
        r = subprocess.run([sys.executable, '-I', SCRIPT, '--cells', table, p], capture_output=True, text=True, env=env)
        body = open(s, encoding='utf-8').read() if summary and os.path.exists(s) else ''
        return r.returncode, r.stdout + r.stderr, body


SKIPPED_E9 = log(
    '=== RUN   %s' % SUITE,
    '=== RUN   %s/C_LookupCreateList' % SUITE,
    '=== RUN   %s/E9_RackLossAssign' % SUITE,
    '    contract_suite_test.go:1248: weed: E9 UNKNOWN: three assigns in a row waited out the caller\'s deadline',
    '--- PASS: %s (12.00s)' % SUITE,
    '    --- PASS: %s/C_LookupCreateList (0.10s)' % SUITE,
    '    --- SKIP: %s/E9_RackLossAssign (95.00s)' % SUITE,
    'PASS',
    'ok  \tgithub.com/seaweedfs/seaweed-block/core/frontend/chunkstore\t120.0s',
)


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

    def test_an_unterminated_cell_is_incomplete_never_a_whole_pass(self):
        rc, out, _ = run(log('=== RUN   %s' % SUITE, '=== RUN   %s/C_LookupCreateList' % SUITE,
                             '=== RUN   %s/E9_RackLossAssign' % SUITE,
                             '--- PASS: %s (1.00s)' % SUITE, '    --- PASS: %s/C_LookupCreateList (0.10s)' % SUITE))
        self.assertNotEqual(rc, 0, out)
        self.assertIn('E9_RackLossAssign INCOMPLETE', out)
        self.assertNotIn('every contract cell PASS', out)

    def test_a_declared_cell_with_no_trace_is_missing(self):
        rc, out, _ = run(log('--- PASS: %s (1.00s)' % SUITE, '    --- PASS: %s/C_LookupCreateList (0.10s)' % SUITE))
        self.assertNotEqual(rc, 0, out)
        self.assertIn('E9_RackLossAssign MISSING', out)
        self.assertNotIn('every contract cell PASS', out)

    def test_interleaved_runs_settle_by_name(self):
        rc, out, _ = run(log('=== RUN   %s/C_LookupCreateList' % SUITE, '=== RUN   %s/E9_RackLossAssign' % SUITE,
                             '=== CONT  %s/C_LookupCreateList' % SUITE,
                             '    --- SKIP: %s/E9_RackLossAssign (9.00s)' % SUITE,
                             '    --- PASS: %s/C_LookupCreateList (0.10s)' % SUITE, '--- PASS: %s (9.00s)' % SUITE))
        self.assertEqual(rc, 0, out)
        self.assertIn('E9_RackLossAssign UNKNOWN', out)
        self.assertIn('C_LookupCreateList PASS', out)

    def test_an_inner_subtest_is_not_a_cell(self):
        rc, out, _ = run(log('--- PASS: %s (1.00s)' % SUITE, '    --- PASS: %s/C_LookupCreateList (0.10s)' % SUITE,
                             '        --- PASS: %s/C_LookupCreateList/inner (0.01s)' % SUITE,
                             '    --- PASS: %s/E9_RackLossAssign (3.00s)' % SUITE))
        self.assertEqual(rc, 0, out)
        self.assertIn('every contract cell PASS (2)', out)

    def test_an_undeclared_cell_is_named(self):
        rc, out, _ = run(log('--- PASS: %s (1.00s)' % SUITE, '    --- PASS: %s/C_LookupCreateList (0.10s)' % SUITE,
                             '    --- PASS: %s/E9_RackLossAssign (3.00s)' % SUITE, '    --- PASS: %s/X_Unknown (0.10s)' % SUITE))
        self.assertNotEqual(rc, 0, out)
        self.assertIn('X_Unknown UNDECLARED', out)

    def test_the_real_table_declares_the_cells(self):
        rc, out, _ = run(log('--- PASS: %s (1.00s)' % SUITE, '    --- PASS: %s/C_LookupCreateList (0.10s)' % SUITE),
                         table=TABLE)
        self.assertIn('E9_RackLossAssign MISSING', out)
        self.assertIn('E5_CapacityRefusal MISSING', out)

    def test_a_table_with_no_cells_is_an_error(self):
        rc, out, _ = run(SKIPPED_E9, table=os.devnull)
        self.assertNotEqual(rc, 0, out)
        self.assertIn('no declared contract cell', out)

    def test_every_cell_passing(self):
        rc, out, _ = run(log('--- PASS: %s (1.00s)' % SUITE, '    --- PASS: %s/C_LookupCreateList (0.10s)' % SUITE,
                             '    --- PASS: %s/E9_RackLossAssign (3.00s)' % SUITE))
        self.assertEqual(rc, 0, out)
        self.assertIn('every contract cell PASS (2)', out)

    def test_a_failed_cell_is_named(self):
        rc, out, _ = run(log('--- FAIL: %s (1.00s)' % SUITE, '    --- FAIL: %s/E9_RackLossAssign (3.00s)' % SUITE))
        self.assertIn('E9_RackLossAssign FAIL', out)
        self.assertIn('not every contract cell passed', out)

    def test_a_suite_pass_with_no_cell_lines_is_an_error(self):
        rc, out, _ = run(log('--- PASS: %s (1.00s)' % SUITE, 'PASS'))
        self.assertNotEqual(rc, 0, out)
        self.assertIn('no contract cell', out)

    def test_a_suite_that_skipped_whole_is_unknown(self):
        rc, out, _ = run(log('--- SKIP: %s (0.00s)' % SUITE, 'PASS'))
        self.assertNotEqual(rc, 0, out)
        self.assertIn('no contract cell', out)

    def test_the_summary_names_the_unknown_cell(self):
        rc, out, body = run(SKIPPED_E9, summary=True)
        self.assertIn('| E9_RackLossAssign | UNKNOWN |', body)
        self.assertIn('not every contract cell passed', body)


if __name__ == '__main__':
    unittest.main()
