"""Regression checks for selecting real E2E cases; no Docker needed."""
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path
from testlab import FILES, select_case, source_revision


class SelectedCases(unittest.TestCase):
    script = (Path(__file__).parent / 'e2e.sh').read_text()

    def test_every_selected_script_is_valid_bash(self):
        for code in FILES:
            with self.subTest(code=code):
                selected = select_case(self.script, code)
                subprocess.run(['bash', '-n'], input=selected, text=True, check=True)
                self.assertNotIn('title "T13', selected) if code != 'T13' else None

    def test_t6_publishes_before_creating_fresh_audit(self):
        script = select_case(self.script, 'T6')
        self.assertLess(script.index('title "T4'), script.index('start audit'))
        self.assertIn('prev=$run', script)
        self.assertNotIn('title "T5', script)
        self.assertNotIn('title "T1 ', script)

    def test_t10_prepares_audit_and_t11_has_its_helper(self):
        self.assertIn('start audit', select_case(self.script, 'T10'))
        for code in ('T11a', 'T11b'):
            self.assertIn('idem_case() {', select_case(self.script, code))

    def test_t7_does_not_restart_but_t8_does(self):
        self.assertNotIn('\nrestart_broker\n', select_case(self.script, 'T7'))
        self.assertIn('\nrestart_broker\n', select_case(self.script, 'T8'))

    def test_all_unchanged_and_unknown_rejected(self):
        self.assertEqual(select_case(self.script, 'all'), self.script)
        with self.assertRaises(ValueError):
            select_case(self.script, '../../.env')

    def test_verdict_pipes_consume_all_output(self):
        # A match can occur before verify finishes writing. An early-exit grep
        # makes the producer get SIGPIPE under pipefail, despite a true match.
        self.assertNotRegex(self.script, r'bin/verify[^\n]+\| grep -\w*q')
        producer = 'import sys,time;print("  audit  0/0 ",flush=True);time.sleep(.03);print("notification: done",flush=True)'
        subprocess.run(['bash','-o','pipefail','-c', '"$1" -c "$2" | grep -E "^  audit +0/0 " >/dev/null','test',sys.executable,producer],check=True)

    def test_source_zip_uses_recorded_commit_without_git(self):
        with tempfile.TemporaryDirectory() as folder:
            source = Path(folder)
            commit = 'a' * 40
            (source / 'SOURCE_COMMIT').write_text(commit + '\n')
            self.assertEqual(source_revision(source), commit)

    def test_missing_or_invalid_archive_marker_does_not_block_tests(self):
        with tempfile.TemporaryDirectory() as folder:
            source = Path(folder)
            self.assertEqual(source_revision(source), 'source-archive')
            (source / 'SOURCE_COMMIT').write_text('invalid metadata')
            self.assertEqual(source_revision(source), 'source-archive')


if __name__ == '__main__':
    unittest.main()
