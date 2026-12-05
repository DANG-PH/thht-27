"""Regression checks for selecting real E2E cases; no Docker needed."""
import subprocess
import unittest
from pathlib import Path
from testlab import FILES, select_case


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


if __name__ == '__main__':
    unittest.main()
