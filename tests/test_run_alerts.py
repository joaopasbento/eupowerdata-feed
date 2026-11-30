"""Tests for the fewer false alarms of fetch.yml (30 Nov 2026):

  - a run that gets nothing from ENTSO-E ends with a warning while the last data
    from ENTSO-E are at most 2 hours old, and fails only past that
    (fetch_entsoe.nothing_from_entsoe);
  - the push of a run is tried again when it fails or hangs, up to 3 times,
    and never forced (git_push_retry.sh), on a local repository standing in for
    GitHub and a git that fails or hangs on purpose.

No network.

Run from the repository root:  python -m unittest discover -s tests -v
"""

import contextlib
import io
import json
import os
import shutil
import stat
import subprocess
import tempfile
import unittest
from datetime import datetime, timedelta, timezone

import fetch_entsoe as fe

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
NOW = datetime(2026, 11, 27, 22, 52, tzinfo=timezone.utc)


class NothingFromENTSOE(unittest.TestCase):

    def setUp(self):
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.folder = folder.name

    def files(self, *ages_in_minutes):
        paths = []
        for i, minutes in enumerate(ages_in_minutes):
            path = os.path.join(self.folder, f'{i}.json')
            with open(path, 'w', encoding='utf-8') as f:
                json.dump({'updated': (NOW - timedelta(minutes=minutes)).isoformat(), 'zones': {}}, f)
            paths.append(path)
        return paths

    def outcome(self, paths):
        with contextlib.redirect_stdout(io.StringIO()) as log:
            code = fe.nothing_from_entsoe('ENTSO-E gave nothing in this run', NOW, paths)
        return code, log.getvalue()

    def test_a_refusal_with_data_of_15_minutes_ago_is_a_warning(self):
        code, log = self.outcome(self.files(15, 400, 30))
        self.assertEqual(code, 0)
        self.assertTrue(log.startswith('::warning::ENTSO-E gave nothing in this run. The files are left as they were'))
        self.assertIn('15 minutes ago', log)                     # the latest of the three files

    def test_two_hours_exactly_is_still_a_warning(self):
        self.assertEqual(self.outcome(self.files(120))[0], 0)

    def test_past_two_hours_without_data_the_run_fails(self):
        code, log = self.outcome(self.files(121, 180, 300))
        self.assertEqual(code, 1)
        self.assertTrue(log.startswith('::error::'))
        self.assertIn('2.0 hours old', log)

    def test_a_time_in_the_future_cannot_be_told_and_the_run_fails(self):
        self.assertEqual(self.outcome(self.files(-60))[0], 1)

    def test_with_no_file_to_tell_the_run_fails(self):
        code, log = self.outcome([os.path.join(self.folder, 'missing.json')])
        self.assertEqual(code, 1)
        self.assertIn('of an unknown time', log)


@unittest.skipUnless(shutil.which('timeout') and shutil.which('git'), 'needs git and timeout')
class PushWithRetries(unittest.TestCase):
    """A bare repository stands in for GitHub; a wrapper around git makes `git push` fail, or hang, a number of
    times before it lets it through."""

    def setUp(self):
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.root = folder.name
        self.git = shutil.which('git')
        run = lambda *args, cwd=None: subprocess.run(args, cwd=cwd, check=True, capture_output=True)  # noqa: E731
        self.remote = os.path.join(self.root, 'github.git')
        run(self.git, 'init', '-q', '--bare', '-b', 'main', self.remote)
        self.work = os.path.join(self.root, 'checkout')
        run(self.git, 'clone', '-q', self.remote, self.work)
        for key, value in (('user.name', 't'), ('user.email', 't@t'), ('commit.gpgsign', 'false')):
            run(self.git, 'config', key, value, cwd=self.work)
        with open(os.path.join(self.work, 'a.json'), 'w') as f:
            f.write('{}')
        run(self.git, 'add', 'a.json', cwd=self.work)
        run(self.git, 'commit', '-q', '-m', 'first', cwd=self.work)
        run(self.git, 'push', '-q', 'origin', 'HEAD:main', cwd=self.work)
        with open(os.path.join(self.work, 'a.json'), 'w') as f:
            f.write('{"new": 1}')
        run(self.git, 'commit', '-q', '-am', 'the run', cwd=self.work)
        self.bin = os.path.join(self.root, 'bin')
        os.makedirs(self.bin)

    def fake_git(self, failures, how='fail'):
        """git, but its first `failures` pushes fail (or hang)."""
        counter = os.path.join(self.root, 'pushes')
        script = os.path.join(self.bin, 'git')
        action = 'exit 1' if how == 'fail' else 'sleep 30'
        with open(script, 'w') as f:
            f.write(f'''#!/usr/bin/env bash
if [ "$1" = "push" ]; then
  n=$(cat "{counter}" 2>/dev/null || echo 0); n=$((n + 1)); echo "$n" > "{counter}"
  if [ "$n" -le {failures} ]; then echo "fatal: unable to access github.com" >&2; {action}; fi
  case " $* " in *" --force "*|*" -f "*) echo "FORCE PUSH" >&2; exit 99;; esac
fi
exec "{self.git}" "$@"
''')
        os.chmod(script, os.stat(script).st_mode | stat.S_IEXEC)

    def push(self, timeout_s='45'):
        env = {**os.environ, 'PATH': self.bin + os.pathsep + os.environ['PATH'], 'PUSH_RETRY_DELAYS': '0 0',
               'GIT_OP_TIMEOUT': timeout_s}
        return subprocess.run([os.path.join(ROOT, 'git_push_retry.sh')], cwd=self.work, env=env,
                              capture_output=True, text=True, timeout=120)

    def remote_head(self):
        return subprocess.run([self.git, 'log', '-1', '--format=%s', 'main'], cwd=self.remote,
                              capture_output=True, text=True).stdout.strip()

    def test_a_push_that_fails_twice_gets_through_on_the_third_attempt(self):
        self.fake_git(failures=2)
        result = self.push()
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertIn('Pushed on attempt 3', result.stdout)
        self.assertEqual(self.remote_head(), 'the run')
        self.assertNotIn('FORCE PUSH', result.stderr)

    def test_a_push_that_hangs_is_cut_short_and_tried_again(self):
        self.fake_git(failures=1, how='hang')
        result = self.push(timeout_s='2')
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertIn('Push attempt 1 failed', result.stdout)
        self.assertEqual(self.remote_head(), 'the run')

    def test_three_failures_end_in_error_and_keep_the_commit_here(self):
        self.fake_git(failures=3)
        result = self.push()
        self.assertEqual(result.returncode, 1)
        self.assertIn('::error::Could not push after 3 attempts', result.stdout)
        self.assertEqual(self.remote_head(), 'first')
        log = subprocess.run([self.git, 'log', '-1', '--format=%s'], cwd=self.work, capture_output=True, text=True)
        self.assertEqual(log.stdout.strip(), 'the run')


if __name__ == '__main__':
    unittest.main()
