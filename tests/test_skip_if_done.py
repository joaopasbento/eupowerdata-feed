"""Tests for skip_if_done.py, the first job of a reserve run (the runs GitHub's own schedule starts of the daily,
weekly and monthly workflows). No network: the runs are given."""

import os
import sys
import tempfile
import unittest
from datetime import datetime, timedelta, timezone

sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..'))

import skip_if_done as sd  # noqa: E402


def utc(text):
    return datetime.fromisoformat(text).replace(tzinfo=timezone.utc)


def run(id_, started, conclusion='success', status='completed', event='workflow_dispatch', created=None):
    return {'id': id_, 'run_started_at': started, 'created_at': created or started, 'status': status,
            'conclusion': conclusion, 'event': event, 'html_url': f'https://github.com/x/y/actions/runs/{id_}'}


class Clock:
    """A clock that a sleep moves on, so that the waits take no time."""

    def __init__(self, now):
        self.now, self.slept = now, []

    def __call__(self):
        return self.now

    def sleep(self, seconds):
        self.slept.append(seconds)
        self.now += timedelta(seconds=seconds)


class LastDue(unittest.TestCase):
    def test_daily(self):
        # The run of 30 Nov that GitHub created at 05:42 on 1 Dec stands for 15:10 on 30 Nov.
        self.assertEqual(sd.last_due('10 15 * * *', utc('2026-12-01T05:42:30')), utc('2026-11-30T15:10'))
        self.assertEqual(sd.last_due('10 15 * * *', utc('2026-11-30T22:06')), utc('2026-11-30T15:10'))
        self.assertEqual(sd.last_due('10 15 * * *', utc('2026-11-30T15:10:40')), utc('2026-11-30T15:10'))

    def test_monday(self):
        # 2 Dec 2026 is a Wednesday: the last Monday 05:23 is 30 Nov.
        self.assertEqual(sd.last_due('23 5 * * 1', utc('2026-12-02T12:00')), utc('2026-11-30T05:23'))
        self.assertEqual(sd.last_due('0 5 * * 1', utc('2026-11-30T04:59')), utc('2026-11-23T05:00'))

    def test_first_of_the_month_across_the_change_of_month_and_year(self):
        self.assertEqual(sd.last_due('0 4 1 * *', utc('2026-12-01T21:59')), utc('2026-12-01T04:00'))
        self.assertEqual(sd.last_due('0 4 1 * *', utc('2026-12-01T03:59')), utc('2026-11-01T04:00'))
        self.assertEqual(sd.last_due('0 4 1 * *', utc('2027-01-01T02:00')), utc('2026-12-01T04:00'))

    def test_a_cron_that_cannot_be_read(self):
        for cron in ('', None, '10 15 * *', '61 15 * * *', 'every day'):
            with self.assertRaises(ValueError):
                sd.last_due(cron, utc('2026-12-02T12:00'))


class Decide(unittest.TestCase):
    NOW = utc('2026-12-02T22:06')            # GitHub's reserve run of price-history, 15:10 due

    def decide(self, runs, event='schedule', cron='10 15 * * *', own_id='999', now=None):
        asked = []
        self.clock = Clock(now or self.NOW)

        def runs_since(due):
            asked.append(due)
            if isinstance(runs, Exception):
                raise runs
            return runs(self.clock()) if callable(runs) else runs
        done, line = sd.decide(event, cron, self.clock(), runs_since, own_id, self.clock.sleep, self.clock)
        return done, line, asked

    def test_the_workers_run_ended_in_success_the_reserve_has_nothing_to_do(self):
        done, line, asked = self.decide([run(46600000001, '2026-12-02T15:22:31Z')])
        self.assertTrue(done)
        self.assertEqual(asked, [utc('2026-12-02T15:10')])
        self.assertIn('nothing to do', line)
        self.assertIn('46600000001', line)

    def test_the_workers_run_failed_the_reserve_does_the_work(self):
        # A failed or cancelled run never counts, even if GitHub's filter let it through.
        done, line, _ = self.decide([run(1, '2026-12-02T15:22:31Z', conclusion='failure'),
                                     run(2, '2026-12-02T16:00:00Z', conclusion='cancelled')])
        self.assertFalse(done)
        self.assertIn('the work is done', line)

    def test_there_was_no_run_since_the_time_was_due(self):
        self.assertFalse(self.decide([])[0])

    def test_the_workers_run_still_going_is_waited_for(self):
        going = run(1, '2026-12-02T15:22:31Z', conclusion=None, status='in_progress')
        ended = run(1, '2026-12-02T15:22:31Z')

        def runs(now):                                    # it ends three minutes later
            return [ended if now >= self.NOW + timedelta(minutes=3) else going]
        done, line, asked = self.decide(runs)
        self.assertTrue(done)
        self.assertEqual(len(asked), 4)
        self.assertEqual(self.clock.slept, [60.0, 60.0, 60.0])

    def test_the_workers_run_held_by_github_is_waited_for_and_if_it_fails_the_work_is_done(self):
        held = run(1, None, conclusion=None, status='queued', created='2026-12-02T15:22:05Z')
        failed = run(1, '2026-12-02T22:30:00Z', conclusion='failure', created='2026-12-02T15:22:05Z')
        done, _, asked = self.decide(lambda now: [failed if now >= self.NOW + timedelta(minutes=2) else held])
        self.assertFalse(done)
        self.assertEqual(len(asked), 3)

    def test_a_run_that_does_not_end_is_waited_for_fifty_minutes_at_most(self):
        done, line, asked = self.decide([run(1, '2026-12-02T15:22:31Z', conclusion=None, status='in_progress')])
        self.assertFalse(done)
        self.assertIn('has not ended after 50 minutes', line)
        self.assertEqual(sum(self.clock.slept), 50 * 60)

    def test_another_reserve_run_going_is_not_waited_for(self):
        # Two reserve runs never wait for each other.
        done, _, asked = self.decide([run(1, '2026-12-02T22:05:00Z', conclusion=None, status='in_progress',
                                          event='schedule')])
        self.assertFalse(done)
        self.assertEqual(len(asked), 1)

    def test_a_run_going_since_before_the_time_is_not_waited_for(self):
        done, _, asked = self.decide([run(1, '2026-12-02T15:05:00Z', conclusion=None, status='in_progress')])
        self.assertFalse(done)
        self.assertEqual(len(asked), 1)

    def test_on_time_the_reserve_waits_for_the_workers_turn(self):
        # GitHub's schedule on time, at 15:12: the reserve waits until 15:30, then finds the Worker's run of 15:22.
        def runs(now):
            return [run(1, '2026-12-02T15:22:31Z')] if now >= utc('2026-12-02T15:28') else []
        done, line, asked = self.decide(runs, now=utc('2026-12-02T15:12'))
        self.assertTrue(done)
        self.assertEqual(self.clock.slept, [18 * 60.0])
        self.assertEqual(asked, [utc('2026-12-02T15:10')])

    def test_a_run_created_before_the_time_and_started_after_it_counts(self):
        # Started after the time is what matters: a run asked for at 15:05 and let go by GitHub at 15:15.
        self.assertTrue(self.decide([run(1, '2026-12-02T15:15:00Z', created='2026-12-02T15:05:00Z')])[0])

    def test_a_run_that_started_before_the_time_does_not_count(self):
        # Started at 15:05, ended in success after 15:10: it may not have had what 15:10 brings.
        self.assertFalse(self.decide([run(1, '2026-12-02T15:05:00Z')])[0])
        # Yesterday's run of the Worker neither.
        self.assertFalse(self.decide([run(2, '2026-12-01T15:22:31Z')])[0])

    def test_the_reserve_run_itself_does_not_count(self):
        self.assertFalse(self.decide([run(999, '2026-12-02T22:06:00Z')])[0])

    def test_any_successful_run_since_counts_whatever_started_it(self):
        self.assertTrue(self.decide([run(1, '2026-12-02T18:00:00Z', event='schedule')])[0])

    def test_a_run_that_is_not_a_reserve_run_always_does_the_work(self):
        for event in ('workflow_dispatch', 'push', None):
            done, line, asked = self.decide([run(1, '2026-12-02T15:22:31Z')], event=event)
            self.assertFalse(done)
            self.assertEqual(asked, [])                  # GitHub is not even asked
            self.assertIn('Not a reserve run', line)

    def test_when_github_cannot_be_asked_the_reserve_does_the_work(self):
        done, line, _ = self.decide(OSError('timed out'))
        self.assertFalse(done)
        self.assertTrue(line.startswith('::warning::'))
        self.assertIn('timed out', line)

    def test_when_the_cron_cannot_be_read_the_reserve_does_the_work(self):
        done, line, asked = self.decide([run(1, '2026-12-02T15:22:31Z')], cron='')
        self.assertFalse(done)
        self.assertEqual(asked, [])
        self.assertTrue(line.startswith('::warning::'))


class Main(unittest.TestCase):
    def main(self, env, runs):
        with tempfile.TemporaryDirectory() as folder:
            out = os.path.join(folder, 'output')
            env = {'GITHUB_REPOSITORY': 'joaopasbento/eupowerdata-feed', 'GH_TOKEN': 'not-a-real-token',
                   'GITHUB_WORKFLOW_REF': 'joaopasbento/eupowerdata-feed/.github/workflows/records.yml@refs/heads/main',
                   'GITHUB_RUN_ID': '999', 'GITHUB_OUTPUT': out, **env}
            clock = Clock(utc('2026-12-02T17:47'))
            self.assertEqual(sd.main(env, clock(), runs, clock.sleep, clock), 0)
            with open(out, encoding='utf-8') as f:
                return f.read()

    def test_done_is_written_for_the_next_job(self):
        asked = []

        def runs(repository, workflow, due, token, branch):
            asked.append((repository, workflow, due, branch))
            return [run(5, '2026-12-02T09:52:40Z')]
        self.assertEqual(self.main({'GITHUB_EVENT_NAME': 'schedule', 'CRON': '40 9 * * *', 'GITHUB_REF_NAME': 'main'},
                                   runs), 'done=true\n')
        self.assertEqual(asked, [('joaopasbento/eupowerdata-feed', 'records.yml', utc('2026-12-02T09:40'), 'main')])

    def test_not_done_when_the_workers_run_failed(self):
        output = self.main({'GITHUB_EVENT_NAME': 'schedule', 'CRON': '40 9 * * *'},
                           lambda *a: [run(5, '2026-12-02T09:52:40Z', conclusion='failure')])
        self.assertEqual(output, 'done=false\n')

    def test_not_done_without_a_token(self):
        output = self.main({'GITHUB_EVENT_NAME': 'schedule', 'CRON': '40 9 * * *', 'GH_TOKEN': ''},
                           lambda *a: [run(5, '2026-12-02T09:52:40Z')])
        self.assertEqual(output, 'done=false\n')

    def test_the_query_to_github(self):
        asked = []

        class Answer:
            def __enter__(self):
                return self

            def __exit__(self, *a):
                return False

            def read(self, *a):
                return b'{"workflow_runs": [{"id": 1}]}'

        def urlopen(request, timeout):
            asked.append((request.full_url, dict(request.header_items()), timeout))
            return Answer()
        saved, sd.urllib.request.urlopen = sd.urllib.request.urlopen, urlopen
        try:
            runs = sd.github_runs('o/r', 'records.yml', utc('2026-12-02T09:40'), 'not-a-real-token', 'main')
        finally:
            sd.urllib.request.urlopen = saved
        self.assertEqual(runs, [{'id': 1}])
        url, headers, _ = asked[0]
        self.assertEqual(url, 'https://api.github.com/repos/o/r/actions/workflows/records.yml/runs'
                              '?per_page=100&created=%3E%3D2026-12-02T09%3A40%3A00Z&branch=main')
        self.assertEqual(headers['Authorization'], 'Bearer not-a-real-token')

    def test_the_workflow_file_from_the_ref(self):
        self.assertEqual(sd.workflow_file('o/r/.github/workflows/price-history.yml@refs/heads/main'),
                         'price-history.yml')
        self.assertIsNone(sd.workflow_file(''))


if __name__ == '__main__':
    unittest.main()
