#!/usr/bin/env python3
"""skip_if_done.py - has this day's (or week's, or month's) run already been done?

First job of the daily, weekly and monthly workflows (price-history.yml,
records.yml, fetch-datacenters.yml, fetch-transition.yml, fetch-ember.yml,
fetch-capacity.yml), in the runs GitHub's own schedule starts.

Why. GitHub's schedule starts these runs many hours late, and now and then not
at all: price-history.yml, due at 15:10 UTC, was started between 22:06 and
23:43 in the last week of November 2026, once at 05:42 the next day, and once
not by 11:58 the next day. Since 2 Dec 2026 the scheduler's Worker (scheduler/)
starts each of them in its first turn after the time in its cron (price-history
at 15:22, records at 09:52, ...), and the schedule stays as a fallback: a
schedule run is a reserve run.

What it does. A reserve run has nothing to do when a run of the same workflow
started after the last time its cron was due (the time the reserve stands in
for) and ended in success. Then the run ends here: no request to any source, no
commit, one line in the log, and the job that does the work is skipped. In any
other case - the Worker did not start a run, or its run failed or was
cancelled - the reserve run does the whole work.

Waiting. Two cases would make a reserve run look before the Worker's run has
ended, and do the work a second time:

  - GitHub's schedule on time: the reserve of 15:10 comes before the Worker's
    turn of 15:22. A reserve run that comes less than GRACE after the time
    first waits until then.
  - The Worker's run still going (or held by GitHub): while a run of the same
    workflow that was not started by the schedule, created after the time,
    has not ended, the reserve looks again every POLL, for at most MAX_WAIT.
    If it is still going then, the reserve does the work (its job waits in
    the concurrency group for that run to end).

The concurrency group of each workflow is on the job that does the work, not
on the workflow, so a reserve run that finds the work done never enters the
group, and so never cancels a run waiting there (GitHub keeps one waiting run
a group, and a newer one cancels it).

Not covered: GitHub sends no word of which time a reserve run stands for, so it
stands for the last time the cron was due before it began. A daily reserve run
more than a day late, coming after the next day's run ended in success, finds
that run and does nothing; the next day's run brings the same window of days
(price-history: the last 10; records: the last 4), so nothing is lost there.

"Started after" rather than "ended after": a run that started before the time
was due, and ended after it, may not have had what that time brings (at 15:10
tomorrow's prices).

This script never fails the run: if GitHub cannot be asked, or the cron cannot
be read, the reserve run does the work. A run that is not a reserve run (the
Worker's, the status page's, one started by hand) always does the work.

    python3 skip_if_done.py      in the workflow, with GH_TOKEN, CRON and the variables GitHub sets
"""

import json
import os
import sys
import time
import urllib.parse
import urllib.request
from datetime import datetime, timedelta, timezone

API = 'https://api.github.com'
LOOK_BACK = timedelta(days=32)     # a monthly cron is due at least once in 32 days
GRACE = timedelta(minutes=20)      # the Worker starts the run within 15 minutes of the time, in its next turn
POLL = timedelta(seconds=60)
MAX_WAIT = timedelta(minutes=50)   # a run of price-history may last 45 minutes (its timeout)


# --- The cron ---

def _field(text, low, high):
    """The values of one field of a cron: '*', a number, a list, a range, a step ('*/15', '1-5/2')."""
    values = set()
    for part in text.split(','):
        part, _, step = part.partition('/')
        step = int(step) if step else 1
        if part == '*':
            first, last = low, high
        elif '-' in part:
            first, last = (int(v) for v in part.split('-', 1))
        else:
            first = last = int(part)
        if step < 1 or first < low or last > high or first > last:
            raise ValueError(f'{text!r} is not between {low} and {high}')
        values.update(range(first, last + 1, step))
    return values


def parse_cron(cron):
    """(minutes, hours, days, months, weekdays, day_any, weekday_any) of a cron of five fields, in UTC; weekdays
    0-6 from Sunday (7 is Sunday too). Raises ValueError when it is not one."""
    fields = (cron or '').split()
    if len(fields) != 5:
        raise ValueError(f'{cron!r} is not a cron of five fields')
    minute, hour, day, month, weekday = fields
    weekdays = {0 if v == 7 else v for v in _field(weekday, 0, 7)}
    return (_field(minute, 0, 59), _field(hour, 0, 23), _field(day, 1, 31), _field(month, 1, 12), weekdays,
            day == '*', weekday == '*')


def matches(parsed, moment):
    minutes, hours, days, months, weekdays, day_any, weekday_any = parsed
    if moment.minute not in minutes or moment.hour not in hours or moment.month not in months:
        return False
    on_day, on_weekday = moment.day in days, (moment.isoweekday() % 7) in weekdays
    if day_any or weekday_any:          # as cron: with both restricted, either one will do
        return on_day and on_weekday
    return on_day or on_weekday


def last_due(cron, now):
    """The last time the cron was due, at or before `now` (UTC); None when it was not due in LOOK_BACK."""
    parsed = parse_cron(cron)
    moment = now.astimezone(timezone.utc).replace(second=0, microsecond=0)
    oldest = moment - LOOK_BACK
    while moment >= oldest:
        if matches(parsed, moment):
            return moment
        moment -= timedelta(minutes=1)
    return None


# --- The runs ---

def _time(text):
    return datetime.fromisoformat(text.replace('Z', '+00:00')) if text else None


def verdict(runs, due, own_id=None):
    """('done', run) when a run of `runs` (GitHub's workflow runs) started at or after `due` and ended in success;
    ('wait', run) when none did but one not started by the schedule, created at or after `due`, has not ended;
    ('none', None) otherwise. The run asking (own_id) is never one."""
    going = None
    for run in runs:
        if str(run.get('id')) == str(own_id or ''):
            continue
        started = _time(run.get('run_started_at') or run.get('created_at'))
        created = _time(run.get('created_at'))
        if run.get('status') == 'completed':
            if run.get('conclusion') == 'success' and started is not None and started >= due:
                return 'done', run
        elif going is None and run.get('event') != 'schedule' and created is not None and created >= due:
            going = run
    return ('wait', going) if going else ('none', None)


def github_runs(repository, workflow, due, token, branch=None, timeout=20):
    """The runs of the workflow created since `due` (on `branch`, when given), newest first, from GitHub's API."""
    asked = {'per_page': 100, 'created': '>=' + due.strftime('%Y-%m-%dT%H:%M:%SZ')}
    if branch:
        asked['branch'] = branch
    query = urllib.parse.urlencode(asked)
    request = urllib.request.Request(
        f'{API}/repos/{repository}/actions/workflows/{workflow}/runs?{query}',
        headers={'Authorization': f'Bearer {token}', 'Accept': 'application/vnd.github+json',
                 'X-GitHub-Api-Version': '2022-11-28', 'User-Agent': 'eupowerdata-feed skip_if_done'})
    with urllib.request.urlopen(request, timeout=timeout) as response:
        return json.load(response).get('workflow_runs') or []


def workflow_file(workflow_ref):
    """'price-history.yml' from GITHUB_WORKFLOW_REF ('owner/repo/.github/workflows/price-history.yml@refs/...')."""
    return (workflow_ref or '').split('@', 1)[0].rsplit('/', 1)[-1] or None


def decide(event, cron, now, runs_since, own_id=None, sleep=time.sleep, clock=None):
    """(done, line for the log). `runs_since(due)` gives the runs to look at; it may raise. `sleep(seconds)` and
    `clock()` (now, in UTC) are for the waits."""
    clock = clock or (lambda: datetime.now(timezone.utc))
    if event != 'schedule':
        return False, f'Not a reserve run ({event or "no event"}): the work is done.'
    try:
        due = last_due(cron, now)
    except ValueError as e:
        return False, f'::warning::Reserve run: the cron cannot be read ({e}) - the work is done all the same.'
    if due is None:
        return False, f'Reserve run: the cron {cron!r} was not due in the last {LOOK_BACK.days} days - the work is done.'
    when = f'{due:%Y-%m-%d %H:%M} UTC (when "{cron}" was last due)'
    if clock() < due + GRACE:
        print(f'Reserve run: waiting until {due + GRACE:%H:%M} UTC, after the Worker\'s turn for {when}')
        sleep((due + GRACE - clock()).total_seconds())
    deadline = clock() + MAX_WAIT
    while True:
        try:
            state, run = verdict(runs_since(due), due, own_id)
        except Exception as e:  # noqa: BLE001 - whatever goes wrong, the reserve run does the work
            return False, (f'::warning::Reserve run: GitHub could not be asked about the runs since {when} '
                           f'({type(e).__name__}: {e}) - the work is done all the same.')
        if state == 'done':
            return True, (f'Reserve run: run {run.get("id")} ({run.get("event")}), started {run.get("run_started_at")}, '
                          f'after {when}, ended in success - nothing to do: {run.get("html_url", "")}')
        if state == 'none':
            return False, f'Reserve run: no run started after {when} ended in success - the work is done.'
        if clock() >= deadline:
            return False, (f'Reserve run: run {run.get("id")} ({run.get("event")}) has not ended after '
                           f'{MAX_WAIT.seconds // 60} minutes - the work is done (after that run, in the '
                           f'concurrency group).')
        print(f'Reserve run: run {run.get("id")} ({run.get("event")}, {run.get("status")}) has not ended - '
              f'looking again in {POLL.seconds} s')
        sleep(POLL.total_seconds())


def main(env=os.environ, now=None, runs=github_runs, sleep=time.sleep, clock=None):
    now = now or datetime.now(timezone.utc)
    repository, workflow = env.get('GITHUB_REPOSITORY'), workflow_file(env.get('GITHUB_WORKFLOW_REF'))
    token = env.get('GH_TOKEN') or env.get('GITHUB_TOKEN')

    def runs_since(due):
        if not (repository and workflow and token):
            raise RuntimeError('GITHUB_REPOSITORY, GITHUB_WORKFLOW_REF or GH_TOKEN is not set')
        return runs(repository, workflow, due, token, env.get('GITHUB_REF_NAME'))

    done, line = decide(env.get('GITHUB_EVENT_NAME'), env.get('CRON'), now, runs_since, env.get('GITHUB_RUN_ID'),
                        sleep, clock)
    print(line)
    if env.get('GITHUB_OUTPUT'):
        with open(env['GITHUB_OUTPUT'], 'a', encoding='utf-8') as out:
            out.write(f'done={"true" if done else "false"}\n')
    return 0


if __name__ == '__main__':
    sys.exit(main())
