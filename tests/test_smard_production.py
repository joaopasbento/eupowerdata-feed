"""Tests for SMARD's actual generation of Germany-Luxembourg (smard_production.py). On real answers of SMARD
(tests/fixtures/analysis, taken on 30 Nov 2026): the indexes of region DE-LU of the three series (solar 4068,
wind onshore 4067, wind offshore 1225) and their weekly files of the two weeks with the clock changes of 2025,
the week of 24 Mar (30 Mar has 23 hours: 92 quarter-hours) and that of 20 Oct (26 Oct has 25 hours: 100).
No network.

Run from the repository root:  python -m unittest discover -s tests -v

The expected numbers are read from the raw files apart from the code under test.
"""

import gzip
import json
import os
import shutil
import tempfile
import unittest
from datetime import date, datetime, timedelta, timezone
from unittest import mock

import smard_production as sp
from feed_common import Response

HERE = os.path.dirname(os.path.abspath(__file__))
FIXTURES = os.path.join(HERE, 'fixtures', 'analysis')
SPRING = 1742770800000            # Monday 24 Mar 2025, 00:00 Brussels time (23:00 UTC the day before)
AUTUMN = 1760911200000            # Monday 20 Oct 2025, 00:00 Brussels time (22:00 UTC the day before)
FILTERS = {4068: 'solar', 4067: 'wind_onshore', 1225: 'wind_offshore'}


def fixture(name):
    with open(os.path.join(FIXTURES, name + '.gz'), 'rb') as f:
        return gzip.decompress(f.read())


def raw_points(filter_id, stamp):
    return json.loads(fixture(f'smard_{filter_id}_DE-LU_quarterhour_{stamp}.json'))['series']


class FakeSmard:
    """SMARD from the fixtures: answers the URLs of region DE-LU (or, with `as_de`, those of DE with the same
    files), 404 for anything else; counts the requests and can change an answer."""

    def __init__(self, drop_from_index=(), as_de=False, edit=None, down=(), zone_from=None):
        self.urls, self.drop, self.as_de, self.edit, self.down = [], set(drop_from_index), as_de, edit, set(down)
        self.zone_from = zone_from        # ms: DE-LU's files have nulls before it, as its first week of a series

    def __call__(self, url, timeout=30, **_kw):
        self.urls.append(url)
        parts = url[len(sp.SMARD_URL) + 1:].split('/')
        filter_id, region, name = int(parts[0]), parts[1], parts[2]
        if url in self.down:
            return Response(503, {}, b'', error='Service Unavailable')
        if name.startswith('index_'):
            if region != 'DE-LU' and not self.as_de:
                return Response(404, {}, b'')
            index = json.loads(fixture(f'smard_{filter_id}_DE-LU_index_quarterhour.json'))
            if region == 'DE-LU':
                index['timestamps'] = [s for s in index['timestamps'] if s not in self.drop]
            return Response(200, {}, json.dumps(index).encode())
        if region != 'DE-LU' and not self.as_de:
            return Response(404, {}, b'')
        stamp = int(name.rsplit('_', 1)[1][:-5])
        try:
            payload = json.loads(fixture(f'smard_{filter_id}_DE-LU_quarterhour_{stamp}.json'))
        except FileNotFoundError:
            return Response(404, {}, b'')
        if self.edit:
            self.edit(filter_id, stamp, payload)
        if self.zone_from and region == 'DE-LU':
            payload['series'] = [[at, None if at < self.zone_from else v] for at, v in payload['series']]
        return Response(200, {}, json.dumps(payload).encode())


class SmardProductionTest(unittest.TestCase):

    def setUp(self):
        self.folder = tempfile.mkdtemp()

    def tearDown(self):
        shutil.rmtree(self.folder)

    def year_doc(self):
        with open(os.path.join(self.folder, 'DE-LU', '2025.json'), encoding='utf-8') as f:
            return json.load(f)

    def run_week(self, first, now, get):
        with mock.patch.object(sp, 'FIRST_DAY', first):
            return sp.update(now, get=get, folder=self.folder, pause=0)

    def test_read_week_turns_mwh_into_mw(self):
        payload = json.loads(fixture(f'smard_4068_DE-LU_quarterhour_{SPRING}.json'))
        values = sp.read_week(payload)
        known = [(at, v) for at, v in payload['series'] if v is not None]
        self.assertEqual(len(values), len(known))
        at, mwh = max(known, key=lambda p: p[1])
        self.assertAlmostEqual(values[datetime.fromtimestamp(at / 1000, timezone.utc)], mwh * 4, places=6)
        self.assertEqual(sp.read_week({'series': [[1, None], ['x', 2], [2, True]]}), {})

    def test_week_stamp_is_smards_monday(self):
        self.assertEqual(sp.week_stamp(date(2025, 3, 30)), SPRING)
        self.assertEqual(sp.week_stamp(date(2025, 3, 24)), SPRING)
        self.assertEqual(sp.week_stamp(date(2025, 10, 26)), AUTUMN)
        stamps = set(json.loads(fixture('smard_4068_DE-LU_index_quarterhour.json'))['timestamps'])
        self.assertIn(SPRING, stamps)
        self.assertIn(AUTUMN, stamps)

    def test_spring_week_with_its_23_hour_day(self):
        get = FakeSmard()
        summary = self.run_week(date(2025, 3, 24), datetime(2025, 3, 31, 12, tzinfo=timezone.utc), get)
        self.assertEqual(summary['added'], 7)
        self.assertEqual(summary['requests'], 6)            # three indexes, three weekly files
        self.assertEqual(summary['problems'], [])
        days = sp.load(self.folder)
        self.assertEqual(sorted(days), [date(2025, 3, 24) + timedelta(days=i) for i in range(7)])
        short = days[date(2025, 3, 30)]
        self.assertEqual(short['start'], '2025-03-29T23:00:00+00:00')
        self.assertEqual(short['step_minutes'], 15)
        start_ms = 1743289200000                             # 2025-03-29T23:00Z
        end_ms = 1743372000000                               # 2025-03-30T22:00Z
        for filter_id, name in FILTERS.items():
            expected = [v * 4 for at, v in raw_points(filter_id, SPRING) if start_ms <= at < end_ms]
            self.assertEqual(len(short[name]), 92)
            for got, want in zip(short[name], expected):
                self.assertAlmostEqual(got, want, places=6)
        doc = self.year_doc()
        self.assertEqual((doc['zone'], doc['year'], doc['unit'], doc['license'], doc['attribution']),
                         ('DE-LU', 2025, 'MW', 'cc-by-4.0', 'Bundesnetzagentur | SMARD.de'))

    def test_autumn_week_with_its_25_hour_day(self):
        self.run_week(date(2025, 10, 20), datetime(2025, 10, 27, 12, tzinfo=timezone.utc), FakeSmard())
        long_day = sp.load(self.folder)[date(2025, 10, 26)]
        self.assertEqual(long_day['start'], '2025-10-25T22:00:00+00:00')
        self.assertEqual({len(long_day[n]) for n in FILTERS.values()}, {100})
        start_ms, end_ms = 1761429600000, 1761519600000      # 2025-10-25T22:00Z to 2025-10-26T23:00Z
        solar = [v * 4 for at, v in raw_points(4068, AUTUMN) if start_ms <= at < end_ms]
        self.assertEqual(long_day['solar'], [round(v, 2) for v in solar])

    def test_a_second_run_asks_nothing(self):
        now = datetime(2025, 3, 31, 12, tzinfo=timezone.utc)
        self.run_week(date(2025, 3, 24), now, FakeSmard())
        get = FakeSmard()
        summary = self.run_week(date(2025, 3, 24), now, get)
        self.assertEqual((summary['requests'], summary['added'], get.urls), (0, 0, []))

    def test_a_day_with_a_gap_is_incomplete_and_asked_again_only_while_recent(self):
        # One quarter-hour of offshore wind missing on 29 Mar, in DE-LU's file and in DE's (asked for then).
        hole = 1743235200000                                 # 2025-03-29T08:00Z

        def edit29(filter_id, stamp, payload):
            if filter_id == 1225:
                payload['series'] = [[at, None if at == hole else v] for at, v in payload['series']]

        now = datetime(2025, 3, 31, 12, tzinfo=timezone.utc)
        summary = self.run_week(date(2025, 3, 24), now, FakeSmard(edit=edit29, as_de=True))
        self.assertEqual(summary['added'], 6)
        self.assertEqual(summary['incomplete'], ['2025-03-29'])
        doc = self.year_doc()
        self.assertEqual(doc['incomplete'], {'2025-03-29': 'wind_offshore: 1 of 96 quarter-hours missing'})
        self.assertNotIn('2025-03-29', doc['days'])
        # Still recent: asked again, and taken once SMARD has it whole.
        summary = self.run_week(date(2025, 3, 24), now + timedelta(days=1), FakeSmard())
        self.assertEqual(summary['added'], 1)
        doc = self.year_doc()
        self.assertEqual(doc['incomplete'], {})
        self.assertIn('2025-03-29', doc['days'])

    def test_an_old_gap_is_not_asked_again(self):
        hole = 1743235200000

        def edit29(filter_id, stamp, payload):
            if filter_id == 4067:
                payload['series'] = [[at, None if at == hole else v] for at, v in payload['series']]

        first = datetime(2025, 3, 31, 12, tzinfo=timezone.utc)
        self.run_week(date(2025, 3, 24), first, FakeSmard(edit=edit29, as_de=True))
        get = FakeSmard()
        later = datetime(2025, 3, 29, 12, tzinfo=timezone.utc) + sp.RECHECK + timedelta(days=1)
        with mock.patch.object(sp, 'last_day', lambda now: date(2025, 3, 30)):
            summary = self.run_week(date(2025, 3, 24), later, get)
        self.assertEqual((summary['requests'], get.urls), (0, []))

    def test_a_weekly_file_that_does_not_answer_is_not_a_gap(self):
        down = f'{sp.SMARD_URL}/4067/DE-LU/4067_DE-LU_quarterhour_{SPRING}.json'
        summary = self.run_week(date(2025, 3, 24), datetime(2025, 3, 31, 12, tzinfo=timezone.utc),
                                FakeSmard(down={down}))
        self.assertEqual(summary['added'], 0)
        self.assertEqual(summary['incomplete'], [])
        self.assertTrue(any('wind_onshore' in p for p in summary['problems']))
        self.assertEqual(sp.load(self.folder), {})

    def test_a_week_the_zone_series_lacks_comes_from_germany(self):
        get = FakeSmard(drop_from_index={SPRING}, as_de=True)
        summary = self.run_week(date(2025, 3, 24), datetime(2025, 3, 31, 12, tzinfo=timezone.utc), get)
        self.assertEqual(summary['added'], 7)
        weekly = [u for u in get.urls if not u.endswith('index_quarterhour.json')]
        self.assertEqual(len(weekly), 3)
        self.assertTrue(all('/DE/' in u for u in weekly))
        self.assertEqual(sum('/DE/index_' in u for u in get.urls), 3)

    def test_days_the_zone_file_lacks_come_from_germany(self):
        # DE-LU's file of the week has nothing before 27 Mar (as its first weekly file of solar, 26 Dec 2016):
        # those days are taken from DE's file of the same week, the others from DE-LU's.
        zone_from = 1743030000000                            # 2025-03-26T23:00Z: 27 Mar, 00:00 Brussels time
        get = FakeSmard(as_de=True, zone_from=zone_from)
        summary = self.run_week(date(2025, 3, 24), datetime(2025, 3, 31, 12, tzinfo=timezone.utc), get)
        self.assertEqual((summary['added'], summary['incomplete']), (7, []))
        weekly = [u for u in get.urls if not u.endswith('index_quarterhour.json')]
        self.assertEqual(len(weekly), 6)                     # each series from DE-LU, then DE
        days = sp.load(self.folder)
        start_ms = int(datetime(2025, 3, 23, 23, tzinfo=timezone.utc).timestamp() * 1000)
        expected = [round(v * 4, 2) for at, v in raw_points(4068, SPRING) if start_ms <= at < start_ms + 86400000]
        self.assertEqual(days[date(2025, 3, 24)]['solar'], expected)

    def test_last_day_is_yesterday_in_brussels(self):
        self.assertEqual(sp.last_day(datetime(2025, 3, 30, 22, 30, tzinfo=timezone.utc)), date(2025, 3, 30))
        self.assertEqual(sp.last_day(datetime(2025, 3, 30, 21, 30, tzinfo=timezone.utc)), date(2025, 3, 29))


if __name__ == '__main__':
    unittest.main()
