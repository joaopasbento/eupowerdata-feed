"""Tests for the last complete week of a zone (analysis_week.py), on real days
of the price history (tests/fixtures/analysis/price-days.json.gz: DE-LU and PT
from 9 to 23 Nov 2026 and from 17 to 23/24 Nov 2025, all by the quarter-hour).

Run from the repository root:  python -m unittest discover -s tests -v

The expected values are computed in the tests from the raw lists of prices,
apart from the code under test, by slicing the delivery days by hand: in
Germany the local day is the delivery day (the same clock as Brussels), so a
week is seven whole delivery days; Lisbon is an hour behind Brussels, so its
local day d is the delivery day d without its first hour (4 quarter-hours,
which are 23:00-24:00 of the day before in Lisbon) plus the first hour of the
delivery day d + 1.
"""

import json
import unittest
from datetime import date, timedelta
from zoneinfo import ZoneInfo

import analysis_week as aw
from test_analysis_battery import NOW, SOURCES, real_days


def prices(zone, first, last):
    return {d.isoformat(): b['prices'] for d, b in real_days(zone, first, last)}


def stats(days, peak_days):
    """The metrics of a week from its seven local days (lists of quarter-hour prices) and the peak parts
    (08:00-20:00 local) of its Monday to Friday."""
    values = [p for day in days for p in day]
    peak = [p for day in peak_days for p in day]
    return {'mean': round(sum(values) / len(values), 2), 'min': round(min(values), 2),
            'max': round(max(values), 2), 'peak_mean': round(sum(peak) / len(peak), 2),
            'mean_daily_spread': round(sum(max(d) - min(d) for d in days) / 7, 2),
            'negative_h': round(0.25 * sum(1 for p in values if p < 0), 2)}


def german_week(monday):
    raw = prices('DE-LU', '2025-01-01', '2026-12-31')
    days = [raw[(monday + timedelta(days=i)).isoformat()] for i in range(7)]
    assert all(len(d) == 96 for d in days)
    return stats(days, [d[32:80] for d in days[:5]])          # quarters 32-79 = 08:00-20:00


def lisbon_week(monday):
    raw = prices('PT', '2025-01-01', '2026-12-31')
    delivery = [raw[(monday + timedelta(days=i)).isoformat()] for i in range(8)]
    assert all(len(d) == 96 for d in delivery)
    days = [delivery[i][4:] + delivery[i + 1][:4] for i in range(7)]
    # 08:00-20:00 in Lisbon is 09:00-21:00 in Brussels: quarters 36-83 of the delivery day.
    return stats(days, [delivery[i][36:84] for i in range(5)])


def rows(doc):
    t = doc['tables']['weeks']
    return {row[0]: dict(zip(t['fields'], row)) for row in t['rows']}


class Germany(unittest.TestCase):

    def setUp(self):
        self.doc = aw.build('DE-LU', real_days('DE-LU'), NOW, SOURCES)
        json.dumps(self.doc)

    def test_the_three_weeks(self):
        weeks = rows(self.doc)
        self.assertEqual(self.doc['tables']['weeks']['fields'],
                         ['period', 'iso_week', 'start', 'end', 'mean', 'min', 'max', 'peak_mean',
                          'mean_daily_spread', 'negative_h'])
        # The history ends on Monday 23 Nov 2026: the last complete week is 16-22 Nov (W47).
        self.assertEqual([(w['period'], w['iso_week'], w['start'], w['end']) for w in weeks.values()], [
            ('last', '2026-W47', '2026-11-16', '2026-11-22'),
            ('previous', '2026-W46', '2026-11-09', '2026-11-15'),
            ('last_year', '2025-W47', '2025-11-17', '2025-11-23')])
        for period, monday in (('last', date(2026, 11, 16)), ('previous', date(2026, 11, 9)),
                               ('last_year', date(2025, 11, 17))):
            self.assertEqual({k: weeks[period][k] for k in aw.METRICS}, german_week(monday), period)
        self.assertEqual([weeks['last'][k] for k in aw.METRICS], [197.66, 78.45, 281.0, 218.36, 113.58, 0.0])

    def test_comparison(self):
        t = self.doc['tables']['comparison']
        self.assertEqual(t['fields'], ['metric', 'last', 'previous', 'delta_previous', 'last_year',
                                       'delta_last_year', 'pct_previous', 'pct_last_year'])
        table = {row[0]: row for row in t['rows']}
        self.assertEqual(list(table), aw.METRICS)
        # mean: 197.66 vs 244.57 the week before and 104.91 a year before.
        self.assertEqual(table['mean'], ['mean', 197.66, 244.57, -46.91, 104.91, 92.75,
                                         round(100 * -46.91 / 244.57, 2), round(100 * 92.75 / 104.91, 2)])
        # min has no percentage; negative_h has none when the base is 0.
        self.assertEqual(table['min'][6:], [None, None])
        self.assertEqual(table['negative_h'][1:], [0.0, 0.0, 0.0, 0.0, 0.0, None, None])

    def test_a_week_missing_from_the_history(self):
        doc = aw.build('DE-LU', real_days('DE-LU', '2026-11-09'), NOW, SOURCES)
        last_year = rows(doc)['last_year']
        self.assertEqual((last_year['iso_week'], last_year['start'], last_year['mean']), ('2025-W47', '2025-11-17', None))
        mean = next(row for row in doc['tables']['comparison']['rows'] if row[0] == 'mean')
        self.assertEqual(mean[4:], [None, None, round(100 * -46.91 / 244.57, 2), None])

    def test_no_complete_week(self):
        doc = aw.build('DE-LU', real_days('DE-LU', '2026-11-17', '2026-11-22'), NOW, SOURCES)
        self.assertEqual((doc['tables']['weeks']['rows'], doc['tables']['comparison']['rows']), ([], []))


class Portugal(unittest.TestCase):

    def test_the_week_on_lisbon_time(self):
        weeks = rows(aw.build('PT', real_days('PT'), NOW, SOURCES))
        self.assertEqual(weeks['last']['iso_week'], '2026-W47')
        for period, monday in (('last', date(2026, 11, 16)), ('previous', date(2026, 11, 9)),
                               ('last_year', date(2025, 11, 17))):
            self.assertEqual({k: weeks[period][k] for k in aw.METRICS}, lisbon_week(monday), period)
        # The week had 7.25 negative hours in Portugal (29 quarter-hours).
        self.assertEqual(weeks['last']['negative_h'], 7.25)

    def test_the_last_hour_of_sunday_is_in_the_next_delivery_day(self):
        # With the history ending on the delivery day of Sunday 22 Nov, Germany's week of 16-22 Nov is
        # complete, but Portugal's is not: 23:00-24:00 of Sunday in Lisbon is in the delivery day of 23 Nov.
        de = rows(aw.build('DE-LU', real_days('DE-LU', None, '2026-11-22'), NOW, SOURCES))
        pt = rows(aw.build('PT', real_days('PT', None, '2026-11-22'), NOW, SOURCES))
        self.assertEqual(de['last']['iso_week'], '2026-W47')
        self.assertEqual((pt['last']['iso_week'], pt['previous']['iso_week']), ('2026-W46', '2026-W45'))
        self.assertIsNone(pt['previous']['mean'])               # 2-8 Nov is not in the fixture

    def test_local_day_lengths(self):
        lisbon, berlin = ZoneInfo('Europe/Lisbon'), ZoneInfo('Europe/Berlin')
        self.assertEqual([aw.day_hours(date(2026, 3, 29), tz) for tz in (lisbon, berlin)], [23, 23])
        self.assertEqual([aw.day_hours(date(2025, 10, 26), tz) for tz in (lisbon, berlin)], [25, 25])
        self.assertEqual(aw.day_hours(date(2026, 11, 16), lisbon), 24)


if __name__ == '__main__':
    unittest.main()
