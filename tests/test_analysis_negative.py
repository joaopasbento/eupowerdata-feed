"""Tests for the hours and runs of negative prices (analysis_negative.py), on
real days of the price history (tests/fixtures/analysis/price-days.json.gz)
and on synthetic ones.

Run from the repository root:  python -m unittest discover -s tests -v

The expected numbers of the real days were counted by reading the prices of
DE-LU from 23 to 26 Dec 2023 (hourly; each day starts at 23:00 UTC):

  23 Dec  0.04, -0.01, -0.01, -0.02, -0.01, 0.0, 0.1, ...  (all positive to the end, 7.74)
  24 Dec  0.0, then 23 negative hours to the end (-0.03 ... -6.09)
  25 Dec  13 negative hours (-3.98 ... -0.02), 0.0 at 11:00 UTC, then positive (0.01, 2.48, ...)
  26 Dec  0.0, 12 negative hours (-0.02 ... -0.04), 0.0, then positive

so the longest negative run starts at 00:00 UTC on 24 Dec and ends at 12:00 UTC on 25 Dec (23 + 13 = 36
hours, across midnight), and the longest run at or below zero starts an hour earlier (the 0.0 at 23:00
UTC on 23 Dec) and ends an hour later (the 0.0 at 12:00 UTC on 25 Dec): 24 + 14 = 38 hours.
"""

import json
import unittest
from datetime import date

import analysis_negative as an
from test_analysis_battery import NOW, SOURCES, real_days


def block(start, prices, step=60):
    return {'start': start, 'step_minutes': step, 'prices': list(prices), 'source': 'test'}


def by_field(doc, name):
    t = doc['tables'][name]
    return [dict(zip(t['fields'], row)) for row in t['rows']]


class RealDays(unittest.TestCase):

    def setUp(self):
        self.doc = an.build('DE-LU', real_days('DE-LU', '2023-12-23', '2023-12-26'), NOW, SOURCES)

    def test_daily_hours(self):
        self.assertEqual(self.doc['tables']['daily']['fields'], ['date', 'step_minutes', 'negative_h', 'zero_h'])
        self.assertEqual(self.doc['tables']['daily']['rows'], [
            ['2023-12-23', 60, 4.0, 1.0], ['2023-12-24', 60, 23.0, 1.0],
            ['2023-12-25', 60, 13.0, 1.0], ['2023-12-26', 60, 12.0, 2.0]])

    def test_longest_runs_across_midnight(self):
        (month,) = by_field(self.doc, 'monthly')
        self.assertEqual(month, {
            'month': '2023-12', 'days': 4, 'days_hourly': 4, 'days_quarter': 0,
            'negative_h': 52.0, 'zero_h': 5.0,
            'longest_negative_h': 36.0, 'longest_negative_start': '2023-12-24T00:00:00+00:00',
            'longest_negative_end': '2023-12-25T12:00:00+00:00',
            'longest_nonpositive_h': 38.0, 'longest_nonpositive_start': '2023-12-23T23:00:00+00:00',
            'longest_nonpositive_end': '2023-12-25T13:00:00+00:00'})
        (year,) = by_field(self.doc, 'yearly')
        self.assertEqual({k: v for k, v in year.items() if k != 'year'},
                         {k: v for k, v in month.items() if k != 'month'})

    def test_matrix_in_local_time(self):
        # Berlin is UTC+1 in December: the negative hours of 24 Dec (UTC 00:00-22:00) are local 01-23,
        # of 23 Dec local 01-04, of 25 Dec local 00-12 and of 26 Dec local 01-12.
        rows = by_field(self.doc, 'matrix')
        self.assertEqual(len(rows), 24)
        december = {row['hour_local']: row['m12'] for row in rows}
        expected = {h: 0.0 for h in range(24)}
        for hours in (range(1, 24), range(1, 5), range(0, 13), range(1, 13)):
            for h in hours:
                expected[h] += 1
        self.assertEqual(december, expected)
        self.assertEqual((december[0], december[1], december[12], december[13], december[23]), (1, 4, 3, 1, 1))
        self.assertEqual(sum(december.values()), 52.0)
        self.assertTrue(all(row['m01'] == 0.0 for row in rows))


class Runs(unittest.TestCase):

    def test_run_across_midnight_and_a_zero_extending_it(self):
        day1 = [50.0] * 21 + [-1.0, -2.0, -3.0]
        day2 = [-4.0, -5.0, 0.0, 10.0] + [20.0] * 20
        doc = an.build('DE-LU', [(date(2026, 6, 1), block('2026-05-31T22:00:00+00:00', day1)),
                                 (date(2026, 6, 2), block('2026-06-01T22:00:00+00:00', day2))], NOW, SOURCES)
        (june,) = by_field(doc, 'monthly')
        self.assertEqual((june['longest_negative_h'], june['longest_negative_start'], june['longest_negative_end']),
                         (5.0, '2026-06-01T19:00:00+00:00', '2026-06-02T00:00:00+00:00'))
        self.assertEqual((june['longest_nonpositive_h'], june['longest_nonpositive_end']),
                         (6.0, '2026-06-02T01:00:00+00:00'))

    def test_a_missing_day_breaks_a_run(self):
        doc = an.build('DE-LU', [(date(2026, 6, 1), block('2026-05-31T22:00:00+00:00', [5.0] * 22 + [-1.0] * 2)),
                                 (date(2026, 6, 3), block('2026-06-02T22:00:00+00:00', [-1.0] * 3 + [5.0] * 21))],
                       NOW, SOURCES)
        (june,) = by_field(doc, 'monthly')
        self.assertEqual((june['longest_negative_h'], june['longest_negative_start']),
                         (3.0, '2026-06-02T22:00:00+00:00'))

    def test_a_run_counts_for_the_month_it_started_in(self):
        doc = an.build('DE-LU', [(date(2026, 6, 30), block('2026-06-29T22:00:00+00:00', [5.0] * 23 + [-1.0])),
                                 (date(2026, 7, 1), block('2026-06-30T22:00:00+00:00', [-1.0] * 4 + [5.0] * 20))],
                       NOW, SOURCES)
        june, july = by_field(doc, 'monthly')
        self.assertEqual((june['negative_h'], june['longest_negative_h'], june['longest_negative_end']),
                         (1.0, 5.0, '2026-07-01T02:00:00+00:00'))
        self.assertEqual((july['negative_h'], july['longest_negative_h'], july['longest_negative_start']),
                         (4.0, 0.0, None))

    def test_a_run_across_the_move_to_quarter_hours(self):
        # The last hour of 30 Sep 2025 and the first two quarter-hours of 1 Oct: 1.5 hours.
        doc = an.build('DE-LU', [
            (date(2025, 9, 30), block('2025-09-29T22:00:00+00:00', [5.0] * 23 + [-1.0])),
            (date(2025, 10, 1), block('2025-09-30T22:00:00+00:00', [-1.0, -2.0] + [5.0] * 94, 15))], NOW, SOURCES)
        september, october = by_field(doc, 'monthly')
        self.assertEqual((september['longest_negative_h'], september['longest_negative_end']),
                         (1.5, '2025-09-30T22:30:00+00:00'))
        self.assertEqual(october['negative_h'], 0.5)
        self.assertEqual(by_field(doc, 'daily')[1], {'date': '2025-10-01', 'step_minutes': 15,
                                                     'negative_h': 0.5, 'zero_h': 0.0})

    def test_portugal_matrix_is_an_hour_behind(self):
        # The first hour of the delivery day 15 Jan (23:00 UTC on the 14th) is 00:00 in Brussels and Berlin
        # but 23:00 in Lisbon; it stays in January (the delivery day's month).
        day = [(date(2026, 1, 15), block('2026-01-14T23:00:00+00:00', [-1.0] + [5.0] * 23))]
        for zone, hour in (('DE-LU', 0), ('PT', 23)):
            rows = by_field(an.build(zone, day, NOW, SOURCES), 'matrix')
            self.assertEqual([(r['year'], r['hour_local']) for r in rows if r['m01']], [('2026', hour)], zone)


class MoveToQuarterHours(unittest.TestCase):

    def test_september_and_october_2025(self):
        doc = an.build('DE-LU', real_days('DE-LU', '2025-09-29', '2025-10-02'), NOW, SOURCES)
        json.dumps(doc)
        self.assertEqual([(r['date'], r['step_minutes']) for r in by_field(doc, 'daily')],
                         [('2025-09-29', 60), ('2025-09-30', 60), ('2025-10-01', 15), ('2025-10-02', 15)])
        self.assertEqual([(r['month'], r['days'], r['days_hourly'], r['days_quarter']) for r in by_field(doc, 'monthly')],
                         [('2025-09', 2, 2, 0), ('2025-10', 2, 0, 2)])
        (year,) = by_field(doc, 'yearly')
        self.assertEqual((year['days'], year['days_hourly'], year['days_quarter']), (4, 2, 2))
        # Each day is counted at its own step, from its own intervals only.
        for (day, blk), row in zip(real_days('DE-LU', '2025-09-29', '2025-10-02'), by_field(doc, 'daily')):
            step = blk['step_minutes'] / 60
            self.assertEqual(row['negative_h'], round(sum(step for p in blk['prices'] if p < 0), 2))

    def test_a_month_with_both_switzerland_november_2026(self):
        doc = an.build('CH', real_days('CH', '2026-11-01', '2026-11-06'), NOW, SOURCES)
        (month,) = by_field(doc, 'monthly')
        self.assertEqual((month['days'], month['days_hourly'], month['days_quarter']), (6, 3, 3))


if __name__ == '__main__':
    unittest.main()
