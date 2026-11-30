"""Tests for the theoretical battery revenue (analysis_battery.py), on real
days of the price history (tests/fixtures/analysis/price-days.json.gz, a few
days of DE-LU, CH and PT taken from the history as it was on 26 Nov 2026) and
on synthetic ones.

Run from the repository root:  python -m unittest discover -s tests -v

The expected revenues of the real days were worked out apart from the
dynamic programming under test, with this argument. A schedule that charges k
intervals and discharges k earns at most 0.85 x (the k highest prices of the
day) - (the k lowest), whatever their order; the gain of each extra interval,
0.85 x the k-th highest - the k-th lowest, only shrinks as k grows, so the
bound is largest at the last k (up to the battery's limit K) whose gain is
positive. When the k lowest intervals of the day all come before its k
highest, charging the first and discharging the second is a schedule the
battery may follow, so the bound is reached and is the optimum. The days below
were chosen because that holds; the intervals and the sums are written out.
"""

import gzip
import itertools
import json
import os
import random
import unittest
from datetime import date, datetime, timezone

import analysis_battery as ab

FIXTURE = os.path.join(os.path.dirname(__file__), 'fixtures', 'analysis', 'price-days.json.gz')
NOW = datetime(2026, 11, 30, 12, tzinfo=timezone.utc)
SOURCES = [{'name': 'test', 'license': None, 'license_url': None, 'attribution': None, 'role': 'day-ahead prices'}]


def real_days(zone, first=None, last=None):
    """[(date, block)] of the fixture's days of a zone, in order, between two ISO dates (inclusive)."""
    with gzip.open(FIXTURE, 'rt', encoding='utf-8') as f:
        days = json.load(f)[zone]
    return [(date.fromisoformat(d), block) for d, block in sorted(days.items())
            if (first is None or d >= first) and (last is None or d <= last)]


def real_day(zone, day):
    (found,) = real_days(zone, day, day)
    return found[1]


def brute_force(prices):
    """{intervals charged: best cash} over every assignment of idle / charge / discharge to the intervals
    that never discharges more than it has charged and ends empty (cash in price units, before x MWh)."""
    best = {}
    for plan in itertools.product((0, 1, -1), repeat=len(prices)):
        charged = held = 0
        cash = 0.0
        for action, price in zip(plan, prices):
            if action == 1:
                charged += 1
                held += 1
                cash -= price
            elif action == -1:
                held -= 1
                cash += 0.85 * price
                if held < 0:
                    break
        else:
            if held == 0 and cash > best.get(charged, float('-inf')):
                best[charged] = cash
    return best


def brute_force_revenue(best, step_minutes, hours):
    limit = hours * 60 // step_minutes
    return max(cash for charged, cash in best.items() if charged <= limit) * step_minutes / 60


def bound_schedule(prices, limit):
    """(charge positions, discharge positions) of the sorting argument (see the module's docstring),
    and whether every charge comes before every discharge (the bound is then reached)."""
    low = sorted(range(len(prices)), key=lambda i: (prices[i], i))
    high = sorted(range(len(prices)), key=lambda i: (-prices[i], i))
    k = 0
    while k < limit and 0.85 * prices[high[k]] - prices[low[k]] > 0:
        k += 1
    charge, discharge = sorted(low[:k]), sorted(high[:k])
    return charge, discharge, (not k or max(charge) < min(discharge))


class RealDays(unittest.TestCase):

    def check(self, zone, day, step, length, spread, expected):
        block = real_day(zone, day)
        self.assertEqual((block['step_minutes'], len(block['prices'])), (step, length))
        found = ab.revenues(block['prices'], step)
        doc = ab.build(zone, real_days(zone, day, day), NOW, SOURCES)
        row = dict(zip(doc['tables']['daily']['fields'], doc['tables']['daily']['rows'][0]))
        self.assertEqual(row['spread'], spread)
        for hours, value in expected.items():
            self.assertAlmostEqual(found[hours], value, places=9)
            self.assertLessEqual(abs(row[f'revenue_{hours}h'] - value), 0.005 + 1e-9)

    def test_negative_prices_de_lu_2025_05_11(self):
        # Hourly, a Sunday in May: the price falls to -250.32 at 13:00 UTC.
        # 1 h: charge hour 13 (-250.32), discharge hour 20 (124.86):
        #      0.85 x 124.86 - (-250.32) = 106.131 + 250.32 = 356.451
        # 2 h: charge 13, 14 (-250.32, -230.98), discharge 19, 20 (117.11, 124.86):
        #      0.85 x 241.97 + 481.30 = 205.6745 + 481.30 = 686.9745
        # 4 h: charge 12-15 (-212.82, -250.32, -230.98, -110.06; sum -804.18),
        #      discharge 19-22 (117.11, 124.86, 109.55, 98.45; sum 449.97):
        #      0.85 x 449.97 + 804.18 = 382.4745 + 804.18 = 1186.6545
        # spread = 124.86 - (-250.32) = 375.18
        self.check('DE-LU', '2025-05-11', 60, 24, 375.18, {1: 356.451, 2: 686.9745, 4: 1186.6545})

    def test_day_of_23_hours_ch_2026_03_29(self):
        # Switzerland, still hourly on the day the clocks went forward: 23 hours.
        # 1 h: charge hour 12 (2.51), discharge 17 (121.74): 0.85 x 121.74 - 2.51 = 103.479 - 2.51 = 100.969
        # 2 h: charge 12, 13 (2.51, 6.05; 8.56), discharge 17, 19 (121.74, 121.67; 243.41):
        #      0.85 x 243.41 - 8.56 = 206.8985 - 8.56 = 198.3385
        # 4 h: charge 11-14 (13.28, 2.51, 6.05, 6.65; 28.49), discharge 17-20 (121.74, 121.25, 121.67,
        #      121.44; 486.10): 0.85 x 486.10 - 28.49 = 413.185 - 28.49 = 384.695
        # spread = 121.74 - 2.51 = 119.23
        self.check('CH', '2026-03-29', 60, 23, 119.23, {1: 100.969, 2: 198.3385, 4: 384.695})

    def test_day_of_25_hours_ch_2025_10_26(self):
        # Switzerland, hourly, the day the clocks went back: 25 hours.
        # 1 h: charge hour 13 (18.90), discharge 19 (117.99): 0.85 x 117.99 - 18.90 = 100.2915 - 18.90 = 81.3915
        # 2 h: charge 13, 15 (18.90, 22.05; 40.95), discharge 18, 19 (113.00, 117.99; 230.99):
        #      0.85 x 230.99 - 40.95 = 196.3415 - 40.95 = 155.3915
        # 4 h: charge 12-15 (25.00, 18.90, 45.50, 22.05; 111.45), discharge 18-21 (113.00, 117.99, 112.40,
        #      108.50; 451.89): 0.85 x 451.89 - 111.45 = 384.1065 - 111.45 = 272.6565
        # spread = 117.99 - 18.90 = 99.09
        self.check('CH', '2025-10-26', 60, 25, 99.09, {1: 81.3915, 2: 155.3915, 4: 272.6565})

    def test_day_of_25_hours_by_the_quarter_hour_de_lu_2025_10_26(self):
        # The same day in Germany, by the quarter-hour: 100 intervals of 0.25 MWh, K = 4, 8 and 16.
        # 1 h: charge quarters 43, 59, 61, 62 (-1.05, -1.05, -1.03, -1.04; sum -4.17), discharge 75-78
        #      (46.48, 47.82, 43.86, 49.34; sum 187.50): 0.25 x (0.85 x 187.50 + 4.17) = 0.25 x 163.545
        #      = 40.88625
        block = real_day('DE-LU', '2025-10-26')
        p = block['prices']
        self.assertEqual([p[i] for i in (43, 59, 61, 62)], [-1.05, -1.05, -1.03, -1.04])
        self.assertEqual([p[i] for i in (75, 76, 77, 78)], [46.48, 47.82, 43.86, 49.34])
        expected = {1: 40.88625}
        # 2 h and 4 h by the same argument, the positions found by sorting (not by the code under test).
        for hours in (2, 4):
            charge, discharge, reached = bound_schedule(p, hours * 4)
            self.assertTrue(reached)
            expected[hours] = 0.25 * (0.85 * sum(p[i] for i in discharge) - sum(p[i] for i in charge))
        self.assertAlmostEqual(expected[2], 77.047, places=9)
        self.assertAlmostEqual(expected[4], 115.261125, places=9)
        self.check('DE-LU', '2025-10-26', 15, 100, 50.39, expected)


class Exact(unittest.TestCase):

    def test_matches_brute_force_on_short_days(self):
        draw = random.Random(20261130)
        for case in range(80):
            n = draw.randint(1, 8)
            prices = [round(draw.uniform(-80, 200), 2) for _ in range(n)]
            if case % 5 == 0:
                prices = [draw.choice((-10.0, 0.0, 10.0, 50.0)) for _ in range(n)]   # ties
            best = brute_force(prices)
            for step in (60, 15):
                found = ab.revenues(prices, step)
                for hours in ab.DURATIONS:
                    self.assertAlmostEqual(found[hours], brute_force_revenue(best, step, hours), places=9,
                                           msg=f'{prices} step {step} {hours} h')

    def test_order_matters_and_only_what_was_charged_is_discharged(self):
        # The high price comes first: nothing to discharge yet, so nothing to earn.
        self.assertEqual(ab.revenues([100.0, 10.0], 60), {1: 0.0, 2: 0.0, 4: 0.0})
        # Charge 10, discharge 100: 0.85 x 100 - 10 = 75; the 1 h battery cannot use the second pair.
        found = ab.revenues([10.0, 100.0, 20.0, 90.0], 60)
        self.assertAlmostEqual(found[1], 75.0)
        self.assertAlmostEqual(found[2], 75.0 + 0.85 * 90 - 20)
        # Being paid to charge is worth it even with nothing dear to sell into (discharge at 0).
        self.assertAlmostEqual(ab.revenues([-50.0, 0.0], 60)[1], 50.0)
        # A quarter-hour is 0.25 MWh: the same prices earn a quarter, and the 1 h battery charges 4 of them.
        self.assertAlmostEqual(ab.revenues([10.0, 100.0], 15)[1], 0.25 * 75.0)


class Build(unittest.TestCase):

    def test_tables_and_the_move_to_quarter_hours(self):
        days = real_days('DE-LU', '2025-09-29', '2025-10-02')
        doc = ab.build('DE-LU', days, NOW, SOURCES)
        json.dumps(doc)
        self.assertEqual(doc['analysis'], 'battery')
        self.assertEqual((doc['first_day'], doc['last_day']), ('2025-09-29', '2025-10-02'))
        self.assertEqual(doc['tables']['daily']['fields'], ab.DAILY_FIELDS)
        self.assertEqual([row[:2] for row in doc['tables']['daily']['rows']],
                         [['2025-09-29', 60], ['2025-09-30', 60], ['2025-10-01', 15], ['2025-10-02', 15]])
        # Each day at its own step: the row is what that day's prices alone give at that step.
        for (day, block), row in zip(days, doc['tables']['daily']['rows']):
            found = ab.revenues(block['prices'], block['step_minutes'])
            self.assertEqual(row[3:], [round(found[h], 2) for h in ab.DURATIONS])
        monthly = doc['tables']['monthly']
        self.assertEqual(monthly['fields'], ['month', 'days', 'days_hourly', 'days_quarter', 'revenue_1h',
                                             'revenue_2h', 'revenue_4h', 'mean_spread'])
        self.assertEqual([row[:4] for row in monthly['rows']], [['2025-09', 2, 2, 0], ['2025-10', 2, 0, 2]])
        yearly = doc['tables']['yearly']['rows']
        self.assertEqual(yearly[0][:4], ['2025', 4, 2, 2])
        daily = doc['tables']['daily']['rows']
        self.assertAlmostEqual(yearly[0][4], sum(row[3] for row in daily), places=6)
        self.assertAlmostEqual(yearly[0][7], round(sum(row[2] for row in daily) / 4, 2), places=6)

    def test_a_month_with_hourly_and_quarter_hourly_days(self):
        # Switzerland moved to quarter-hours on 4 Nov 2026.
        doc = ab.build('CH', real_days('CH', '2026-11-01', '2026-11-06'), NOW, SOURCES)
        self.assertEqual([row[1] for row in doc['tables']['daily']['rows']], [60, 60, 60, 15, 15, 15])
        self.assertEqual(doc['tables']['monthly']['rows'][0][:4], ['2026-11', 6, 3, 3])

    def test_previous_rows_are_reused_only_when_old_and_matching(self):
        days = real_days('DE-LU')
        cold = ab.build('DE-LU', days, NOW, SOURCES)
        self.assertEqual(ab.build('DE-LU', days, NOW, SOURCES, previous=json.loads(json.dumps(cold))), cold)
        # Mark the old rows: the ones older than 40 days before the last day (23 Nov 2026 -> 14 Oct 2026)
        # with the same step are taken as they are; the newer ones are recomputed.
        previous = json.loads(json.dumps(cold))
        for row in previous['tables']['daily']['rows']:
            row[3] = -1.0
        previous['tables']['daily']['rows'][0][1] = 15     # 2023-12-23 was hourly: not reused
        warm = ab.build('DE-LU', days, NOW, SOURCES, previous=previous)
        for old, new in zip(cold['tables']['daily']['rows'], warm['tables']['daily']['rows']):
            if old[0] < '2026-10-14' and old[0] != '2023-12-23':
                self.assertEqual(new[3], -1.0, old[0])
            else:
                self.assertEqual(new, old, old[0])
        # A file of another method is not reused.
        previous['method'] = 'older method'
        self.assertEqual(ab.build('DE-LU', days, NOW, SOURCES, previous=previous), cold)

    def test_empty_history(self):
        doc = ab.build('DE-LU', [], NOW, SOURCES)
        self.assertEqual(doc['tables']['daily']['rows'], [])
        self.assertIsNone(doc['last_day'])


class Summary(unittest.TestCase):

    def doc(self, zone, rows):
        return {'zone': zone, 'last_day': rows[-1][0], 'sources': SOURCES,
                'tables': {'daily': {'fields': ab.DAILY_FIELDS, 'rows': rows}}}

    def test_ranking(self):
        a = self.doc('AT', [['2025-11-01', 60, 10.0, 5.0, 9.0, 15.0],      # outside AT's last 365 days
                            ['2025-12-01', 60, 10.0, 7.0, 9.0, 15.0],
                            ['2026-11-20', 15, 10.0, 1.0, 2.0, 3.0]])
        b = self.doc('BE', [['2025-11-26', 15, 10.0, 3.0, 4.0, 5.0],       # inside BE's: ends 2026-11-25
                            ['2026-11-25', 15, 10.0, 6.0, 1.0, 1.0]])
        doc = ab.summary({'AT': a, 'BE': b}, NOW)
        json.dumps(doc)
        self.assertEqual((doc['zone'], doc['first_day'], doc['last_day']), ('all', '2025-11-26', '2026-11-25'))
        table = doc['tables']['ranking']
        self.assertEqual(table['fields'], ['period', 'duration_h', 'rank', 'zone', 'revenue', 'days'])
        self.assertEqual(table['rows'], [
            ['last_12_months', 1, 1, 'BE', 9.0, 2], ['last_12_months', 1, 2, 'AT', 8.0, 2],
            ['last_12_months', 2, 1, 'AT', 11.0, 2], ['last_12_months', 2, 2, 'BE', 5.0, 2],
            ['last_12_months', 4, 1, 'AT', 18.0, 2], ['last_12_months', 4, 2, 'BE', 6.0, 2],
            ['2026', 1, 1, 'BE', 6.0, 1], ['2026', 1, 2, 'AT', 1.0, 1],
            ['2026', 2, 1, 'AT', 2.0, 1], ['2026', 2, 2, 'BE', 1.0, 1],
            ['2026', 4, 1, 'AT', 3.0, 1], ['2026', 4, 2, 'BE', 1.0, 1]])
        self.assertEqual(doc['sources'], SOURCES)


if __name__ == '__main__':
    unittest.main()
