"""Tests for the capture prices (analysis_capture.py). Hand-checkable small days for the arithmetic (the capture
price, the rate, the hourly-vs-quarter-hour matching, the PVGIS profile), and real excerpts
(tests/fixtures/analysis, taken on 30 Nov 2026) for the rest: four days of DE-LU's price history around the
clock changes of 2025 (SMARD, CC BY 4.0), SMARD's actual generation of those weeks (read through
smard_production.py), an excerpt of a PVGIS seriescalc answer, and an answer of netztransparenz.de's
Monatsmarktwerte service with its shape but made-up numbers (its content may not be reproduced).
No network.

Run from the repository root:  python -m unittest discover -s tests -v

The expected numbers are worked out by hand, or read from the raw files apart from the code under test.
"""

import contextlib
import io
import json
import os
import shutil
import tempfile
import unittest
from datetime import date, datetime, timezone
from unittest import mock

import analysis_capture as cap
import smard_production as sp
from feed_common import Response
from test_smard_production import FakeSmard, raw_points, SPRING, AUTUMN

HERE = os.path.dirname(os.path.abspath(__file__))
FIXTURES = os.path.join(HERE, 'fixtures', 'analysis')
NOW = datetime(2026, 11, 30, 12, tzinfo=timezone.utc)
PRICE_SOURCE = {'name': 'SMARD (Bundesnetzagentur), day-ahead prices', 'license': 'cc-by-4.0',
                'license_url': 'https://creativecommons.org/licenses/by/4.0/',
                'attribution': 'Bundesnetzagentur | SMARD.de', 'role': 'day-ahead prices'}


def load_fixture(name):
    with open(os.path.join(FIXTURES, name), encoding='utf-8') as f:
        return json.load(f)


def summer_day(step, prices):
    """A price block of 2 Jun 2025 (24 hours, starting 22:00 UTC the day before)."""
    return {'start': '2025-06-01T22:00:00+00:00', 'step_minutes': step, 'prices': prices}


def gen_day(solar, onshore=None, offshore=None):
    zeros = [0.0] * len(solar)
    return {'start': '2025-06-01T22:00:00+00:00', 'step_minutes': 15, 'solar': solar,
            'wind_onshore': onshore or zeros, 'wind_offshore': offshore or zeros}


def rows(doc, table):
    t = doc['tables'][table]
    return [dict(zip(t['fields'], r)) for r in t['rows']]


class HandCheckedTest(unittest.TestCase):

    def test_capture_price_and_rate_on_an_hourly_day(self):
        # Hourly prices 0, 1, ..., 23 EUR/MWh. Solar only in the hours starting 08:00 and 10:00 UTC (10:00
        # and 12:00 Berlin time): the quarter-hours 4, 4, 4, 4 (mean 4 MW) and 0, 8, 8, 0 (mean 4 MW).
        # Those hours are the 11th and 13th of the day (it starts at 22:00 UTC): prices 10 and 12.
        prices = [float(h) for h in range(24)]
        solar = [0.0] * 96
        solar[40:44] = [4, 4, 4, 4]
        solar[48:52] = [0, 8, 8, 0]
        doc = cap.build('DE-LU', [(date(2025, 6, 2), summer_day(60, prices))], NOW, [PRICE_SOURCE],
                        production={date(2025, 6, 2): gen_day(solar)})
        month = rows(doc, 'monthly')[0]
        self.assertEqual(month['month'], '2025-06')
        self.assertEqual((month['days'], month['days_hourly'], month['days_quarter']), (1, 1, 0))
        self.assertEqual(month['mean_price'], 11.5)                     # (0 + ... + 23) / 24
        self.assertEqual(month['solar_capture_price'], 11.0)            # (10 x 4 + 12 x 4) / 8
        self.assertEqual(month['solar_capture_rate'], round(11 / 11.5, 4))
        self.assertEqual(month['solar_basis'], 'actual-smard')
        self.assertIsNone(month['wind_capture_price'])                  # no wind at all that day
        self.assertEqual(rows(doc, 'yearly')[0]['year'], 2025)
        self.assertEqual(rows(doc, 'yearly')[0]['solar_capture_price'], 11.0)

    def test_quarter_hour_day_weighs_each_quarter(self):
        # The same generation on a quarter-hour day: the hour at index 12 has the prices 100, 0, 0, 100, and
        # all the solar falls in its two middle quarters, so it earned 0. On an hourly day the hour's mean
        # price (50) would have been earned instead: the resolutions are never mixed.
        solar = [0.0] * 96
        solar[48:52] = [0, 8, 8, 0]
        prices_q = [50.0] * 96
        prices_q[48:52] = [100, 0, 0, 100]
        gen = {date(2025, 6, 2): gen_day(solar)}
        quarter = cap.build('DE-LU', [(date(2025, 6, 2), summer_day(15, prices_q))], NOW, [], production=gen)
        self.assertEqual(rows(quarter, 'monthly')[0]['solar_capture_price'], 0.0)
        self.assertEqual(rows(quarter, 'monthly')[0]['days_quarter'], 1)
        hourly = cap.build('DE-LU', [(date(2025, 6, 2), summer_day(60, [50.0] * 24))], NOW, [], production=gen)
        self.assertEqual(rows(hourly, 'monthly')[0]['solar_capture_price'], 50.0)

    def test_wind_is_onshore_plus_offshore(self):
        prices = [10.0] * 12 + [30.0] * 12
        onshore = [1.0] * 48 + [0.0] * 48                  # the first half of the day, at 10 EUR/MWh
        offshore = [0.0] * 48 + [3.0] * 48                 # the second half, at 30
        doc = cap.build('DE-LU', [(date(2025, 6, 2), summer_day(60, prices))], NOW, [],
                        production={'2025-06-02': gen_day([0.0] * 96, onshore, offshore)})
        month = rows(doc, 'monthly')[0]
        self.assertEqual(month['wind_capture_price'], 25.0)            # (10 x 1 + 30 x 3) / 4
        self.assertEqual(month['wind_capture_rate'], 1.25)             # over a mean of 20
        self.assertIsNone(month['solar_capture_price'])                # no sun: no solar capture
        self.assertIsNone(month['solar_basis'])

    def test_a_generation_day_that_does_not_line_up_is_not_used(self):
        gen = gen_day([1.0] * 96)
        gen['start'] = '2025-06-01T23:00:00+00:00'
        doc = cap.build('DE-LU', [(date(2025, 6, 2), summer_day(60, [1.0] * 24))], NOW, [],
                        production={date(2025, 6, 2): gen})
        self.assertIsNone(rows(doc, 'monthly')[0]['solar_capture_price'])
        short = gen_day([1.0] * 92)
        self.assertIsNone(cap.actual_weights(summer_day(60, [1.0] * 24), short, ('solar',)))

    def test_capture_rate_uses_the_days_with_generation(self):
        # Two days: only the first has generation. The mean price is over both; the rate over the first.
        days = [(date(2025, 6, 2), summer_day(60, [10.0] * 24)),
                (date(2025, 6, 3), {'start': '2025-06-02T22:00:00+00:00', 'step_minutes': 60,
                                    'prices': [40.0] * 24})]
        doc = cap.build('DE-LU', days, NOW, [], production={date(2025, 6, 2): gen_day([1.0] * 96)})
        month = rows(doc, 'monthly')[0]
        self.assertEqual((month['days'], month['mean_price']), (2, 25.0))
        self.assertEqual((month['solar_capture_price'], month['solar_capture_rate']), (10.0, 1.0))

    def test_pvgis_profile_on_hourly_and_quarter_hour_days(self):
        # A profile with output only at 10:00 and 11:00 UTC in June, twice as much at 11:00.
        table = [[0.0] * 24 for _ in range(12)]
        table[5][10], table[5][11] = 0.2, 0.4
        profile = {'zones': {'PT': {'profile': table}}}
        # The day starts at 22:00 UTC: 10:00 UTC is its 13th hour (index 12), 11:00 the 14th (index 13).
        prices = [0.0] * 24
        prices[12], prices[13] = 30.0, 60.0
        doc = cap.build('PT', [(date(2025, 6, 2), summer_day(60, prices))], NOW, [PRICE_SOURCE], profile=profile)
        month = rows(doc, 'monthly')[0]
        self.assertEqual(month['solar_capture_price'], 50.0)           # (30 x 0.2 + 60 x 0.4) / 0.6
        self.assertEqual(month['solar_basis'], 'pvgis-estimate')
        self.assertIsNone(month['wind_capture_price'])
        # On a quarter-hour day each quarter gets its hour's value: the capture is the weighted mean of the
        # eight quarter-hours of 10:00 and 11:00 UTC.
        prices_q = [0.0] * 96
        prices_q[48:52] = [10, 20, 30, 40]                             # 10:00 UTC, weight 0.2 each
        prices_q[52:56] = [50, 60, 70, 80]                             # 11:00 UTC, weight 0.4 each
        doc = cap.build('PT', [(date(2025, 6, 2), summer_day(15, prices_q))], NOW, [], profile=profile)
        expected = (0.2 * (10 + 20 + 30 + 40) + 0.4 * (50 + 60 + 70 + 80)) / (0.2 * 4 + 0.4 * 4)
        self.assertEqual(rows(doc, 'monthly')[0]['solar_capture_price'], round(expected, 2))
        # The zone's entry alone (as fetch_analysis.py passes it) works the same.
        doc2 = cap.build('PT', [(date(2025, 6, 2), summer_day(15, prices_q))], NOW, [],
                         profile={'profile': table})
        self.assertEqual(doc2['tables'], doc['tables'])

    def test_no_inputs_leaves_the_capture_empty(self):
        doc = cap.build('NL', [(date(2025, 6, 2), summer_day(60, [5.0] * 24))], NOW, [PRICE_SOURCE])
        month = rows(doc, 'monthly')[0]
        self.assertEqual(month['mean_price'], 5.0)
        self.assertIsNone(month['solar_capture_price'])
        self.assertNotIn('validation', doc['tables'])
        self.assertEqual(doc['sources'], [PRICE_SOURCE])


class RealDataTest(unittest.TestCase):

    @classmethod
    def setUpClass(cls):
        cls.folder = tempfile.mkdtemp()
        for first, now in ((date(2025, 3, 24), datetime(2025, 3, 31, 12, tzinfo=timezone.utc)),
                           (date(2025, 10, 20), datetime(2025, 10, 27, 12, tzinfo=timezone.utc))):
            with mock.patch.object(sp, 'FIRST_DAY', first):
                sp.update(now, get=FakeSmard(), folder=cls.folder, pause=0)
        cls.production = sp.load(cls.folder)
        prices = load_fixture('capture_prices_DE-LU_2025.json')['days']
        cls.days = [(date.fromisoformat(d), b) for d, b in sorted(prices.items())]

    @classmethod
    def tearDownClass(cls):
        shutil.rmtree(cls.folder)

    def expected_capture(self, day, stamp, filters):
        """The capture price of a day computed from the raw files of SMARD and the price fixture alone."""
        block = dict(self.days)[day]
        start = int(datetime.fromisoformat(block['start']).timestamp() * 1000)
        step_ms = block['step_minutes'] * 60000
        gen = {}
        for filter_id in filters:
            for at, mwh in raw_points(filter_id, stamp):
                gen[at] = gen.get(at, 0) + mwh
        num = den = 0.0
        for i, price in enumerate(block['prices']):
            quarters = [gen[at] for at in range(start + i * step_ms, start + (i + 1) * step_ms, 900000)]
            weight = sum(quarters) / len(quarters)
            num += price * weight
            den += weight
        return num / den

    def test_clock_change_days_against_the_raw_files(self):
        for day, stamp, step, count in ((date(2025, 3, 30), SPRING, 60, 23), (date(2025, 10, 26), AUTUMN, 15, 100)):
            block = dict(self.days)[day]
            self.assertEqual((block['step_minutes'], len(block['prices'])), (step, count))
            doc = cap.build('DE-LU', [(day, block)], NOW, [PRICE_SOURCE], production=self.production)
            month = rows(doc, 'monthly')[0]
            self.assertAlmostEqual(month['solar_capture_price'], self.expected_capture(day, stamp, [4068]), places=2)
            self.assertAlmostEqual(month['wind_capture_price'],
                                   self.expected_capture(day, stamp, [4067, 1225]), places=2)
            mean = sum(block['prices']) / len(block['prices'])
            self.assertAlmostEqual(month['mean_price'], mean, places=2)

    def test_months_years_and_validation(self):
        marktwert = {'months': {'2025-03': 5.027, '2025-10': 6.98}, 'terms_url': cap.MARKTWERT_TERMS_URL}
        profile = {'zones': {'DE-LU': {'profile': cap.read_pvgis(load_fixture(
            'pvgis_seriescalc_DE-LU_excerpt.json'))[0]}}}
        sources = [PRICE_SOURCE]
        doc = cap.build('DE-LU', self.days, NOW, sources, production=self.production, profile=profile,
                        marktwert=marktwert)
        self.assertEqual(sources, [PRICE_SOURCE])                      # the list given is left as it is
        self.assertEqual([s['role'].split(':')[0] for s in doc['sources']],
                         ['day-ahead prices', 'actual solar and wind generation',
                          'validation', 'validation only'])
        self.assertEqual((doc['analysis'], doc['zone'], doc['first_day'], doc['last_day']),
                         ('capture', 'DE-LU', '2025-03-29', '2025-10-26'))
        self.assertEqual(doc['tables']['monthly']['fields'], cap.MONTHLY_FIELDS)
        self.assertEqual(doc['tables']['yearly']['fields'], cap.YEARLY_FIELDS)
        self.assertEqual(doc['tables']['validation']['fields'], cap.VALIDATION_FIELDS)
        months = {r['month']: r for r in rows(doc, 'monthly')}
        self.assertEqual((months['2025-03']['days_hourly'], months['2025-10']['days_quarter']), (2, 2))
        year = rows(doc, 'yearly')[0]
        self.assertEqual((year['days'], year['days_hourly'], year['days_quarter']), (4, 2, 2))
        check = {r['month']: r for r in rows(doc, 'validation')}
        march = check['2025-03']
        self.assertEqual(march['marktwert_solar'], 50.27)
        self.assertEqual(march['solar_capture_actual'], months['2025-03']['solar_capture_price'])
        self.assertAlmostEqual(march['deviation'], march['solar_capture_actual'] - 50.27, places=2)
        self.assertAlmostEqual(march['deviation_pct'], march['deviation'] / 50.27 * 100, delta=0.02)
        self.assertIsNotNone(march['solar_capture_pvgis'])
        self.assertAlmostEqual(march['pvgis_deviation'], march['solar_capture_pvgis'] - march['solar_capture_actual'],
                               places=1)
        # Without the Marktwert Solar (not published, see fetch_analysis.py): no columns of it, still the PVGIS check.
        doc = cap.build('DE-LU', self.days, NOW, [], production=self.production, profile=profile)
        self.assertEqual(doc['tables']['validation']['fields'],
                         ['month', 'solar_capture_actual', 'solar_capture_pvgis', 'pvgis_deviation', 'pvgis_deviation_pct'])
        self.assertNotIn('netztransparenz', str(doc['sources']))
        march = {r['month']: r for r in rows(doc, 'validation')}['2025-03']
        self.assertIsNotNone(march['pvgis_deviation'])

    def test_other_zones_never_take_the_german_generation(self):
        doc = cap.build('AT', self.days, NOW, [], production=self.production)
        self.assertIsNone(rows(doc, 'monthly')[0]['solar_capture_price'])
        self.assertNotIn('validation', doc['tables'])


class InputsTest(unittest.TestCase):

    def test_read_pvgis_excerpt(self):
        payload = load_fixture('pvgis_seriescalc_DE-LU_excerpt.json')
        profile, mounting = cap.read_pvgis(payload)
        self.assertEqual((len(profile), {len(r) for r in profile}), (12, {24}))
        # One day a month in the excerpt. The hour 11:00-11:59 UTC of June runs from 10 minutes before PVGIS's
        # instant 11:10 to 50 minutes after it: 1/72 of P at 10:10, 46/72 of P at 11:10, 25/72 of P at 12:10.
        p = {r['time']: r['P'] for r in payload['outputs']['hourly']}
        expected = (p['20230615:1010'] + 46 * p['20230615:1110'] + 25 * p['20230615:1210']) / 72 / 1000
        self.assertEqual(profile[5][11], round(expected, 4))
        self.assertGreater(p['20230615:1110'], 0)
        self.assertEqual(profile[0][0], 0.0)
        self.assertEqual(mounting['type'], 'free-standing')
        self.assertEqual(mounting['slope'], payload['inputs']['mounting_system']['fixed']['slope']['value'])
        # An answer that lacks some hour of some month is refused.
        payload['outputs']['hourly'] = [r for r in payload['outputs']['hourly'] if r['time'][4:6] != '07']
        self.assertEqual(cap.read_pvgis(payload), (None, None))

    def test_read_marktwert_answer(self):
        months, updated = cap.read_marktwert(load_fixture('netztransparenz_monatsmarktwerte_2025.json'))
        self.assertEqual(len(months), 12)
        # The answer's shape is netztransparenz.de's; its numbers are made up (its content is not reproduced here).
        self.assertEqual(months['2025-01'], 5.548)
        self.assertEqual(months['2025-06'], 3.973)
        self.assertEqual(months['2025-12'], 6.083)
        self.assertTrue(updated.startswith('2026-11-09'))
        self.assertEqual(cap.marktwert_months({'months': {'2025-06': 1.843}}), {'2025-06': 18.43})

    def test_refresh_marktwert_writes_the_months(self):
        answer = json.dumps(load_fixture('netztransparenz_monatsmarktwerte_2025.json')).encode()
        bodies = []

        def post(url, body):
            bodies.append(body)
            return Response(200, {}, answer)

        folder = tempfile.mkdtemp()
        try:
            path = os.path.join(folder, 'marktwert-solar.json')
            months = cap.refresh_marktwert(path, post=post, now=datetime(2025, 12, 5, tzinfo=timezone.utc),
                                           first_year=2025, pause=0)
            self.assertEqual(len(bodies), 1)
            self.assertIn("'dateFrom': '2025-01-01T00:00:00'", bodies[0])
            with open(path, encoding='utf-8') as f:
                doc = json.load(f)
            self.assertEqual(doc['months'], months)
            self.assertEqual(doc['unit'], 'ct/kWh')
            self.assertIn('terms', doc)
            # A year that does not answer leaves the file as it was.
            with contextlib.redirect_stdout(io.StringIO()):
                self.assertIsNone(cap.refresh_marktwert(path, post=lambda u, b: Response(503, {}, b''),
                                                        now=datetime(2026, 1, 5, tzinfo=timezone.utc),
                                                        first_year=2025, pause=0))
            with open(path, encoding='utf-8') as f:
                self.assertEqual(json.load(f), doc)
        finally:
            shutil.rmtree(folder)

    def test_pvgis_points_cover_every_zone(self):
        import analysis_common as ac
        self.assertEqual(set(cap.PVGIS_POINTS), set(ac.ZONES))
        url = cap.pvgis_url(50.3, 10.0)
        self.assertIn('startyear=2014&endyear=2023', url)
        self.assertIn('optimalangles=1', url)

    def test_committed_inputs_are_well_formed(self):
        root = os.path.dirname(HERE)
        profiles = load_fixture(os.path.join(root, cap.PVGIS_PATH))
        self.assertEqual(profiles['attribution'], cap.PVGIS_ATTRIBUTION)
        for zone, entry in profiles['zones'].items():
            self.assertIsNotNone(cap.zone_profile(profiles, zone), zone)
            self.assertEqual((entry['lat'], entry['lon']), cap.PVGIS_POINTS[zone][:2])
        marktwert = load_fixture(os.path.join(root, cap.MARKTWERT_PATH))
        self.assertGreaterEqual(len(marktwert['months']), 12)
        self.assertTrue(all(isinstance(v, float) for v in marktwert['months'].values()))


if __name__ == '__main__':
    unittest.main()
