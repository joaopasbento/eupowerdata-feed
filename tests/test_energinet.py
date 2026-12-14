"""Denmark from Energinet (energinet.py) when ENTSO-E has no generation for DK1
or DK2, on a real answer of Energinet's GenerationProdTypeExchange for 1-2 Dec
2026; and Bosnia and Herzegovina left out of the forecast error."""

import gzip
import json
import os
import sys
import unittest
from datetime import date, datetime, timedelta, timezone

sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..'))
sys.path.insert(0, os.path.dirname(__file__))

import energinet
import fetch_entsoe as fe
import fetch_forecast as ff
import wind_solar_actual as ws
from test_carry_over import Feed

FIXTURE = os.path.join(os.path.dirname(__file__), 'fixtures', 'energinet', 'generation_DK_2026-12-01.json.gz')
NOON = datetime(2026, 12, 1, 11, 30, tzinfo=timezone.utc)           # 12:30 in Denmark


def answer():
    with gzip.open(FIXTURE, 'rt', encoding='utf-8') as f:
        return f.read()


def records():
    return json.loads(answer())['records']


class TheConversion(unittest.TestCase):
    def test_categories_get_the_names_the_feed_uses(self):
        got = fe.read_generation(None, NOON, None, energinet.series_of(records(), 'DK2'))
        mix = got['mix']
        # The hour of 11:00 UTC of DK2, as Energinet gives it.
        self.assertAlmostEqual(mix['Biomass'], 557.790662 + 7.777946, places=2)     # Biomass and Biogas
        self.assertAlmostEqual(mix['Wind Offshore'], 590.531, places=2)
        self.assertAlmostEqual(mix['Wind Onshore'], 273.589, places=2)
        self.assertAlmostEqual(mix['Solar'], 207.843, places=2)
        self.assertAlmostEqual(mix['Waste'], 109.012, places=2)
        self.assertAlmostEqual(mix['Fossil Gas'], 47.677, places=2)
        self.assertAlmostEqual(mix['Fossil Oil'], 2.822, places=2)
        self.assertEqual(mix['Fossil Hard coal'], 0.0)
        self.assertEqual(mix['Hydro Run-of-river'], 0.0)
        self.assertEqual(set(mix) - set(fe.PSR_MAP.values()), set())               # no name of Energinet's
        self.assertEqual(got['data_time'], '2026-12-01T11:00:00+00:00')

    def test_only_the_zone_asked_for_is_read(self):
        dk1 = fe.read_generation(None, NOON, None, energinet.series_of(records(), 'DK1'))
        dk2 = fe.read_generation(None, NOON, None, energinet.series_of(records(), 'DK2'))
        self.assertNotEqual(dk1['mix']['Wind Offshore'], dk2['mix']['Wind Offshore'])

    def test_wind_and_solar_series_for_the_forecast_error(self):
        got = fe.read_generation(None, NOON, None, energinet.series_of(records(), 'DK2'))
        step, values = got['wind_solar']['wind_offshore']
        self.assertEqual(step, timedelta(hours=1))
        self.assertAlmostEqual(values[datetime(2026, 12, 1, 11, tzinfo=timezone.utc)], 590.531, places=2)
        self.assertEqual(max(values), datetime(2026, 12, 1, 11, tzinfo=timezone.utc))     # nothing after now

    def test_the_mean_of_a_day_has_its_24_hours(self):
        day = date(2026, 12, 1)
        got = fe.read_generation(None, datetime(2026, 12, 2, 0, 30, tzinfo=timezone.utc), day,
                                 energinet.series_of(records(), 'DK1'))
        means = got['means']
        self.assertEqual(means['intervals'], 24)
        self.assertAlmostEqual(means['mix']['Biomass'], 613.91 + 396.54, delta=0.2)
        self.assertAlmostEqual(means['mix']['Wind Offshore'], 1506.08, delta=0.1)

    def test_a_missing_hour_is_a_gap(self):
        some = [r for r in records() if r['PriceArea'] == 'DK1' and r['TimeUTC'] != '2026-12-01T05:00:00']
        series = energinet.series_of(some, 'DK1')
        self.assertEqual(len(series[0]['periods']), 2)

    def test_the_request_asks_for_both_zones_in_utc(self):
        url = energinet.request_url(datetime(2026, 12, 9, 14, tzinfo=timezone.utc),
                                    datetime(2026, 12, 10, 15, tzinfo=timezone.utc))
        self.assertTrue(url.startswith('https://api.energidataservice.dk/dataset/GenerationProdTypeExchange?'))
        self.assertIn('start=2026-12-09T14%3A00', url)
        self.assertIn('timezone=UTC', url)
        self.assertIn('DK1', url)
        self.assertIn('DK2', url)


class TheSwitch(Feed):
    """fetch_entsoe.py: Denmark from Energinet only while ENTSO-E has nothing for it."""

    WHEN = datetime(2026, 12, 1, 12, 30, 5, tzinfo=timezone.utc)

    def mix(self):
        with open('data/generation-mix.json', encoding='utf-8') as f:
            return json.load(f)['zones']

    def test_without_entsoe_denmark_comes_from_energinet(self):
        code, log = self.entsoe(self.WHEN, generation={'PT': 8000}, energinet=answer())
        self.assertEqual(code, 0)
        self.assertIn('DK1+DK2: no generation from ENTSO-E - asked of Energinet', log)
        self.assertEqual(len(self.asked['Energinet']), 1)                       # one request for both zones
        dk = self.mix()['DK']
        self.assertEqual(dk['license'], 'cc-by-4.0')
        self.assertEqual(dk['attribution'], 'Source: Energinet (www.energidataservice.dk)')
        self.assertIn('GenerationProdTypeExchange', dk['source'])
        self.assertIn('Converted', dk['changes'])
        self.assertEqual(dk['data_time'], '2026-12-01T12:00:00+00:00')      # the last hour begun by 12:30
        self.assertGreater(dk['mix']['Biomass'], 0)
        self.assertNotIn('DK1', self.mix())                                     # put together, as before
        with open(ws.PATH, encoding='utf-8') as f:
            kept = json.load(f)['actual_generation']['zones']
        self.assertEqual(kept['DK1']['source'], 'energinet')
        self.assertEqual(kept['DK2']['source'], 'energinet')
        self.assertNotIn('source', kept['PT'])

    def test_with_entsoe_energinet_is_not_asked(self):
        code, _log = self.entsoe(self.WHEN, generation={'PT': 8000, 'DK1': 3000, 'DK2': 2000}, energinet=answer())
        self.assertEqual(code, 0)
        self.assertNotIn('Energinet', self.asked)
        dk = self.mix()['DK']
        self.assertEqual(dk['total_mw'], 5000)
        for key in ('source', 'license', 'attribution', 'changes'):
            self.assertNotIn(key, dk)

    def test_and_goes_back_to_entsoe_by_itself(self):
        self.entsoe(self.WHEN, generation={'PT': 8000}, energinet=answer())
        self.assertIn('attribution', self.mix()['DK'])
        self.entsoe(self.WHEN + timedelta(minutes=15), generation={'PT': 8000, 'DK1': 3000, 'DK2': 2000},
                    energinet=answer())
        self.assertNotIn('attribution', self.mix()['DK'])

    def test_one_zone_from_each_says_which(self):
        self.entsoe(self.WHEN, generation={'PT': 8000, 'DK1': 3000}, energinet=answer())
        self.assertEqual(self.asked['Energinet'][0].count('DK1'), 0)            # only DK2 asked for
        dk = self.mix()['DK']
        self.assertEqual(dk['source'], 'DK1: ENTSO-E Transparency Platform; DK2: Energinet')
        self.assertNotIn('license', dk)                                         # not all of it is CC BY
        self.assertIn('attribution', dk)

    def test_energinet_not_answering_keeps_denmark_out_as_before(self):
        code, _log = self.entsoe(self.WHEN, generation={'PT': 8000})
        self.assertEqual(code, 0)
        self.assertNotIn('DK', self.mix())

    def test_nothing_from_entsoe_asks_nothing_of_energinet(self):
        self.entsoe(self.WHEN, energinet=answer())
        self.assertNotIn('Energinet', self.asked)

    def test_the_day_mean_of_the_archive_says_where_it_comes_from(self):
        after_midnight = datetime(2026, 12, 1, 23, 50, 5, tzinfo=timezone.utc)     # 00:50 on 2 Dec in Brussels
        self.entsoe(after_midnight, generation={'PT': 8000}, energinet=answer())
        with open('data/archive/generation-mix-2026-12-01.json', encoding='utf-8') as f:
            dk = json.load(f)['zones']['DK']
        self.assertEqual(dk['period'], 'day_mean')
        self.assertEqual(dk['intervals'], 24)
        self.assertEqual(dk['license'], 'cc-by-4.0')
        self.assertIn('energidataservice.dk', dk['attribution'])


class OnceAnHour(Feed):
    """Energinet is asked at most once an hour, and not before the next hour after an HTTP 429."""

    WHEN = datetime(2026, 12, 1, 12, 30, 5, tzinfo=timezone.utc)

    def run_at(self, minutes, energinet=None, generation=None):
        self.asked = {}
        return self.entsoe(self.WHEN + timedelta(minutes=minutes), generation=generation or {'PT': 8000},
                           flows={('PT', 'ES'): 1000}, energinet=energinet if energinet is not None else answer())

    def state(self):
        with open('data/status.json', encoding='utf-8') as f:
            return json.load(f).get('energinet')

    def dk(self):
        with open('data/generation-mix.json', encoding='utf-8') as f:
            return json.load(f)['zones']['DK']

    def test_asked_again_only_when_the_answer_is_an_hour_old(self):
        self.run_at(0)
        self.assertEqual(len(self.asked['Energinet']), 1)
        state = self.state()
        self.assertEqual(state['outcome'], 'ok')
        self.assertEqual(state['answered_at'], '2026-12-01T12:30:05+00:00')
        self.assertEqual(state['next_request'], '2026-12-01T13:28:05+00:00')    # an hour, less two minutes
        first = self.dk()

        for minutes in (15, 30, 45):
            _code, log = self.run_at(minutes)
            self.assertNotIn('Energinet', self.asked, minutes)
            self.assertIn('Energinet not asked before 13:28 UTC (once an hour): kept from before', log)
            dk = self.dk()
            self.assertTrue(dk['carried_over'])                                 # the value it had
            self.assertEqual(dk['mix'], first['mix'])
            self.assertEqual(dk['fetched_at'], first['fetched_at'])
            self.assertEqual(self.state(), state)                               # kept from run to run

        self.run_at(60)
        self.assertEqual(len(self.asked['Energinet']), 1)
        self.assertNotIn('carried_over', self.dk())
        self.assertEqual(self.state()['next_request'], '2026-12-01T14:28:05+00:00')

    def test_after_a_429_not_before_the_next_hour_and_entsoe_goes_on(self):
        _code, log = self.run_at(0, energinet=(None, 'HTTP 429'))
        self.assertIn('Energinet: DK1+DK2... FAIL (HTTP 429)', log)
        self.assertEqual(self.state()['outcome'], 'refused')
        self.assertEqual(self.state()['next_request'], '2026-12-01T13:00:00+00:00')
        self.assertIn('Flow', self.asked)                                      # ENTSO-E is asked as before
        self.assertIn('PT→ES', json.load(open('data/cross-border-flows.json'))['corridors'])

        self.run_at(15)                                                         # 12:45: still the same hour
        self.assertNotIn('Energinet', self.asked)
        self.run_at(30)                                                         # 13:00:05
        self.assertEqual(len(self.asked['Energinet']), 1)
        self.assertEqual(self.state()['outcome'], 'ok')

    def test_another_failure_is_tried_again_in_the_next_run(self):
        self.run_at(0, energinet=(None, 'HTTP 503'))
        self.assertEqual(self.state()['outcome'], 'failed')
        self.assertNotIn('next_request', self.state())
        self.run_at(15)
        self.assertEqual(len(self.asked['Energinet']), 1)

    def test_with_entsoe_answering_for_denmark_nothing_changes(self):
        self.run_at(0)
        state = self.state()
        self.run_at(15, generation={'PT': 8000, 'DK1': 3000, 'DK2': 2000})
        self.assertNotIn('Energinet', self.asked)
        self.assertEqual(self.state(), state)


class Rounded(Feed):
    WHEN = datetime(2026, 12, 1, 12, 30, 5, tzinfo=timezone.utc)

    def dk(self):
        with open('data/generation-mix.json', encoding='utf-8') as f:
            return json.load(f)['zones']['DK']

    def assertOneDecimal(self, value):
        self.assertEqual(value, round(value, 1), value)

    def test_denmark_has_one_decimal(self):
        self.entsoe(self.WHEN, generation={'PT': 8000}, energinet=answer())
        dk = self.dk()
        for value in list(dk['mix'].values()) + [dk['total_mw']]:
            self.assertOneDecimal(value)
        # Added up before rounding: off the sum of the rounded mix by no more than half a tenth a type.
        self.assertLessEqual(abs(dk['total_mw'] - sum(dk['mix'].values())), 0.05 * len(dk['mix']) + 1e-9)

    def test_and_with_one_zone_from_each_source(self):
        self.entsoe(self.WHEN, generation={'PT': 8000, 'DK1': 3000}, energinet=answer())
        for value in list(self.dk()['mix'].values()) + [self.dk()['total_mw']]:
            self.assertOneDecimal(value)

    def test_and_in_the_day_means(self):
        self.entsoe(datetime(2026, 12, 1, 23, 50, 5, tzinfo=timezone.utc), generation={'PT': 8000}, energinet=answer())
        with open('data/archive/generation-mix-2026-12-01.json', encoding='utf-8') as f:
            dk = json.load(f)['zones']['DK']
        for value in list(dk['mix'].values()) + [dk['total_mw']]:
            self.assertOneDecimal(value)


class TheForecastError(unittest.TestCase):
    def test_bosnia_has_no_error_and_says_why(self):
        self.assertIn('BA', ff.NOT_COMPARED)
        start = ff.carry_over.day_bounds(date(2026, 12, 1))[0]
        series = (timedelta(hours=1), {start + timedelta(hours=h): 20.0 for h in range(12)})
        kept = {'BA': {'wind_onshore': series}}
        forecasts = {date(2026, 12, 1): {'wind_onshore': ([100.0] * 24, ['BA'])}}
        entry = ff.build('BA', forecasts, kept, {}, NOON)
        day = entry['days']['2026-12-01']
        self.assertEqual(day['wind_onshore']['actual'][0], 20.0)
        self.assertEqual(day['wind_onshore']['error'], [None] * 24)
        self.assertEqual(day['summary']['wind_onshore'], {'hours': 0})
        self.assertIn('Note of EUPowerData', entry['known_issue'])

    def test_other_zones_still_have_their_error(self):
        start = ff.carry_over.day_bounds(date(2026, 12, 1))[0]
        kept = {'RS': {'wind_onshore': (timedelta(hours=1), {start: 80.0})}}
        forecasts = {date(2026, 12, 1): {'wind_onshore': ([100.0] * 24, ['RS'])}}
        day = ff.build('RS', forecasts, kept, {}, NOON)['days']['2026-12-01']
        self.assertEqual(day['wind_onshore']['error'][0], -20.0)
        self.assertEqual(day['summary']['wind_onshore']['hours'], 1)

    def test_denmark_says_its_actuals_are_energinets(self):
        start = ff.carry_over.day_bounds(date(2026, 12, 1))[0]
        kept = {zone: {'wind_onshore': (timedelta(hours=1), {start: 50.0})} for zone in ('DK1', 'DK2')}
        forecasts = {date(2026, 12, 1): {'wind_onshore': ([100.0] * 24, ['DK1', 'DK2'])}}
        entry = ff.build('DK', forecasts, kept, {}, NOON, {'DK1': 'energinet', 'DK2': 'energinet'})
        self.assertEqual(entry['actual_source'], energinet.SOURCE)
        self.assertEqual(entry['attribution'], energinet.ATTRIBUTION)
        self.assertNotIn('known_issue', entry)                                  # it has actuals
        self.assertEqual(entry['days']['2026-12-01']['wind_onshore']['error'][0], 0.0)

    def test_a_zone_with_no_actual_gets_the_feeds_note(self):
        forecasts = {date(2026, 12, 1): {'wind_onshore': ([100.0] * 24, ['DK1', 'DK2'])}}
        entry = ff.build('DK', forecasts, {}, {}, NOON)
        self.assertEqual(entry['known_issue'], ff.NO_ACTUAL)
        self.assertNotIn('actual_source', entry)


if __name__ == '__main__':
    unittest.main()
