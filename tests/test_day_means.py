"""Tests for the means of a day in the archive: fetch_entsoe.py works them out
from the answers of the regular runs in the first hours of a delivery day,
and backfill_archive.py --rewrite-day-means puts the days already in the
archive in that shape, a year at a time.

Run from the repository root:  python -m unittest discover -s tests -v

No network: ENTSO-E's answers are documents written by hand (tests/entsoe_xml.py).
"""

import contextlib
import io
import json
import os
import tempfile
import unittest
import urllib.parse
from datetime import date, timedelta

import backfill_archive as ba
import fetch_entsoe as fe
from entsoe_xml import FLOW_NS, NO_DATA, at, document, series

WINTER_DAY = date(2026, 3, 10)          # its delivery day runs from 23:00 UTC on the 9th to 23:00 UTC on the 10th


def means_of(*all_series, day=WINTER_DAY):
    return fe.generation_means(fe.read_series(document(*all_series)), [day]).get(day)


class TheWindowOfARun(unittest.TestCase):

    def test_in_the_first_hours_of_a_day_the_mean_is_of_the_day_before(self):
        self.assertEqual(fe.mean_day(at('2026-03-10 23:05:00')), date(2026, 3, 10))
        self.assertEqual(fe.mean_day(at('2026-03-11 01:59:00')), date(2026, 3, 10))
        self.assertIsNone(fe.mean_day(at('2026-03-11 02:00:00')))
        self.assertIsNone(fe.mean_day(at('2026-03-11 12:00:00')))

    def test_the_answers_then_go_back_to_the_start_of_the_day_before(self):
        self.assertEqual(fe.asked_window(at('2026-03-11 01:30:00')), ('202603092300', '202603110200'))
        self.assertEqual(fe.asked_window(at('2026-03-11 12:30:00')), fe.last_day(at('2026-03-11 12:30:00')))


class TheMeanOfAZone(unittest.TestCase):

    def test_each_interval_is_weighted_by_its_length(self):
        # Gas by the hour at 1000; solar by the quarter-hour, 400 in the first half of the day and 0 after.
        means = means_of(series('2026-03-09 23:00:00', [1000.0] * 24, psr='B04'),
                         series('2026-03-09 23:00:00', [400.0] * 48 + [0.0] * 48, minutes=15, psr='B16'))
        self.assertEqual(means['mix'], {'Fossil Gas': 1000.0, 'Solar': 200.0})
        self.assertEqual(means['intervals'], 96)               # the zone's finest resolution
        self.assertEqual(means['data_time'], '2026-03-10T22:45:00+00:00')

    def test_a_day_by_the_hour_has_24_intervals_and_the_day_the_clock_goes_back_25(self):
        self.assertEqual(means_of(series('2026-03-09 23:00:00', [500.0] * 24, psr='B04'))['intervals'], 24)
        autumn = date(2026, 10, 25)                             # 22:00 UTC on the 24th to 23:00 UTC on the 25th
        means = means_of(series('2026-10-24 22:00:00', [500.0] * 25, psr='B04'), day=autumn)
        self.assertEqual((means['intervals'], means['mix']), (25, {'Fossil Gas': 500.0}))

    def test_missing_intervals_count_the_ones_there_are(self):
        means = means_of(series('2026-03-09 23:00:00', [100.0 * hour for hour in range(1, 11)], psr='B04'))
        self.assertEqual((means['mix'], means['intervals']), ({'Fossil Gas': 550.0}, 10))

    def test_an_interval_that_adds_up_to_zero_is_left_out(self):
        means = means_of(series('2026-03-09 23:00:00', [600.0] * 23 + [0.0], psr='B04'),
                         series('2026-03-09 23:00:00', [300.0] * 23 + [0.0], psr='B19'))
        self.assertEqual((means['mix'], means['intervals']), ({'Fossil Gas': 600.0, 'Wind Onshore': 300.0}, 23))

    def test_consumption_and_the_days_around_are_left_out(self):
        means = means_of(series('2026-03-09 22:00:00', [7000.0] + [800.0] * 24 + [9000.0], psr='B10'),
                         series('2026-03-09 23:00:00', [500.0] * 24, psr='B10', out=True))
        self.assertEqual(means['mix'], {'Hydro Pumped Storage': 800.0})

    def test_the_entry_has_the_shape_of_the_file_and_says_what_it_is(self):
        entry = fe.mean_entry(means_of(series('2026-03-09 23:00:00', [750.0] * 24, psr='B04'),
                                       series('2026-03-09 23:00:00', [250.0] * 24, psr='B16')), 'now')
        self.assertEqual(list(entry), ['mix', 'total_mw', 'renewable_pct', 'data_time', 'period', 'intervals',
                                       'fetched_at'])
        self.assertEqual((entry['total_mw'], entry['renewable_pct'], entry['period']), (1000.0, 25.0, 'day_mean'))

    def test_a_country_of_several_zones_adds_them_up(self):
        one = {'mix': {'Wind Onshore': 100.0}, 'intervals': 96, 'data_time': '2026-03-10T22:45:00+00:00'}
        two = {'mix': {'Wind Onshore': 50.5, 'Solar': 10.0}, 'intervals': 90, 'data_time': '2026-03-10T21:15:00+00:00'}
        zones = fe.zone_means({'DK1': {WINTER_DAY: one}, 'DK2': {WINTER_DAY: two}, 'PT': {}}, WINTER_DAY)
        self.assertEqual(list(zones), ['DK'])
        self.assertEqual((zones['DK']['mix'], zones['DK']['intervals'], zones['DK']['data_time']),
                         ({'Wind Onshore': 150.5, 'Solar': 10.0}, 90, '2026-03-10T21:15:00+00:00'))


class TheMeanOfACorridor(unittest.TestCase):

    def intervals(self, start, values, minutes=60):
        all_series = fe.read_series(document(series(start, values, minutes=minutes), ns=FLOW_NS))
        return fe.flow_intervals(all_series, [WINTER_DAY]).get(WINTER_DAY)

    def test_links_are_added_up_in_the_intervals_they_all_have(self):
        hourly = self.intervals('2026-03-09 23:00:00', [100.0] * 24)
        quarters = self.intervals('2026-03-10 11:00:00', [40.0] * 48, minutes=15)      # the last 12 hours only
        entry = fe.corridor_mean([hourly, quarters], 'NO', 'SE')
        self.assertEqual((entry['latest'], entry['intervals']), ({'time': '00:00', 'mw': 140}, 48))
        self.assertIsNone(fe.corridor_mean([hourly, None], 'NO', 'SE'))


class TheFileOfTheDayBefore(unittest.TestCase):

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.cwd = os.getcwd()
        os.chdir(self.tmp.name)
        os.makedirs('data/archive')

    def tearDown(self):
        os.chdir(self.cwd)
        self.tmp.cleanup()

    def write(self, name, doc):
        with open(f'data/archive/{name}', 'w') as f:
            json.dump(doc, f)

    def read(self, name):
        with open(f'data/archive/{name}') as f:
            return json.load(f)

    def zone(self, mw, intervals=None):
        entry = {'mix': {'Fossil Gas': mw}, 'total_mw': mw, 'renewable_pct': 0}
        return dict(entry, period='day_mean', intervals=intervals) if intervals else entry

    def test_a_mean_with_fewer_intervals_does_not_take_the_place_of_one_with_more(self):
        self.write('generation-mix-2026-03-10.json', {'updated': 'x', 'source': 's', 'zones': {
            'PT': self.zone(900), 'ES': self.zone(800, 96), 'FR': self.zone(700, 80)}})
        with contextlib.redirect_stdout(io.StringIO()):
            fe.archive_day_means('generation-mix', WINTER_DAY,
                                 {'ES': self.zone(1, 90), 'FR': self.zone(2, 90), 'PT': self.zone(3, 24)}, 'now')
        zones = self.read('generation-mix-2026-03-10.json')['zones']
        self.assertEqual({name: zone['total_mw'] for name, zone in zones.items()}, {'PT': 3, 'ES': 800, 'FR': 2})
        self.assertEqual(list(zones), ['PT', 'ES', 'FR'])                 # the feed's order

    def test_the_net_of_the_flows_is_worked_out_again_from_the_means(self):
        self.write('cross-border-flows-2026-03-10.json', {'updated': 'x', 'corridors': {}, 'net': {}})
        means = {f'{a}→{b}': {'from': a, 'to': b, 'latest': {'time': '00:00', 'mw': mw}, 'values': [],
                              'data_time': 't', 'period': 'day_mean', 'intervals': n}
                 for a, b, mw, n in (('PT', 'ES', 1500, 24), ('ES', 'PT', 200, 23))}
        with contextlib.redirect_stdout(io.StringIO()):
            fe.archive_day_means('cross-border-flows', WINTER_DAY, means, 'now')
        net = self.read('cross-border-flows-2026-03-10.json')['net']['ES-PT']
        self.assertEqual({k: net[k] for k in ('from', 'to', 'net_mw', 'period', 'intervals')},
                         {'from': 'PT', 'to': 'ES', 'net_mw': 1300, 'period': 'day_mean', 'intervals': 23})


class RewritingTheArchive(TheFileOfTheDayBefore):

    def answer(self, url):
        """ENTSO-E: Portugal generates 1000 of gas by the hour and sends 300 to Spain, whatever the period."""
        query = dict(urllib.parse.parse_qsl(urllib.parse.urlsplit(url).query))
        start, end = (at(f"{query[k][:4]}-{query[k][4:6]}-{query[k][6:8]} {query[k][8:10]}:00:00")
                      for k in ('periodStart', 'periodEnd'))
        hours = int((end - start) / timedelta(hours=1))
        if query['documentType'] == 'A75' and query['in_Domain'] == fe.GEN_ZONES['PT']:
            return document(series(start, [1000.0] * hours, psr='B04')), None
        if query['documentType'] == 'A11' and (query['out_Domain'], query['in_Domain']) == \
                (fe.LINK_ZONES['PT'], fe.LINK_ZONES['ES']):
            return document(series(start, [300.0] * hours), ns=FLOW_NS), None
        return NO_DATA, None

    def test_the_days_of_the_old_shape_are_rewritten_by_year_from_the_most_recent(self):
        old_zone = {'mix': {'Fossil Gas': 50.0}, 'total_mw': 50.0, 'renewable_pct': 0}
        old_corridor = {'from': 'PT', 'to': 'ES', 'latest': {'time': '23:00', 'mw': 1}, 'values': []}
        for day in ('2025-12-30', '2026-03-10', '2026-12-08'):
            self.write(f'generation-mix-{day}.json', {'updated': 'x', 'date': day, 'zones': {'PT': old_zone}})
            self.write(f'cross-border-flows-{day}.json', {'updated': 'x', 'corridors': {'PT→ES': old_corridor},
                                                          'net': {}})
        published = []
        with contextlib.redirect_stdout(io.StringIO()):
            code = ba.rewrite_day_means('https://entsoe.test/api', ask=lambda url: self.answer(url),
                                        sleep=lambda s: None, commit=published.append, today=date(2026, 12, 9))
        self.assertEqual(code, 0)
        self.assertEqual([message.split(' (')[0] for message in published],
                         ['Put the generation of 2026 in the archive as the mean of each day',
                          'Put the flows of 2026 in the archive as the mean of each day',
                          'Put the generation of 2025 in the archive as the mean of each day',
                          'Put the flows of 2025 in the archive as the mean of each day'])
        doc = self.read('generation-mix-2026-03-10.json')
        self.assertEqual(doc['date'], '2026-03-10')                       # the rest of the file as it was
        self.assertEqual({k: doc['zones']['PT'][k] for k in ('mix', 'period', 'intervals')},
                         {'mix': {'Fossil Gas': 1000.0}, 'period': 'day_mean', 'intervals': 24})
        flows = self.read('cross-border-flows-2026-03-10.json')
        self.assertEqual(flows['corridors']['PT→ES']['latest'], {'time': '00:00', 'mw': 300})
        self.assertEqual(flows['net']['ES-PT']['net_mw'], 300)
        # The day before the one in course is left to the regular runs.
        self.assertNotIn('period', self.read('generation-mix-2026-12-08.json')['zones']['PT'])

    def test_a_second_run_finds_nothing_to_do(self):
        self.test_the_days_of_the_old_shape_are_rewritten_by_year_from_the_most_recent()
        self.assertEqual(ba.means_to_do(ba.GENERATION_FILES, 'zones', date(2026, 12, 9)), {})
        self.assertEqual(ba.means_to_do(ba.FLOW_FILES, 'corridors', date(2026, 12, 9)), {})


if __name__ == '__main__':
    unittest.main()
