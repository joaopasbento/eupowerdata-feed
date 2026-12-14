"""The means of the days ENTSO-E publishes late (Albania at about noon of the
next day): the regular runs of fetch_entsoe.py complete, once an hour at most,
the mean of each zone that does not have it complete in the file of one of the
two days before the one in course, and give the day up after that; the
rewrite of backfill_archive.py leaves those two days to them."""

import json
import os
import sys
import unittest
import urllib.parse
from datetime import date, datetime, timedelta, timezone

sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..'))
sys.path.insert(0, os.path.dirname(__file__))

import backfill_archive as ba
import carry_over
import fetch_entsoe as fe
from entsoe_xml import document, series
from test_carry_over import Feed

WHEN = datetime(2026, 12, 14, 10, 30, 5, tzinfo=timezone.utc)     # the days before: 12 and 13 Dec
D12, D13 = date(2026, 12, 12), date(2026, 12, 13)
PARENT = {zone: country for country, zones in fe.CONSOLIDATE.items() for zone in zones}
NAMES = sorted({PARENT.get(code, code) for code in fe.GEN_COUNTRIES + ['NO1', 'NO2', 'SE1', 'SE3', 'DK1', 'DK2']
                if fe.ZONES.get(code, '') and PARENT.get(code, code) not in fe.ELEXON_ZONES})


def complete(day, mw=100.0):
    """A zone of a file of the archive with the mean of all of `day`."""
    last = carry_over.day_bounds(day)[1] - timedelta(hours=1)
    return {'mix': {'Fossil Gas': mw}, 'total_mw': mw, 'renewable_pct': 0, 'data_time': last.isoformat(),
            'period': 'day_mean', 'intervals': 24}


def instant(day):
    """What the archive had for Albania: the last instant ENTSO-E had, of the day before."""
    return {'mix': {'Fossil Gas': 50.0}, 'total_mw': 50.0, 'renewable_pct': 0,
            'data_time': (carry_over.day_bounds(day)[0] - timedelta(hours=1)).isoformat()}


def answer(first, last, mw=600.0):
    """A75 of a zone for the days `first` to `last`, by the hour: a quarter solar."""
    start = carry_over.day_bounds(first)[0]
    hours = int((carry_over.day_bounds(last)[1] - start) / timedelta(hours=1))
    return document(series(start, [mw * 0.25] * hours, psr='B16'), series(start, [mw * 0.75] * hours, psr='B04'))


class LateMeans(Feed):
    def setUp(self):
        super().setUp()
        os.makedirs('data/archive')
        for day in (date(2026, 12, 11), D12, D13):
            zones = {name: complete(day) for name in NAMES}
            zones['AL'] = instant(day)
            self.put(day, zones)

    def put(self, day, zones):
        with open(f'data/archive/generation-mix-{day.isoformat()}.json', 'w', encoding='utf-8') as f:
            json.dump({'updated': 'x', 'source': 'ENTSO-E Transparency Platform', 'zones': zones}, f)

    def zone(self, day, name):
        with open(f'data/archive/generation-mix-{day.isoformat()}.json', encoding='utf-8') as f:
            return json.load(f)['zones'].get(name)

    def late(self):
        return {query['in_Domain']: query for query in
                (dict(urllib.parse.parse_qsl(urllib.parse.urlsplit(url).query))
                 for url in self.asked.get('Late means', []))}

    def state(self):
        with open('data/status.json', encoding='utf-8') as f:
            return json.load(f).get('late_means')

    def run_at(self, when, late=None, generation=None):
        return self.entsoe(when, generation=generation if generation is not None else {'PT': 8000},
                           flows={('PT', 'ES'): 1000}, late=late)

    def test_albania_gets_the_mean_of_its_two_days_in_one_request(self):
        code, log = self.run_at(WHEN, late={'AL': answer(D12, D13)})
        self.assertEqual(code, 0)
        asked = self.late()
        self.assertEqual(list(asked), [fe.GEN_ZONES['AL']])                  # complete zones are not asked
        query = asked[fe.GEN_ZONES['AL']]
        self.assertEqual((query['documentType'], query['processType']), ('A75', 'A16'))
        self.assertEqual(query['periodStart'], '202612112300')               # 12 Dec, Brussels
        self.assertEqual(query['periodEnd'], '202612132300')                 # to the end of 13 Dec
        for day in (D12, D13):
            al = self.zone(day, 'AL')
            self.assertEqual((al['period'], al['intervals'], al['total_mw']), ('day_mean', 24, 600.0), day)
            self.assertTrue(fe.mean_is_complete(al, day))
        self.assertEqual(self.zone(D12, 'PT'), complete(D12))               # the others as they were
        self.assertIn('Late means: asking again for AL (2 days)', log)
        self.assertNotEqual(self.zone(date(2026, 12, 11), 'AL').get('period'), 'day_mean')   # given up: the rewrite's

    def test_once_an_hour_at_most(self):
        self.run_at(WHEN)                                                    # ENTSO-E has nothing for Albania yet
        self.assertEqual(self.state()['next_request'], '2026-12-14T11:28:05+00:00')
        self.assertEqual(self.state()['zones'], ['AL'])
        for minutes in (15, 30, 45):
            _code, log = self.run_at(WHEN + timedelta(minutes=minutes), late={'AL': answer(D12, D13)})
            self.assertNotIn('Late means', self.asked)
            self.assertIn('Late means: not asked before 11:28 UTC (once an hour)', log)
        self.run_at(WHEN + timedelta(minutes=60), late={'AL': answer(D12, D13)})
        self.assertIn(fe.GEN_ZONES['AL'], self.late())
        self.assertEqual(self.zone(D13, 'AL')['period'], 'day_mean')

    def test_a_day_that_comes_is_not_asked_again(self):
        self.run_at(WHEN, late={'AL': answer(D12, D12)})                    # only the 12th published yet
        self.assertEqual(self.zone(D12, 'AL')['period'], 'day_mean')
        self.assertNotEqual(self.zone(D13, 'AL').get('period'), 'day_mean')
        self.run_at(WHEN + timedelta(hours=1), late={'AL': answer(D12, D13)})
        self.assertEqual(self.late()[fe.GEN_ZONES['AL']]['periodStart'], '202612122300')   # the 13th only
        self.assertEqual(self.zone(D13, 'AL')['period'], 'day_mean')
        self.run_at(WHEN + timedelta(hours=2), late={'AL': answer(D12, D13)})
        self.assertNotIn('Late means', self.asked)                           # nothing left to complete
        self.assertEqual(self.state()['zones'], [])

    def test_a_mean_of_part_of_the_day_is_completed(self):
        bulgaria = complete(D13)
        bulgaria.update(intervals=22, data_time=(carry_over.day_bounds(D13)[1] - timedelta(hours=3)).isoformat())
        zones = {name: complete(D13) for name in NAMES}
        zones['BG'] = bulgaria
        self.put(D13, zones)
        self.run_at(WHEN, late={'BG': answer(D13, D13, 2000.0), 'AL': answer(D12, D12)})
        bg = self.zone(D13, 'BG')
        self.assertEqual((bg['intervals'], bg['total_mw']), (24, 2000.0))
        self.assertEqual(sorted(self.late()), sorted([fe.GEN_ZONES['AL'], fe.GEN_ZONES['BG']]))

    def test_a_zone_missing_from_the_file_is_asked_for(self):
        zones = {name: complete(D13) for name in NAMES if name != 'MK'}
        self.put(D13, zones)
        self.run_at(WHEN)
        self.assertIn(fe.GEN_ZONES['MK'], self.late())                       # North Macedonia: no answer
        self.assertIsNone(self.zone(D13, 'MK'))

    def test_a_country_from_energinet_is_not_asked_of_entsoe(self):
        zones = {name: complete(D13) for name in NAMES}
        zones['DK'] = dict(complete(D13), intervals=20, attribution='Source: Energinet (www.energidataservice.dk)',
                           data_time=(carry_over.day_bounds(D13)[1] - timedelta(hours=5)).isoformat())
        self.put(D13, zones)
        self.run_at(WHEN)
        self.assertNotIn(fe.GEN_ZONES['DK1'], self.late())
        self.assertNotIn(fe.GEN_ZONES['DK2'], self.late())

    def test_in_the_first_hours_only_the_day_before_that(self):
        first_hours = datetime(2026, 12, 13, 23, 50, 5, tzinfo=timezone.utc)    # 00:50 on the 14th in Brussels
        self.run_at(first_hours, late={'AL': answer(D12, D13)})
        query = self.late()[fe.GEN_ZONES['AL']]
        self.assertEqual((query['periodStart'], query['periodEnd']), ('202612112300', '202612122300'))

    def test_nothing_is_asked_when_entsoe_gives_nothing(self):
        self.run_at(WHEN, late={'AL': answer(D12, D13)}, generation={})
        self.assertNotIn('Late means', self.asked)

    def test_the_rewrite_leaves_the_two_days_before_to_the_runs(self):
        found = ba.means_to_do(ba.GENERATION_FILES, 'zones', date(2026, 12, 14))
        self.assertEqual(sorted(found), [date(2026, 12, 11)])


if __name__ == '__main__':
    unittest.main()
