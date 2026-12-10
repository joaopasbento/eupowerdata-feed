"""fetch_transfer_capacity.py: the day-ahead forecast capacity of each border
(ENTSO-E 11.1.A, A61), on real answers of ENTSO-E for 18 Nov 2026."""

import os
import shutil
import sys
import tempfile
import unittest
from datetime import datetime, timezone

sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..'))
sys.path.insert(0, os.path.dirname(__file__))

import fetch_transfer_capacity as tc
from entsoe_real import KEY, Entsoe, sample
from feed_common import Budget, Response, load_json, write_json

PT, ES, FR = '10YPT-REN------W', '10YES-REE------0', '10YFR-RTE------C'
RS, HU = '10YCS-SERBIATSOV', '10YHU-MAVIR----U'
# 13:00 Brussels time on 17 Nov 2026: tomorrow (the 18th, the day of the answers) is due.
AFTERNOON = datetime(2026, 11, 17, 12, 0, tzinfo=timezone.utc)
MORNING = datetime(2026, 11, 18, 8, 0, tzinfo=timezone.utc)      # 09:00 Brussels time on the 18th


def answers():
    return [
        ({'out_Domain': PT, 'in_Domain': ES}, 'capacity_A61_PT_ES.xml'),
        ({'out_Domain': ES, 'in_Domain': FR}, 'capacity_A61_ES_FR.xml'),
        ({'out_Domain': RS, 'in_Domain': HU}, 'capacity_A61_RS_HU.xml'),
    ]


class ReadCapacity(unittest.TestCase):
    def test_hourly_answer_is_filled_out_to_every_hour(self):
        days = tc.read_capacity(sample('capacity_A61_PT_ES.xml'), PT, ES)
        self.assertEqual(list(days), ['2026-11-18'])
        day = days['2026-11-18']
        self.assertEqual(day['start'], '2026-11-17T23:00:00+00:00')
        self.assertEqual(day['step_minutes'], 60)
        self.assertEqual(len(day['mw']), 24)
        # Positions 1, 2, 5, 7 and 9 are written; curve A03 repeats each until the next.
        self.assertEqual(day['mw'][:10], [2640, 4040, 4040, 4040, 3870, 3870, 4040, 4040, 2640, 2640])
        self.assertEqual(day['mw'][-1], 2640)

    def test_quarter_hour_answer_keeps_its_resolution(self):
        day = tc.read_capacity(sample('capacity_A61_ES_FR.xml'), ES, FR)['2026-11-18']
        self.assertEqual(day['step_minutes'], 15)
        self.assertEqual(len(day['mw']), 96)
        self.assertEqual((day['mw'][0], day['mw'][28], day['mw'][36], day['mw'][64], day['mw'][95]),
                         (1800, 1300, 800, 1300, 1800))

    def test_one_point_covers_the_whole_day(self):
        day = tc.read_capacity(sample('capacity_A61_RS_HU.xml'), RS, HU)['2026-11-18']
        self.assertEqual(day['mw'], [500] * 24)

    def test_other_direction_is_not_taken(self):
        self.assertEqual(tc.read_capacity(sample('capacity_A61_PT_ES.xml'), ES, PT), {})


class Plan(unittest.TestCase):
    def test_every_corridor_is_asked_for_once_with_the_zones_of_its_flow(self):
        jobs = tc.plan(None, AFTERNOON)
        self.assertEqual(len(jobs), len(tc.CORRIDORS))
        params = {name: p for name, _label, p in jobs}
        self.assertEqual(params['IT→ME']['out_Domain'], '10Y1001A1001A71M')       # Centre-South
        self.assertEqual(params['DE→DK']['in_Domain'], '10YDK-1--------W')
        self.assertEqual(params['PT→ES']['periodStart'], '202611162300')            # today and tomorrow
        self.assertEqual(params['PT→ES']['periodEnd'], '202611182300')
        self.assertEqual(params['PT→ES']['documentType'], 'A61')
        self.assertEqual(params['PT→ES']['contract_MarketAgreement.Type'], 'A01')

    def test_no_flow_based_border_is_asked_for(self):
        names = {tc.name_of(*pair) for pair in tc.CORRIDORS}
        for name in ('FR→DE', 'DE→AT', 'DE→PL', 'NO→SE', 'SE→FI', 'AT→HU', 'EE→LV', 'LT→PL', 'SI→HR'):
            self.assertNotIn(name, names)

    def test_france_great_britain_is_left_out_for_its_licence(self):
        names = {tc.name_of(*pair) for pair in tc.CORRIDORS}
        self.assertNotIn('FR→GB', names)
        self.assertNotIn('GB→FR', names)
        self.assertFalse(set(tc.GB_LEFT_OUT) & set(tc.CORRIDORS))

    def test_both_directions_of_every_border(self):
        pairs = set(tc.CORRIDORS)
        self.assertTrue(all((to, frm) in pairs for frm, to in pairs))

    def test_corridor_with_tomorrow_is_not_asked_again(self):
        doc = {tc.BLOCK: {'corridors': {'PT→ES': {'days': {'2026-11-18': {}}}}, 'asked': {}}}
        names = [name for name, _l, _p in tc.plan(doc, AFTERNOON)]
        self.assertNotIn('PT→ES', names)
        self.assertIn('ES→PT', names)

    def test_before_noon_today_is_enough(self):
        doc = {tc.BLOCK: {'corridors': {'PT→ES': {'days': {'2026-11-18': {}}}}, 'asked': {}}}
        names = [name for name, _l, _p in tc.plan(doc, MORNING)]
        self.assertNotIn('PT→ES', names)

    def test_asked_less_than_an_hour_ago_waits(self):
        doc = {tc.BLOCK: {'corridors': {}, 'asked': {'PT→ES': '2026-11-17T11:30:00+00:00'}}}
        names = [name for name, _l, _p in tc.plan(doc, AFTERNOON)]
        self.assertNotIn('PT→ES', names)
        doc[tc.BLOCK]['asked']['PT→ES'] = '2026-11-17T10:30:00+00:00'
        self.assertIn('PT→ES', [name for name, _l, _p in tc.plan(doc, AFTERNOON)])


class Main(unittest.TestCase):
    def setUp(self):
        self.folder = tempfile.mkdtemp()
        self.addCleanup(shutil.rmtree, self.folder)
        self.path = os.path.join(self.folder, 'transfer-capacity.json')
        self._path, tc.OUT_PATH = tc.OUT_PATH, self.path
        self.addCleanup(setattr, tc, 'OUT_PATH', self._path)
        os.environ['ENTSOE_API_KEY'] = KEY

    def run_at(self, now, entsoe):
        return tc.main(now=now, get=entsoe, budget=Budget(30), interval=0)

    def test_file_has_only_the_borders_that_answered(self):
        self.assertEqual(self.run_at(AFTERNOON, Entsoe(answers())), 0)
        doc = load_json(self.path)
        block = doc[tc.BLOCK]
        self.assertEqual(block['license'], 'cc-by-4.0')
        self.assertIn('CC BY 4.0', block['attribution'])
        self.assertIn('A61', block['source'])
        self.assertEqual(list(block['corridors']), ['PT→ES', 'ES→FR', 'RS→HU'])
        entry = block['corridors']['PT→ES']
        self.assertEqual((entry['from'], entry['to'], entry['out_domain'], entry['in_domain']), ('PT', 'ES', PT, ES))
        self.assertEqual(entry['fetched_at'], '2026-11-17T12:00:00+00:00')
        self.assertEqual(entry['data_time'], '2026-11-18T22:00:00+00:00')
        self.assertEqual(block['corridors']['ES→FR']['data_time'], '2026-11-18T22:45:00+00:00')
        self.assertEqual(doc['data_time'], '2026-11-18T22:45:00+00:00')
        self.assertEqual(doc['updated'], '2026-11-17T12:00:00+00:00')
        # Every corridor was asked for, and the time is kept for the hourly rule.
        self.assertEqual(len(block['asked']), len(tc.CORRIDORS))

    def test_failed_request_keeps_what_was_published(self):
        self.run_at(AFTERNOON, Entsoe(answers()))
        later = datetime(2026, 11, 17, 13, 30, tzinfo=timezone.utc)
        doc = load_json(self.path)
        doc[tc.BLOCK]['corridors']['PT→ES']['days'].pop('2026-11-18')
        doc[tc.BLOCK]['corridors']['PT→ES']['days']['2026-11-17'] = {
            'start': '2026-11-16T23:00:00+00:00', 'step_minutes': 60, 'mw': [3000] * 24}
        write_json(self.path, doc)
        entsoe = Entsoe([({'out_Domain': PT, 'in_Domain': ES}, Response(503, {}, b'busy'))])
        self.run_at(later, entsoe)
        entry = load_json(self.path)[tc.BLOCK]['corridors']['PT→ES']
        self.assertTrue(entry['carried_over'])
        self.assertEqual(entry['fetched_at'], '2026-11-17T12:00:00+00:00')
        self.assertEqual(entry['days']['2026-11-17']['mw'], [3000] * 24)

    def test_past_days_are_taken_out_and_an_empty_corridor_dropped(self):
        self.run_at(AFTERNOON, Entsoe(answers()))
        two_days_on = datetime(2026, 11, 19, 8, 0, tzinfo=timezone.utc)   # 09:00 on the 19th
        self.run_at(two_days_on, Entsoe())                                  # ENTSO-E has nothing
        # A day gone by is not shown as if it were today's: the file is left with no corridor.
        self.assertEqual(load_json(self.path)[tc.BLOCK]['corridors'], {})

    def test_run_with_nothing_to_ask_leaves_the_file(self):
        self.run_at(AFTERNOON, Entsoe(answers()))
        before = load_json(self.path)
        soon = datetime(2026, 11, 17, 12, 15, tzinfo=timezone.utc)
        entsoe = Entsoe(answers())
        self.run_at(soon, entsoe)
        self.assertEqual(entsoe.asked, [])                      # all asked for less than an hour ago
        self.assertEqual(load_json(self.path), before)


if __name__ == '__main__':
    unittest.main()
