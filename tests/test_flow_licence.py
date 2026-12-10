"""The flow between France and Great Britain includes the data of IFA, which ENTSO-E's list of data available
for free re-use leaves out: its corridors and its net flow say they are not under CC BY 4.0, in the file and in
the day means of the archive; the other flows say nothing, as before."""

import json
import os
import sys
import unittest
from datetime import datetime, timezone

sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..'))
sys.path.insert(0, os.path.dirname(__file__))

import fetch_entsoe as fe
from test_carry_over import Feed


class TheMarks(unittest.TestCase):
    def test_france_great_britain_in_either_direction(self):
        for frm, to in (('FR', 'GB'), ('GB', 'FR')):
            got = fe.licence_of(frm, to)
            self.assertEqual(got['license'], 'source-terms')
            self.assertIn('IFA', got['license_note'])
            self.assertIn('Not under CC BY 4.0', got['license_note'])

    def test_no_other_border(self):
        for frm, to in (('NO', 'GB'), ('FR', 'DE'), ('PT', 'ES')):
            self.assertEqual(fe.licence_of(frm, to), {})

    def test_the_net_flow_of_the_pair(self):
        corridors = {name: {'from': name[:2], 'to': name[-2:], 'latest': {'mw': mw}}
                     for name, mw in (('FR→GB', 2000), ('GB→FR', 0), ('NO→GB', 1400))}
        net = fe.net_flows(corridors)
        self.assertEqual(net['FR-GB']['license'], 'source-terms')
        self.assertNotIn('license', net['GB-NO'])

    def test_a_corridor_kept_from_before_gets_the_mark_too(self):
        kept = {'FR→GB': {'from': 'FR', 'to': 'GB'}, 'NO→GB': {'from': 'NO', 'to': 'GB'}}
        fe.mark_licences(kept)
        self.assertEqual(kept['FR→GB']['license'], 'source-terms')
        self.assertNotIn('license', kept['NO→GB'])


class ARun(Feed):
    WHEN = datetime(2026, 12, 10, 14, 30, 5, tzinfo=timezone.utc)

    def flows(self):
        with open('data/cross-border-flows.json', encoding='utf-8') as f:
            return json.load(f)

    def test_the_file_says_it_for_france_great_britain_only(self):
        code, _log = self.entsoe(self.WHEN, flows={('FR', 'GB'): 2000, ('GB', 'FR'): 0, ('NO', 'GB'): 1400,
                                                   ('PT', 'ES'): 1000})
        self.assertEqual(code, 0)
        doc = self.flows()
        for name in ('FR→GB', 'GB→FR'):
            self.assertEqual(doc['corridors'][name]['license'], 'source-terms', name)
            self.assertIn('IFA', doc['corridors'][name]['license_note'])
        self.assertEqual(doc['net']['FR-GB']['license'], 'source-terms')
        for name in ('NO→GB', 'PT→ES'):
            self.assertNotIn('license', doc['corridors'][name])
        self.assertNotIn('license', doc['net']['ES-PT'])
        self.assertEqual(list(doc)[:4], ['updated', 'source', 'corridors', 'net'])     # the shape the site reads

    def test_and_keeps_saying_it_when_the_corridor_is_carried_over(self):
        self.entsoe(self.WHEN, flows={('FR', 'GB'): 2000, ('PT', 'ES'): 1000})
        self.entsoe(datetime(2026, 12, 10, 14, 45, 5, tzinfo=timezone.utc), flows={('PT', 'ES'): 1000})
        doc = self.flows()
        self.assertTrue(doc['corridors']['FR→GB'].get('carried_over'))
        self.assertEqual(doc['corridors']['FR→GB']['license'], 'source-terms')

    def test_the_day_means_of_the_archive_say_it_too(self):
        after_midnight = datetime(2026, 12, 9, 23, 50, 5, tzinfo=timezone.utc)     # 00:50 on 10 Dec in Brussels
        self.entsoe(after_midnight, flows={('FR', 'GB'): 2000, ('PT', 'ES'): 1000})
        with open('data/archive/cross-border-flows-2026-12-09.json', encoding='utf-8') as f:
            doc = json.load(f)
        self.assertEqual(doc['corridors']['FR→GB']['period'], 'day_mean')
        self.assertEqual(doc['corridors']['FR→GB']['license'], 'source-terms')
        self.assertEqual(doc['net']['FR-GB']['license'], 'source-terms')
        self.assertNotIn('license', doc['corridors']['PT→ES'])


if __name__ == '__main__':
    unittest.main()
