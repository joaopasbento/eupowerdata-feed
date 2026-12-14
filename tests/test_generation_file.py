"""generation-mix.json: every zone's mix and total_mw to one decimal, worked out
before rounding; and the note on a zone ENTSO-E has stopped publishing (North
Macedonia since 11 Dec 2026), for as long as it is not in the file."""

import json
import os
import sys
import unittest
from datetime import datetime, timezone

sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..'))
sys.path.insert(0, os.path.dirname(__file__))

import fetch_entsoe as fe
from test_carry_over import Feed

WHEN = datetime(2026, 12, 14, 10, 30, 5, tzinfo=timezone.utc)


class GenerationFile(Feed):
    def doc(self):
        with open('data/generation-mix.json', encoding='utf-8') as f:
            return json.load(f)


class OneDecimal(GenerationFile):
    def test_every_zone_has_one_decimal(self):
        code, _log = self.entsoe(WHEN, generation={'PT': 1234.56789, 'DE': 70000.123456, 'NO1': 3.333333,
                                                   'NO2': 7.777777})
        self.assertEqual(code, 0)
        zones = self.doc()['zones']
        self.assertEqual(zones['PT']['mix'], {'Solar': 308.6, 'Fossil Gas': 925.9})
        self.assertEqual(zones['PT']['total_mw'], 1234.6)
        for name, entry in zones.items():
            for value in list(entry['mix'].values()) + [entry['total_mw']]:
                self.assertEqual(value, round(value, 1), f'{name}: {value}')

    def test_the_sums_and_the_percentages_are_worked_out_before(self):
        self.entsoe(WHEN, generation={'PT': 8000, 'SE1': 0.24, 'SE3': 0.24})
        se = self.doc()['zones']['SE']
        # Solar of 0.06 in each zone: 0.12 added up, 0.1 rounded (0.2 if each zone were rounded first).
        self.assertEqual(se['mix']['Solar'], 0.1)
        self.assertEqual(se['total_mw'], 0.5)              # 0.48
        self.assertEqual(se['renewable_pct'], 25.0)       # 0.12 of 0.48, not 0.1 of 0.5

    def test_the_day_means_stay_as_they_were(self):
        self.entsoe(datetime(2026, 12, 13, 23, 50, 5, tzinfo=timezone.utc), generation={'PT': 1234.56789})
        with open('data/archive/generation-mix-2026-12-13.json', encoding='utf-8') as f:
            pt = json.load(f)['zones']['PT']
        self.assertEqual(pt['period'], 'day_mean')
        self.assertEqual((pt['mix'], pt['total_mw']), ({'Solar': 308.6, 'Fossil Gas': 925.9}, 1234.5))


class AZoneENTSOEStoppedPublishing(GenerationFile):
    def test_north_macedonia_is_said_to_be_missing(self):
        self.entsoe(WHEN, generation={'PT': 8000, 'RS': 4000})
        doc = self.doc()
        self.assertEqual(list(doc), ['updated', 'source', 'zones', 'missing'])     # what the site reads stays first
        self.assertNotIn('MK', doc['zones'])
        missing = doc['missing']['MK']
        self.assertEqual(missing['since'], '2026-12-11')
        self.assertTrue(missing['note'].startswith('Note of EUPowerData (no notice from the source): '))
        self.assertIn('since 11 Dec 2026', missing['note'])
        self.assertEqual(list(doc['missing']), ['MK'])

    def test_and_the_note_goes_away_when_it_comes_back(self):
        self.entsoe(WHEN, generation={'PT': 8000})
        self.assertIn('missing', self.doc())
        self.entsoe(WHEN.replace(minute=45), generation={'PT': 8000, 'MK': 700})
        doc = self.doc()
        self.assertIn('MK', doc['zones'])
        self.assertNotIn('missing', doc)

    def test_a_zone_kept_from_before_is_not_missing(self):
        self.entsoe(WHEN, generation={'PT': 8000, 'MK': 700})
        self.entsoe(WHEN.replace(minute=45), generation={'PT': 8000})
        doc = self.doc()
        self.assertTrue(doc['zones']['MK']['carried_over'])
        self.assertNotIn('missing', doc)

    def test_the_note_stays_when_gb_is_put_in(self):
        self.entsoe(WHEN, generation={'PT': 8000})
        self.elexon(WHEN)
        doc = self.doc()
        self.assertIn('GB', doc['zones'])
        self.assertIn('MK', doc['missing'])

    def test_the_text_of_the_note(self):
        self.assertIsNone(fe.missing_generation({'MK': {}}))
        self.assertEqual(fe.missing_generation({})['MK'], fe.MISSING_GENERATION['MK'])


if __name__ == '__main__':
    unittest.main()
