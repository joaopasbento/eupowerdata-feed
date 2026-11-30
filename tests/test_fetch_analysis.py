"""Tests for the daily step of the analyses of the Pro plan (fetch_analysis.py): it writes one file per analysis
and zone, the battery's summary and the index, all with the frame of analysis_common.py, from the price history
only (no ENTSO-E), and writes nothing when nothing changes. On the small real excerpt of the price history the
tests of the analyses use (tests/fixtures/analysis/price-days.json.gz). No network.

Run from the repository root:  python -m unittest discover -s tests -v
"""

import contextlib
import gzip
import io
import json
import os
import tempfile
import unittest
from datetime import datetime, timezone

import fetch_analysis as fa

FIXTURE = os.path.join(os.path.dirname(os.path.abspath(__file__)), 'fixtures', 'analysis', 'price-days.json.gz')
NOW = datetime(2026, 11, 30, 15, 30, tzinfo=timezone.utc)


class TheDailyStep(unittest.TestCase):

    def setUp(self):
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.prices = os.path.join(folder.name, 'price-history')
        self.out = os.path.join(folder.name, 'analysis')
        with open(FIXTURE, 'rb') as f:
            by_zone = json.loads(gzip.decompress(f.read()))
        for zone, days in by_zone.items():
            years = {}
            for day, block in days.items():
                years.setdefault(day[:4], {})[day] = block
            for year, blocks in years.items():
                os.makedirs(os.path.join(self.prices, zone), exist_ok=True)
                with open(os.path.join(self.prices, zone, f'{year}.json'), 'w', encoding='utf-8') as f:
                    json.dump({'zone': zone, 'year': int(year), 'days': blocks}, f)
        with open(os.path.join(self.prices, 'index.json'), 'w', encoding='utf-8') as f:
            json.dump({'zones': {'DE-LU': {'license': 'cc-by-4.0', 'attribution': 'Bundesnetzagentur | SMARD.de',
                                           'license_url': 'https://creativecommons.org/licenses/by/4.0/'},
                                 'PT': {'license': 'omie', 'attribution': 'OMIE',
                                        'license_url': 'https://www.omie.es/en/legal-warning'}}}, f)
        self.zones = sorted(by_zone)

    def run_step(self):
        with contextlib.redirect_stdout(io.StringIO()) as log:
            code = fa.main(now=NOW, folder=self.out, price_folder=self.prices, update_production=False)
        return code, log.getvalue()

    def read(self, *parts):
        with open(os.path.join(self.out, *parts), encoding='utf-8') as f:
            return json.load(f)

    def test_a_file_per_analysis_and_zone_the_summary_and_the_index(self):
        code, _log = self.run_step()
        self.assertEqual(code, 0)
        index = self.read('index.json')
        self.assertEqual(sorted(index['analyses']), ['battery', 'capture', 'negative_prices', 'week'])
        for name, entry in index['analyses'].items():
            self.assertEqual(sorted(entry['zones']), self.zones, name)
            for zone, info in entry['zones'].items():
                doc = self.read(info['file'])
                self.assertEqual((doc['analysis'], doc['zone']), (name, zone))
                self.assertEqual(sorted(doc['tables']), info['tables'])
                self.assertTrue(set(doc['tables']) <= set(entry['tables']))
                for table in doc['tables'].values():          # rows of fixed fields: ready for CSV
                    self.assertTrue(all(len(row) == len(table['fields']) for row in table['rows']))
                self.assertTrue(doc['sources'] and all(s.get('license') for s in doc['sources']))
                self.assertNotIn('entso', json.dumps(doc).lower())
        self.assertEqual(self.read('battery', 'summary.json')['zone'], 'all')

    def test_nothing_new_writes_nothing(self):
        self.run_step()
        _code, log = self.run_step()
        self.assertIn(', 0 written,', log)

    def test_with_no_price_history_it_fails(self):
        with contextlib.redirect_stdout(io.StringIO()):
            code = fa.main(now=NOW, folder=self.out, price_folder=os.path.join(self.out, 'none'),
                           update_production=False)
        self.assertEqual(code, 1)


if __name__ == '__main__':
    unittest.main()
