"""Tests for what fetch_datacenters.py does when Overpass does not answer: it
tries again later in the same run and, if it still has nothing, the run ends
well with a warning while the file kept is at most 7 days old. On a real
answer of Overpass (tests/fixtures/datacenters, the data centres of Lisbon on
24 Nov 2026) and the error the runs saw ("Network is unreachable"). No network.

Run from the repository root:  python -m unittest discover -s tests -v
"""

import contextlib
import io
import json
import os
import tempfile
import unittest
import urllib.error
from datetime import datetime, timedelta, timezone

import fetch_datacenters as fd

ANSWER = os.path.join(os.path.dirname(os.path.abspath(__file__)), 'fixtures', 'datacenters', 'overpass_lisbon.json')


class Overpass:
    """Fails `failures` times as the runs saw, then gives the saved answer."""

    def __init__(self, failures):
        self.failures, self.calls = failures, 0

    def __call__(self, request, timeout=90, **_kwargs):
        self.calls += 1
        if self.calls <= self.failures:
            raise urllib.error.URLError(OSError(101, 'Network is unreachable'))
        return open(ANSWER, 'rb')


def quiet(function, *args, **kwargs):
    with contextlib.redirect_stdout(io.StringIO()) as log:
        result = function(*args, **kwargs)
    return result, log.getvalue()


class TryingAgainLater(unittest.TestCase):

    def test_after_three_quick_failures_it_waits_and_gets_the_answer(self):
        waits = []
        overpass = Overpass(failures=4)
        elements, log = quiet(fd.fetch_overpass, urlopen=overpass, sleep=waits.append)
        with open(ANSWER, encoding='utf-8') as f:
            self.assertEqual(elements, json.load(f)['elements'])
        self.assertEqual(waits, [10, 10, 300, 600])
        self.assertIn('Trying again in 5 minutes', log)

    def test_when_every_attempt_fails_it_gives_nothing(self):
        waits = []
        overpass = Overpass(failures=99)
        elements, log = quiet(fd.fetch_overpass, urlopen=overpass, sleep=waits.append)
        self.assertEqual((elements, overpass.calls), ([], 6))
        self.assertEqual(sum(waits), 10 + 10 + 300 + 600 + 900)
        self.assertIn('All Overpass attempts failed', log)


class TheWebsite(unittest.TestCase):

    def test_only_a_web_address_is_kept(self):
        def one(tags):
            element = {'type': 'node', 'id': 1, 'lat': 38.7, 'lon': -9.1, 'tags': {'name': 'DC', **tags}}
            found = fd.parse_elements([element])
            return found[0]['website'] if found else None
        self.assertEqual(one({'website': 'https://example.com'}), 'https://example.com')
        self.assertEqual(one({'website': 'javascript:alert(1)'}), '')
        self.assertEqual(one({'url': 'data:text/html,x'}), '')


class TheEndOfTheRun(unittest.TestCase):

    NOW = datetime(2026, 11, 24, 4, 30, tzinfo=timezone.utc)

    def setUp(self):
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.path = os.path.join(folder.name, 'datacenters.json')

    def kept(self, days_old):
        with open(self.path, 'w', encoding='utf-8') as f:
            json.dump({'updated': (self.NOW - timedelta(days=days_old)).isoformat(), 'datacenters': []}, f)

    def test_a_run_that_wrote_the_file_ends_well(self):
        self.assertEqual(fd.exit_code(True, self.path, self.NOW), 0)

    def test_nothing_from_overpass_and_a_file_of_3_days_ends_well_with_a_warning(self):
        self.kept(3)
        code, log = quiet(fd.exit_code, False, self.path, self.NOW)
        self.assertEqual(code, 0)
        self.assertIn('::warning::', log)

    def test_nothing_from_overpass_and_a_file_of_8_days_fails(self):
        self.kept(8)
        code, log = quiet(fd.exit_code, False, self.path, self.NOW)
        self.assertEqual(code, 1)
        self.assertIn('::error::', log)

    def test_nothing_from_overpass_and_no_file_fails(self):
        self.assertEqual(quiet(fd.exit_code, False, self.path, self.NOW)[0], 1)

    def test_the_file_kept_is_not_touched(self):
        folder = os.path.dirname(self.path)
        here = os.getcwd()
        self.addCleanup(os.chdir, here)
        os.chdir(folder)
        os.makedirs('data')
        with open('data/datacenters.json', 'w', encoding='utf-8') as f:
            f.write('{"updated":"2026-11-23T04:00:00+00:00","datacenters":[]}')
        written, _log = quiet(fd.fetch_datacenters, fetch=lambda: [])
        self.assertFalse(written)
        with open('data/datacenters.json', encoding='utf-8') as f:
            self.assertEqual(f.read(), '{"updated":"2026-11-23T04:00:00+00:00","datacenters":[]}')



class TheEnergyFigures(unittest.TestCase):
    """The figures of each country of the Data Centers page (country_figures): Ember's last complete year
    from a small data/ember-yearly.json, the mean price of the last complete year from a small archive."""

    def setUp(self):
        self.dir = tempfile.TemporaryDirectory()
        self.addCleanup(self.dir.cleanup)
        self.ember = os.path.join(self.dir.name, 'ember-yearly.json')
        self.archive = os.path.join(self.dir.name, 'archive')
        os.makedirs(self.archive)
        with open(self.ember, 'w', encoding='utf-8') as f:
            json.dump({'countries': {
                'PT': {'year': 2025, 'clean_share_of_generation_pct': 80.882, 'emissions_intensity_gco2e_per_kwh': 127.8},
                'GB': {'year': 2025, 'clean_share_of_generation_pct': 64.2, 'emissions_intensity_gco2e_per_kwh': 217.6},
            }}, f)

    def archive_year(self, year, prices, days=None):
        """One file a day of `year` with the given {code: avg} (or a function of the day giving it)."""
        day = datetime(year, 1, 1)
        count = 0
        while day.year == year and (days is None or count < days):
            zones = {code: {'avg': value(day) if callable(value) else value,
                            'delivery_date': f'{day:%Y-%m-%d}'} for code, value in prices.items()}
            with open(os.path.join(self.archive, f'spot-prices-{day:%Y-%m-%d}.json'), 'w', encoding='utf-8') as f:
                json.dump({'zones': zones}, f)
            day += timedelta(days=1)
            count += 1

    def figures(self, previous=None, counts=None):
        return fd.country_figures(counts or {}, previous, now=datetime(2026, 12, 9, tzinfo=timezone.utc),
                                  ember_path=self.ember, archive_dir=self.archive)

    def test_ember_and_the_mean_price_of_the_last_complete_year(self):
        # 100 EUR/MWh in the first half of the year, 50 in the second: the mean of the daily means.
        self.archive_year(2025, {'PT': lambda day: 100.0 if day.month <= 6 else 50.0})
        pt = self.figures(counts={'PT': 4})['PT']
        self.assertEqual((pt['price_eur_mwh'], pt['carbon_gco2'], pt['clean_pct'], pt['grid_wait_yr'], pt['dc_count']),
                         (round((181 * 100 + 184 * 50) / 365), 128, 81, 2, 4))
        self.assertEqual(pt['sources']['price_eur_mwh']['year'], 2025)
        self.assertIn('ENTSO-E', pt['sources']['price_eur_mwh']['source'])
        self.assertEqual(pt['sources']['carbon_gco2'], {'year': 2025, 'source': fd.EMBER_SOURCE})
        self.assertEqual(pt['sources']['grid_wait_yr']['year'], None)

    def test_the_zone_of_a_country_with_several_is_named(self):
        self.archive_year(2025, {'DK': 80.0})
        self.assertIn('DK1 and DK2', self.figures()['DK']['sources']['price_eur_mwh']['source'])

    def test_too_few_days_or_none_keep_the_previous_figure(self):
        self.archive_year(2025, {'PT': 70.0}, days=300)
        previous = {'PT': {'price_eur_mwh': 78}, 'GB': {'price_eur_mwh': 102, 'sources': {
            'price_eur_mwh': {'year': 2024, 'source': 'somewhere'}}}}
        figures = self.figures(previous)
        self.assertEqual(figures['PT']['price_eur_mwh'], 78)
        self.assertEqual(figures['PT']['sources']['price_eur_mwh'], {'year': None, 'source': fd.OLD_SOURCE})
        self.assertEqual((figures['GB']['price_eur_mwh'], figures['GB']['sources']['price_eur_mwh']['source']),
                         (102, 'somewhere'))
        self.assertEqual(figures['GB']['carbon_gco2'], 218)

    def test_a_day_carried_over_does_not_count(self):
        self.archive_year(2025, {'PT': 60.0})
        path = os.path.join(self.archive, 'spot-prices-2025-03-01.json')
        with open(path, 'w', encoding='utf-8') as f:
            json.dump({'zones': {'PT': {'avg': 1000.0, 'carried_over': True}}}, f)
        self.assertEqual(fd.yearly_prices(2025, self.archive)['PT'], (60.0, 364))

    def test_nothing_known_is_null_and_every_country_is_there(self):
        figures = self.figures()
        self.assertEqual(list(figures), list(fd.GRID_WAIT_YR))
        self.assertIsNone(figures['FR']['price_eur_mwh'])
        self.assertEqual(set(figures['FR']), {'price_eur_mwh', 'carbon_gco2', 'clean_pct', 'grid_wait_yr',
                                             'dc_count', 'sources'})


if __name__ == '__main__':
    unittest.main()
