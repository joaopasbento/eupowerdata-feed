"""Tests for keeping, for a limited time, what a source did not answer for
(carry_over.py, fetch_entsoe.py, fetch_gb.py, fetch_ree.py, fetch_ren.py): a
price within the same UTC day, generation and flows for under three hours.

Run from the repository root:  python -m unittest discover -s tests -v

No network: each test runs the real main() of fetch_entsoe.py (and of
fetch_gb.py) in a temporary directory, with the clock set and with ENTSO-E and
Elexon answering only for the zones the test says. For generation and flows
ENTSO-E's answer is an XML document (tests/entsoe_xml.py) read by the real
parser; test_last_value.py tests that parser on its own.
"""

import contextlib
import io
import json
import os
import tempfile
import unittest
from unittest import mock

import fetch_entsoe as fe
import fetch_gb
import fetch_ree
import fetch_ren
from entsoe_xml import at, flow_answer, generation_answer, iso, price_answer

PRICES = 'data/spot-prices.json'
GENERATION = 'data/generation-mix.json'
FLOWS = 'data/cross-border-flows.json'
STATUS = 'data/status.json'


def read(path):
    with open(path, encoding='utf-8') as f:
        return json.load(f)


def fingerprint(path):
    """Content and identity of a file: a rewrite changes the inode."""
    stat = os.stat(path)
    with open(path, 'rb') as f:
        return f.read(), stat.st_ino, stat.st_mtime_ns


class Feed(unittest.TestCase):
    """A temporary feed directory and ways to run the scripts in it."""

    GB_DATA_TIME = iso('2026-11-16 08:30:00')      # the period Elexon's mix is for

    def setUp(self):
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.addCleanup(os.chdir, os.getcwd())
        os.chdir(folder.name)
        os.makedirs('data')

    def entsoe(self, when, prices=None, generation=None, flows=None, endpoint='https://entsoe.test/api',
               probe=None, energinet=None, late=None):
        """One run of fetch_entsoe.py at `when`. ENTSO-E answers only for what
        is given: prices {zone: EUR/MWh}, generation {zone: MW}, flows
        {(from, to): MW}. Returns (exit code, log).

        A zone's prices are hourly, of the delivery day in course at `when`:
        the price given in the first hour and 1 more in each hour after it;
        (EUR/MWh, '2026-11-16') says of which day instead.

        Generation and flows are hourly and ENTSO-E has them up to the hour
        before the run; (MW, '2026-11-16 22:00') says up to when instead, and
        a string is taken as ENTSO-E's answer itself, in XML.
        self.asked has the requests of the run, by dataset, and self.deadlines
        the time limit each dataset was given. `endpoint` is what the test of
        the endpoint comes back with: None ends the run at once. With `probe`,
        the real find_working_endpoint() runs instead and `probe(url)` is what
        ENTSO-E answers to its requests: (body, None) or (None, reason).
        `energinet` is what Energinet answers (energinet.py), when it is asked: the
        answer itself, or (None, reason) for a failure; nothing given is a failure."""
        def answer(build, spec):
            if isinstance(spec, str):
                return spec                          # the answer itself, as XML
            mw, last = spec if isinstance(spec, tuple) else (spec, None)
            return build(mw, when, last)

        answers = {
            'Prices': {zone: answer(price_answer, spec) for zone, spec in (prices or {}).items()},
            'Generation': {zone: answer(generation_answer, spec) for zone, spec in (generation or {}).items()},
            'Flow': {pair: answer(flow_answer, spec) for pair, spec in (flows or {}).items()},
            'Late means': dict(late or {}),          # {code: XML}: the means of the days ENTSO-E publishes late
        }
        self.asked, self.deadlines = {}, {}

        def fetch_all(label, jobs, parser, describe, deadline):
            self.asked[label] = [url for _key, _name, url in jobs]
            self.deadlines[label] = deadline
            read = {}
            for key, name, _url in jobs:
                given = key
                if label == 'Flow':                  # (corridor, link): a test names the zones ENTSO-E is asked for
                    corridor, given = key
                    if given not in answers[label] and corridor in answers[label] and len(fe.flow_links(*corridor)) == 1:
                        given = corridor
                if given in answers[label]:
                    read[key] = parser(answers[label][given])
                    if read[key]:            # the log line, as the real fetch_all() writes it
                        print(f'  {label}: {name}... OK ({describe(read[key])})')
            return {key: value for key, value in read.items() if value}

        def energinet_get(url, deadline):
            self.asked.setdefault('Energinet', []).append(url)
            if isinstance(energinet, tuple):
                return energinet
            return (energinet, None) if energinet is not None else (None, 'HTTP 404')

        log = io.StringIO()
        with contextlib.ExitStack() as stack:
            for name, value in (('API_KEY', 'not-a-real-key'), ('utcnow', lambda: when), ('fetch_all', fetch_all),
                                ('energinet_get', energinet_get),
                                ('update_forward_curves', lambda deadline=None: None)):
                stack.enter_context(mock.patch.object(fe, name, value))
            if probe is None:
                stack.enter_context(mock.patch.object(fe, 'find_working_endpoint', lambda deadline=None: endpoint))
            else:
                stack.enter_context(mock.patch.object(fe, '_get', lambda url, deadline=None, **limits: probe(url)))
            stack.enter_context(contextlib.redirect_stdout(log))
            code = fe.main()
        return code, log.getvalue()

    def elexon(self, when, answers=True):
        """One run of fetch_gb.py at `when`, with Elexon answering or not."""
        generation = {'mix': {'Wind Onshore': 9000.0, 'Fossil Gas': 21000.0}, 'total_mw': 30000.0,
                      'renewable_pct': 30.0, 'source': 'Elexon (AGPT + wind/solar)',
                      'data_time': self.GB_DATA_TIME}
        price = {'eic': fetch_gb.GB_EIC, 'prices': [{'time': '10:00', 'hour': 10, 'price': 250.0}],
                 'latest': {'time': '10:00', 'hour': 10, 'price': 250.0}, 'avg': 250.0, 'min': 250.0,
                 'max': 250.0, 'source': 'Elexon MID (N2EX, market index)', 'currency': 'EUR'}
        log = io.StringIO()
        with mock.patch.object(fetch_gb, 'utcnow', lambda: when), \
                mock.patch.object(fetch_gb, 'fetch_gb_generation', lambda: dict(generation) if answers else None), \
                mock.patch.object(fetch_gb, 'fetch_gb_price', lambda: dict(price) if answers else None), \
                contextlib.redirect_stdout(log):
            code = fetch_gb.main()
        return code, log.getvalue()


MORNING = at('2026-11-16 10:00:05')
NINE = iso('2026-11-16 09:00:00')          # what ENTSO-E has at MORNING and at LATER: up to the hour before
LATER = at('2026-11-16 10:15:05')
LATER_STILL = at('2026-11-16 10:30:05')


class AZoneThatDoesNotAnswer(Feed):

    def test_keeps_its_value_and_the_time_it_was_obtained(self):
        self.entsoe(MORNING, prices={'PT': 50, 'ES': 60, 'FR': 70})
        first = read(PRICES)
        _code, log = self.entsoe(LATER, prices={'PT': 55, 'ES': 65})
        doc = read(PRICES)

        self.assertEqual(doc['updated'], LATER.isoformat())
        self.assertEqual(list(doc['zones']), ['PT', 'ES', 'FR'])           # FR back in its place

        fr = doc['zones']['FR']
        self.assertEqual(fr['fetched_at'], MORNING.isoformat())            # not the time of this run
        self.assertIs(fr['carried_over'], True)
        for field in ('eic', 'prices', 'latest', 'avg', 'min', 'max'):     # the value itself, untouched
            self.assertEqual(fr[field], first['zones']['FR'][field])

        pt = doc['zones']['PT']
        self.assertEqual(pt['fetched_at'], LATER.isoformat())
        self.assertNotIn('carried_over', pt)
        self.assertEqual(pt['avg'], 66.5)                                  # 55 + mean(0..23)

        # The log says which was kept and from when.
        self.assertIn(f'FR (from {MORNING.isoformat()})', log)

    def test_in_two_runs_running_still_has_the_first_time(self):
        self.entsoe(MORNING, prices={'PT': 50, 'FR': 70})
        self.entsoe(LATER, prices={'PT': 55})
        self.entsoe(LATER_STILL, prices={'PT': 58})
        doc = read(PRICES)
        self.assertEqual(doc['updated'], LATER_STILL.isoformat())
        self.assertEqual(doc['zones']['FR']['fetched_at'], MORNING.isoformat())
        self.assertIs(doc['zones']['FR']['carried_over'], True)
        self.assertEqual(doc['zones']['FR']['avg'], 81.5)                  # still the morning's 70

    def test_and_then_answers_again_replaces_the_kept_value(self):
        self.entsoe(MORNING, prices={'PT': 50, 'FR': 70})
        self.entsoe(LATER, prices={'PT': 55})
        self.entsoe(LATER_STILL, prices={'PT': 58, 'FR': 90})
        fr = read(PRICES)['zones']['FR']
        self.assertEqual(fr['fetched_at'], LATER_STILL.isoformat())
        self.assertNotIn('carried_over', fr)
        self.assertEqual(fr['avg'], 101.5)

    def test_the_same_goes_for_generation_and_flows(self):
        self.entsoe(MORNING, generation={'PT': 4000, 'FR': 50000}, flows={('PT', 'ES'): 1000, ('ES', 'FR'): 300})
        self.entsoe(LATER, generation={'PT': 4400}, flows={('PT', 'ES'): 1200})
        gen, flows = read(GENERATION), read(FLOWS)

        self.assertEqual(gen['zones']['FR']['total_mw'], 50000)
        self.assertEqual(gen['zones']['FR']['fetched_at'], MORNING.isoformat())
        self.assertIs(gen['zones']['FR']['carried_over'], True)
        self.assertEqual(gen['zones']['PT']['fetched_at'], LATER.isoformat())
        self.assertNotIn('carried_over', gen['zones']['PT'])

        kept = flows['corridors']['ES→FR']
        self.assertEqual((kept['latest']['mw'], kept['fetched_at'], kept['carried_over']),
                         (300, MORNING.isoformat(), True))
        self.assertEqual(flows['corridors']['PT→ES']['fetched_at'], LATER.isoformat())
        self.assertEqual(list(flows['corridors']), ['PT→ES', 'ES→FR'])

    def test_a_zone_entsoe_never_has_data_for_stays_absent(self):
        self.entsoe(MORNING, prices={'PT': 50})
        self.entsoe(LATER, prices={'PT': 55})
        self.assertEqual(list(read(PRICES)['zones']), ['PT'])


class ThePreviousDay(Feed):
    """Prices are per delivery day: yesterday's never pass for today's. The
    day is the market's (Central European Time): in winter it turns at 23:00
    UTC. Generation and flows are the last value published, whatever its day."""

    def test_prices_are_not_kept_in_the_first_run_of_the_next_delivery_day(self):
        self.entsoe(at('2026-11-16 22:50:00'), prices={'PT': 50, 'FR': 70})
        _code, log = self.entsoe(at('2026-11-16 23:05:00'), prices={'PT': 55})      # 00:05 on the market's clock
        prices = read(PRICES)
        self.assertEqual(list(prices['zones']), ['PT'])
        self.assertEqual(prices['zones']['PT']['fetched_at'], iso('2026-11-16 23:05:00'))
        self.assertEqual(prices['zones']['PT']['delivery_date'], '2026-11-17')
        self.assertIn('Left out, not of the day in course: FR', log)

    def test_midnight_utc_is_not_the_end_of_the_delivery_day(self):
        # 23:50 and 00:05 UTC are 00:50 and 01:05 of the same day on the market's clock.
        self.entsoe(at('2026-11-16 23:50:00'), prices={'PT': 50, 'FR': 70})
        self.entsoe(at('2026-11-17 00:05:00'), prices={'PT': 55})
        fr = read(PRICES)['zones']['FR']
        self.assertEqual((fr['delivery_date'], fr['fetched_at'], fr['carried_over']),
                         ('2026-11-17', iso('2026-11-16 23:50:00'), True))

    def test_generation_and_flows_are_kept_across_the_change_of_day(self):
        self.entsoe(at('2026-11-16 22:50:00'), prices={'PT': 50, 'FR': 70},
                    generation={'PT': 4000, 'FR': 50000}, flows={('PT', 'ES'): 1000, ('ES', 'PT'): 200})
        self.entsoe(at('2026-11-16 23:05:00'), prices={'PT': 55},
                    generation={'PT': 4400}, flows={('PT', 'ES'): 1200})

        self.assertEqual(list(read(PRICES)['zones']), ['PT'])              # the price is gone...
        fr = read(GENERATION)['zones']['FR']                               # ...the mix is not
        self.assertEqual((fr['total_mw'], fr['fetched_at'], fr['carried_over']),
                         (50000, iso('2026-11-16 22:50:00'), True))
        kept = read(FLOWS)['corridors']['ES→PT']
        self.assertEqual((kept['latest']['mw'], kept['fetched_at'], kept['carried_over']),
                         (200, iso('2026-11-16 22:50:00'), True))

    def test_prices_are_not_kept_even_if_they_were_being_kept_the_day_before(self):
        self.entsoe(at('2026-11-16 10:00:00'), prices={'PT': 50, 'FR': 70})
        self.entsoe(at('2026-11-16 22:50:00'), prices={'PT': 52})
        self.assertEqual(read(PRICES)['zones']['FR']['fetched_at'], iso('2026-11-16 10:00:00'))
        self.entsoe(at('2026-11-16 23:05:00'), prices={'PT': 55})
        self.assertNotIn('FR', read(PRICES)['zones'])

    def test_the_day_is_the_delivery_day_of_the_prices_not_the_day_they_were_obtained(self):
        # At 23:05 UTC ENTSO-E still answers with yesterday's prices for FR
        # (it should not, but the day is read from the prices, not from the
        # clock of the run): nothing of the day in course, so not obtained.
        self.entsoe(at('2026-11-16 22:50:00'), prices={'PT': 50, 'FR': 70})
        self.entsoe(at('2026-11-16 23:05:00'), prices={'PT': 55, 'FR': (75, '2026-11-16')})
        self.assertEqual(list(read(PRICES)['zones']), ['PT'])

    def test_a_price_is_kept_all_day_however_long_ago_it_was_obtained(self):
        self.entsoe(at('2026-11-15 23:10:00'), prices={'PT': 50, 'FR': 70})         # 00:10 on the 16th
        self.entsoe(at('2026-11-16 22:50:00'), prices={'PT': 55})                   # 23:50 on the 16th
        fr = read(PRICES)['zones']['FR']
        self.assertEqual((fr['fetched_at'], fr['carried_over'], fr['delivery_date']),
                         (iso('2026-11-15 23:10:00'), True, '2026-11-16'))


class TheFirstRunAfterMidnight(Feed):
    """Just after midnight ENTSO-E has nothing for the new day yet, for most
    countries. Asked "since midnight" it answered "no data" and they went
    missing; asked for the last 24 hours, it gives yesterday evening's value."""

    NIGHT = at('2026-11-17 00:59:00')

    def test_asks_for_the_last_24_hours_and_for_the_prices_of_the_day(self):
        self.entsoe(self.NIGHT, prices={'PT': 50}, generation={'PT': 4000}, flows={('PT', 'ES'): 1000})
        for label in ('Generation', 'Flow'):
            for url in self.asked[label]:
                # At least the last 24 hours; in the first hours of a delivery day, from the start of the day
                # before (23:00 UTC on the 15th), for its mean in the archive.
                self.assertIn('periodStart=202611152300&periodEnd=202611170100', url, label)
        for url in self.asked['Prices']:
            self.assertIn('periodStart=202611162300&periodEnd=202611172300', url)   # the market's day

    def test_with_only_yesterdays_values_shows_them_with_their_time(self):
        self.entsoe(self.NIGHT,
                    generation={'PT': (4000, '2026-11-16 23:00'), 'FR': (50000, '2026-11-16 21:00')},
                    flows={('PT', 'ES'): (1000, '2026-11-16 22:00'), ('ES', 'PT'): (200, '2026-11-16 23:00')})
        gen, flows = read(GENERATION), read(FLOWS)

        self.assertEqual(list(gen['zones']), ['PT', 'FR'])
        pt = gen['zones']['PT']
        self.assertEqual((pt['total_mw'], pt['data_time']), (4000, iso('2026-11-16 23:00:00')))
        self.assertEqual(pt['fetched_at'], self.NIGHT.isoformat())         # obtained now...
        self.assertNotIn('carried_over', pt)                               # ...not kept from a run
        self.assertEqual(gen['zones']['FR']['data_time'], iso('2026-11-16 21:00:00'))

        corridor = flows['corridors']['PT→ES']
        self.assertEqual(corridor['latest'], {'time': '22:00', 'mw': 1000})
        self.assertEqual(corridor['values'], [])                           # no point of today yet
        self.assertEqual(corridor['data_time'], iso('2026-11-16 22:00:00'))
        self.assertEqual(corridor['fetched_at'], self.NIGHT.isoformat())
        self.assertNotIn('carried_over', corridor)
        # The pair is as old as the older of its two corridors.
        self.assertEqual(flows['net']['ES-PT'],
                         {'from': 'PT', 'to': 'ES', 'net_mw': 800,
                          'data_time': iso('2026-11-16 22:00:00'), 'fetched_at': self.NIGHT.isoformat()})

    def test_the_days_series_never_has_a_point_of_the_day_before(self):
        self.entsoe(at('2026-11-17 02:10:00'), flows={('PT', 'ES'): 1000})   # data up to 01:00
        corridor = read(FLOWS)['corridors']['PT→ES']
        self.assertEqual(corridor['values'], [{'time': '00:00', 'mw': 990}, {'time': '01:00', 'mw': 1000}])
        self.assertEqual(corridor['latest'], {'time': '01:00', 'mw': 1000})
        self.assertEqual(corridor['data_time'], iso('2026-11-17 01:00:00'))

    def test_a_zone_with_nothing_in_24_hours_stays_absent(self):
        self.entsoe(self.NIGHT, generation={'PT': 4000, 'FR': (50000, '2026-11-15 20:00')})
        self.assertEqual(list(read(GENERATION)['zones']), ['PT'])


class UnderThreeHours(Feed):
    """Generation and flows: a zone or a corridor that does not answer keeps
    its value while it was obtained less than three hours before the run."""

    FIRST = at('2026-11-16 10:00:00')

    def first(self):
        self.entsoe(self.FIRST, prices={'PT': 50, 'FR': 70}, generation={'PT': 4000, 'FR': 50000},
                    flows={('PT', 'ES'): 1000, ('ES', 'PT'): 200})

    def again(self, when):
        return self.entsoe(at(when), prices={'PT': 55}, generation={'PT': 4400}, flows={('PT', 'ES'): 1200})

    def test_an_entry_obtained_less_than_three_hours_before_is_kept(self):
        self.first()
        _code, log = self.again('2026-11-16 12:59:59')
        gen, flows = read(GENERATION), read(FLOWS)

        fr = gen['zones']['FR']
        self.assertEqual((fr['total_mw'], fr['fetched_at'], fr['carried_over']),
                         (50000, self.FIRST.isoformat(), True))
        self.assertEqual(fr['data_time'], iso('2026-11-16 09:00:00'))      # its own, not the run's
        self.assertEqual(gen['zones']['PT']['data_time'], iso('2026-11-16 11:00:00'))

        kept = flows['corridors']['ES→PT']
        self.assertEqual((kept['latest']['mw'], kept['fetched_at'], kept['carried_over'], kept['data_time']),
                         (200, self.FIRST.isoformat(), True, iso('2026-11-16 09:00:00')))
        self.assertEqual(flows['net']['ES-PT'],
                         {'from': 'PT', 'to': 'ES', 'net_mw': 1000, 'data_time': iso('2026-11-16 09:00:00'),
                          'fetched_at': self.FIRST.isoformat(), 'carried_over': True})
        self.assertIn('1 kept from under 3 hours ago', log)
        self.assertIn(f'FR (from {self.FIRST.isoformat()})', log)

    def test_an_entry_obtained_three_hours_before_or_more_is_left_out(self):
        self.first()
        _code, log = self.again('2026-11-16 13:00:00')
        gen, flows = read(GENERATION), read(FLOWS)
        self.assertEqual(list(gen['zones']), ['PT'])
        self.assertEqual(list(flows['corridors']), ['PT→ES'])
        self.assertEqual(flows['net']['ES-PT'],
                         {'from': 'PT', 'to': 'ES', 'net_mw': 1200, 'data_time': iso('2026-11-16 12:00:00'),
                          'fetched_at': iso('2026-11-16 13:00:00')})
        self.assertIn('Left out, last obtained 3 hours ago or more: FR', log)
        # The price is from the same day: it stays.
        self.assertIs(read(PRICES)['zones']['FR']['carried_over'], True)

    def test_the_three_hours_count_from_when_it_was_obtained_not_from_when_it_was_last_kept(self):
        self.first()
        self.again('2026-11-16 12:00:00')
        self.assertIs(read(GENERATION)['zones']['FR']['carried_over'], True)
        self.again('2026-11-16 13:30:00')                                  # 1h30 after being kept, 3h30 after being obtained
        self.assertNotIn('FR', read(GENERATION)['zones'])
        self.assertNotIn('ES→PT', read(FLOWS)['corridors'])

    def legacy(self, updated):
        """generation-mix.json as it was published before these fields existed."""
        zone = {'mix': {'Solar': 10.0}, 'total_mw': 10.0, 'renewable_pct': 100.0}
        with open(GENERATION, 'w', encoding='utf-8') as f:
            json.dump({'updated': updated, 'source': 'ENTSO-E Transparency Platform',
                       'zones': {'PT': dict(zone), 'FR': dict(zone)}}, f)

    def test_a_file_from_before_these_fields_goes_by_its_own_time(self):
        self.legacy(iso('2026-11-16 07:30:00'))                            # 2h30 before the run
        self.entsoe(self.FIRST, generation={'PT': 4000})
        fr = read(GENERATION)['zones']['FR']
        self.assertEqual((fr['total_mw'], fr['fetched_at'], fr['carried_over']),
                         (10.0, iso('2026-11-16 07:30:00'), True))
        self.assertNotIn('data_time', fr)                                  # it never had one: none is made up

        self.legacy(iso('2026-11-16 06:30:00'))                            # 3h30 before the run
        self.entsoe(self.FIRST, generation={'PT': 4000})
        self.assertEqual(list(read(GENERATION)['zones']), ['PT'])


class WhenNothingAnswers(Feed):

    def test_the_file_is_not_touched(self):
        self.entsoe(MORNING, prices={'PT': 50, 'FR': 70}, generation={'PT': 4000}, flows={('PT', 'ES'): 1000})
        archive = 'data/archive/spot-prices-2026-11-16.json'
        before = fingerprint(PRICES), fingerprint(archive)

        _code, log = self.entsoe(LATER, generation={'PT': 4400}, flows={('PT', 'ES'): 1200})

        self.assertEqual((fingerprint(PRICES), fingerprint(archive)), before)
        self.assertEqual(read(PRICES)['updated'], MORNING.isoformat())       # did not move
        self.assertNotIn('carried_over', read(PRICES)['zones']['FR'])
        self.assertEqual(read(GENERATION)['updated'], LATER.isoformat())     # the others did
        self.assertIn('spot-prices.json is left exactly as it was', log)

        status = read(STATUS)
        self.assertEqual((status['prices_zones'], status['prices_zones_fetched'],
                          status['prices_zones_carried_over']), (2, 0, 2))
        self.assertEqual((status['generation_zones'], status['generation_zones_fetched'],
                          status['generation_zones_carried_over']), (1, 1, 0))

    def test_for_any_of_the_three_files_none_is_touched(self):
        self.entsoe(MORNING, prices={'PT': 50}, generation={'PT': 4000}, flows={('PT', 'ES'): 1000})
        before = [fingerprint(path) for path in (PRICES, GENERATION, FLOWS)]
        code, _log = self.entsoe(LATER)
        self.assertEqual([fingerprint(path) for path in (PRICES, GENERATION, FLOWS)], before)
        self.assertEqual(code, 0)                       # the last data are recent: a warning, not a failure
        status = read(STATUS)
        self.assertEqual(status['status'], 'ok')
        for prefix in ('prices_zones', 'generation_zones', 'flow_corridors'):
            self.assertEqual((status[prefix], status[prefix + '_fetched'], status[prefix + '_carried_over']),
                             (1, 0, 1), prefix)

    def test_a_first_run_with_nothing_writes_nothing(self):
        self.entsoe(MORNING)
        for path in (PRICES, GENERATION, FLOWS):
            self.assertFalse(os.path.exists(path), path)


class AFileFromBeforeTheseFields(Feed):
    """The prices published before 17 Nov 2026 have no delivery_date and are
    in the old shape, with every position of the answer taken for an hour.
    None of them is ever kept: a zone that does not answer in the first run of
    the new reading is left out until it does."""

    def legacy(self, updated, **more):
        zone = {'eic': 'x', 'prices': [{'time': '00:00', 'hour': 0, 'price': 40.0}],
                'latest': {'time': '00:00', 'hour': 0, 'price': 40.0}, 'avg': 40.0, 'min': 40.0, 'max': 40.0, **more}
        with open(PRICES, 'w', encoding='utf-8') as f:
            json.dump({'updated': updated, 'source': 'ENTSO-E Transparency Platform',
                       'endpoint': 'https://web-api.tp.entsoe.eu/api',
                       'zones': {'PT': dict(zone), 'FR': dict(zone)}}, f)

    def test_of_the_same_day(self):
        self.legacy(iso('2026-11-16 08:00:00'))
        _code, log = self.entsoe(MORNING, prices={'PT': 50})
        self.assertEqual(list(read(PRICES)['zones']), ['PT'])
        self.assertIn('Left out, not of the day in course: FR', log)

    def test_of_the_same_day_with_the_time_it_was_obtained(self):
        self.legacy(iso('2026-11-16 09:45:00'), fetched_at=iso('2026-11-16 09:45:00'))
        self.entsoe(MORNING, prices={'PT': 50})
        self.assertEqual(list(read(PRICES)['zones']), ['PT'])

    def test_of_a_previous_day(self):
        self.legacy(iso('2026-10-29 03:02:01'))        # the feed as it stood for 17 days
        self.entsoe(MORNING, prices={'PT': 50})
        self.assertEqual(list(read(PRICES)['zones']), ['PT'])

    def test_with_no_usable_time_at_all(self):
        self.legacy('not a time')
        self.entsoe(MORNING, prices={'PT': 50})
        self.assertEqual(list(read(PRICES)['zones']), ['PT'])


class ACountryOfSeveralZones(Feed):
    """NO is NO1 + NO2 (CONSOLIDATE). With only one of them, there is no NO to
    publish from this run."""

    def test_is_not_put_together_from_part_of_its_zones(self):
        self.entsoe(MORNING, prices={'PT': 50, 'NO1': 40, 'NO2': 60}, generation={'PT': 4000, 'NO1': 2000, 'NO2': 6000})
        first_prices, first_gen = read(PRICES), read(GENERATION)
        self.assertEqual(first_gen['zones']['NO']['total_mw'], 8000)
        self.assertEqual(first_prices['zones']['NO']['avg'], 61.5)          # mean of 40 and 60, + mean(0..23)

        _code, log = self.entsoe(LATER, prices={'PT': 55, 'NO1': 44}, generation={'PT': 4400, 'NO1': 2200})
        prices, gen = read(PRICES), read(GENERATION)

        no = gen['zones']['NO']
        self.assertEqual(no['total_mw'], 8000)                              # not 2200: that is half of Norway
        self.assertEqual(no['mix'], first_gen['zones']['NO']['mix'])
        self.assertEqual((no['fetched_at'], no['carried_over']), (MORNING.isoformat(), True))

        no = prices['zones']['NO']
        self.assertEqual(no['avg'], 61.5)                                   # not NO1's 55.5
        self.assertEqual((no['fetched_at'], no['carried_over']), (MORNING.isoformat(), True))

        for doc in (prices, gen):
            self.assertNotIn('NO1', doc['zones'])
            self.assertNotIn('NO2', doc['zones'])
            self.assertEqual(list(doc['zones']), ['PT', 'NO'])
        self.assertIn('NO: NO1 answered but NO2 did not', log)

    def test_and_is_left_out_when_there_is_nothing_from_today_to_keep(self):
        self.entsoe(MORNING, prices={'PT': 50, 'NO1': 40}, generation={'PT': 4000, 'NO2': 6000})
        self.assertEqual(list(read(PRICES)['zones']), ['PT'])
        self.assertEqual(list(read(GENERATION)['zones']), ['PT'])

    def test_with_all_its_zones_it_is_fresh(self):
        self.entsoe(MORNING, generation={'NO1': 2000, 'NO2': 6000})
        self.entsoe(LATER, generation={'NO1': 2100, 'NO2': 6300})
        no = read(GENERATION)['zones']['NO']
        self.assertEqual(no['total_mw'], 8400)
        self.assertEqual(no['fetched_at'], LATER.isoformat())
        self.assertNotIn('carried_over', no)

    def test_part_of_a_country_alone_does_not_count_as_an_answer(self):
        self.entsoe(MORNING, generation={'NO1': 2000, 'NO2': 6000})
        before = fingerprint(GENERATION)
        self.entsoe(LATER, generation={'NO1': 2100})
        self.assertEqual(fingerprint(GENERATION), before)


class TheNetBlock(Feed):

    def test_is_worked_out_from_the_corridors_in_the_file_kept_ones_included(self):
        self.entsoe(MORNING, flows={('PT', 'ES'): 1000, ('ES', 'PT'): 200, ('ES', 'FR'): 500, ('FR', 'ES'): 100})
        self.assertEqual(read(FLOWS)['net']['ES-PT'],
                         {'from': 'PT', 'to': 'ES', 'net_mw': 800, 'data_time': NINE,
                          'fetched_at': MORNING.isoformat()})

        self.entsoe(LATER, flows={('PT', 'ES'): 1500, ('ES', 'FR'): 550, ('FR', 'ES'): 150})
        flows = read(FLOWS)

        self.assertIs(flows['corridors']['ES→PT']['carried_over'], True)
        # 1500 of this run against the 200 kept from the morning: what the file shows.
        self.assertEqual(flows['net']['ES-PT'],
                         {'from': 'PT', 'to': 'ES', 'net_mw': 1300, 'data_time': NINE,
                          'fetched_at': MORNING.isoformat(), 'carried_over': True})
        # A pair with both corridors from this run has this run's time and no mark.
        self.assertEqual(flows['net']['ES-FR'],
                         {'from': 'ES', 'to': 'FR', 'net_mw': 400, 'data_time': NINE,
                          'fetched_at': LATER.isoformat()})
        # A pair with no corridor in the file is not in the net block at all.
        self.assertNotIn('DE-FR', flows['net'])
        self.assertEqual(list(flows['net']), ['ES-PT', 'ES-FR'])

        # Every pair adds up with the corridors of the same file.
        corridors = flows['corridors']
        for pair, net in flows['net'].items():
            a, b = net['from'], net['to']
            forward = corridors.get(f'{a}→{b}', {}).get('latest', {}).get('mw', 0)
            back = corridors.get(f'{b}→{a}', {}).get('latest', {}).get('mw', 0)
            self.assertEqual(net['net_mw'], forward - back, pair)

    def test_a_corridor_that_is_no_longer_kept_leaves_the_net_too(self):
        self.entsoe(at('2026-11-16 20:50:00'), flows={('PT', 'ES'): 1000, ('ES', 'PT'): 200})
        self.entsoe(at('2026-11-17 00:05:00'), flows={('PT', 'ES'): 1500})      # over three hours later
        flows = read(FLOWS)
        self.assertNotIn('ES→PT', flows['corridors'])
        self.assertEqual(flows['net']['ES-PT'],
                         {'from': 'PT', 'to': 'ES', 'net_mw': 1500, 'data_time': iso('2026-11-16 23:00:00'),
                          'fetched_at': iso('2026-11-17 00:05:00')})

    def test_a_pair_with_neither_corridor_is_left_out_and_one_with_a_single_corridor_stays(self):
        # ENTSO-E has nothing for NO-SE; for ES-FR only one direction answered.
        self.entsoe(MORNING, flows={('PT', 'ES'): 1000, ('ES', 'PT'): 200, ('ES', 'FR'): 500})
        flows = read(FLOWS)
        self.assertEqual(list(flows['net']), ['ES-PT', 'ES-FR'])
        for missing in ('NO-SE', 'LT-SE', 'IT-ME', 'AL-MK', 'DE-FR'):
            self.assertNotIn(missing, flows['net'])
        self.assertEqual(flows['net']['ES-FR'],
                         {'from': 'ES', 'to': 'FR', 'net_mw': 500, 'data_time': NINE,
                          'fetched_at': MORNING.isoformat()})
        # No entry of the block is without the times of its data.
        for pair, net in flows['net'].items():
            self.assertIn('data_time', net, pair)
            self.assertIn('fetched_at', net, pair)

    def test_a_pair_comes_back_when_one_of_its_corridors_does(self):
        self.entsoe(MORNING, flows={('PT', 'ES'): 1000})
        self.assertEqual(list(read(FLOWS)['net']), ['ES-PT'])
        self.entsoe(LATER, flows={('PT', 'ES'): 1000, ('DE', 'FR'): 300})
        self.assertEqual(read(FLOWS)['net']['DE-FR']['net_mw'], 300)
        self.assertEqual(list(read(FLOWS)['net']), ['ES-PT', 'DE-FR'])      # in the order of the corridors

    def test_a_pair_is_as_old_as_the_older_of_its_two_corridors(self):
        self.entsoe(MORNING, flows={('PT', 'ES'): (1000, '2026-11-16 09:00'), ('ES', 'PT'): (200, '2026-11-16 06:00')})
        self.assertEqual(read(FLOWS)['net']['ES-PT']['data_time'], iso('2026-11-16 06:00:00'))


class TheUnitedKingdom(Feed):
    """GB comes from Elexon, through fetch_gb.py, after fetch_entsoe.py."""

    GB_MORNING = at('2026-11-16 10:03:00')
    GB_LATER = at('2026-11-16 10:18:00')

    def test_with_elexon_failing_keeps_todays_value_and_its_time(self):
        self.entsoe(MORNING, prices={'PT': 50, 'NO1': 40, 'NO2': 60}, generation={'PT': 4000})
        self.elexon(self.GB_MORNING)
        self.assertEqual(read(PRICES)['zones']['GB']['fetched_at'], self.GB_MORNING.isoformat())
        self.assertEqual(list(read(PRICES)['zones']), ['PT', 'NO', 'GB'])

        self.entsoe(LATER, prices={'PT': 55, 'NO1': 44, 'NO2': 66}, generation={'PT': 4400})
        _code, log = self.elexon(self.GB_LATER, answers=False)

        for path in (PRICES, GENERATION):
            doc = read(path)
            gb = doc['zones']['GB']
            self.assertEqual((gb['fetched_at'], gb['carried_over']), (self.GB_MORNING.isoformat(), True), path)
            self.assertEqual(gb['source'][:6], 'Elexon')
            self.assertEqual(list(doc['zones'])[-1], 'GB')                 # still last
            self.assertEqual(doc['updated'], LATER.isoformat())
        self.assertEqual(read(PRICES)['zones']['GB']['avg'], 250.0)
        self.assertIn(f'obtained at {self.GB_MORNING.isoformat()} (kept from an earlier run)', log)
        self.assertEqual(read(GENERATION)['zones']['GB']['data_time'], self.GB_DATA_TIME)

        status = read(STATUS)
        self.assertEqual((status['prices_zones'], status['prices_zones_fetched'],
                          status['prices_zones_carried_over']), (3, 2, 1))
        self.assertEqual((status['generation_zones'], status['generation_zones_fetched'],
                          status['generation_zones_carried_over']), (2, 1, 1))

    def test_with_elexon_answering_gets_the_new_data_and_no_mark(self):
        self.entsoe(MORNING, prices={'PT': 50}, generation={'PT': 4000})
        self.elexon(self.GB_MORNING)
        self.entsoe(LATER, prices={'PT': 55}, generation={'PT': 4400})
        self.assertIs(read(PRICES)['zones']['GB']['carried_over'], True)   # as fetch_entsoe.py left it
        self.assertEqual(read(STATUS)['prices_zones_carried_over'], 1)

        self.elexon(self.GB_LATER)

        for path in (PRICES, GENERATION):
            gb = read(path)['zones']['GB']
            self.assertEqual(gb['fetched_at'], self.GB_LATER.isoformat(), path)
            self.assertNotIn('carried_over', gb)
        status = read(STATUS)
        self.assertEqual((status['prices_zones'], status['prices_zones_fetched'],
                          status['prices_zones_carried_over']), (2, 2, 0))
        self.assertEqual((status['generation_zones'], status['generation_zones_fetched'],
                          status['generation_zones_carried_over']), (2, 2, 0))

    def test_across_midnight_keeps_the_mix_and_the_price_while_elexon_has_nothing_of_the_new_day(self):
        # 17 Nov 2026: 31 zones at 00:10, because Elexon has no half-hour of
        # the new day yet and yesterday's price was not allowed to stay.
        self.entsoe(at('2026-11-16 23:50:00'), prices={'PT': 50}, generation={'PT': 4000})
        self.elexon(at('2026-11-16 23:53:00'))
        self.entsoe(at('2026-11-17 00:07:00'), prices={'PT': 55}, generation={'PT': 4400})
        self.elexon(at('2026-11-17 00:10:00'), answers=False)

        prices = read(PRICES)
        self.assertEqual(list(prices['zones']), ['PT', 'GB'])
        gb = prices['zones']['GB']
        self.assertEqual((gb['fetched_at'], gb['carried_over'], gb['avg']), (iso('2026-11-16 23:53:00'), True, 250.0))
        self.assertEqual(prices['updated'], iso('2026-11-17 00:07:00'))
        gb = read(GENERATION)['zones']['GB']
        self.assertEqual((gb['fetched_at'], gb['carried_over']), (iso('2026-11-16 23:53:00'), True))
        status = read(STATUS)
        self.assertEqual((status['prices_zones'], status['prices_zones_fetched'],
                          status['prices_zones_carried_over']), (2, 1, 1))
        self.assertEqual((status['generation_zones'], status['generation_zones_fetched'],
                          status['generation_zones_carried_over']), (2, 1, 1))

    def test_the_price_of_the_day_before_gives_way_as_soon_as_elexon_answers(self):
        self.entsoe(at('2026-11-16 23:50:00'), prices={'PT': 50})
        self.elexon(at('2026-11-16 23:53:00'))
        self.entsoe(at('2026-11-17 00:07:00'), prices={'PT': 55})
        self.elexon(at('2026-11-17 00:10:00'), answers=False)
        self.entsoe(at('2026-11-17 00:22:00'), prices={'PT': 56})
        gb = read(PRICES)['zones']['GB']                                    # still kept, with its first time
        self.assertEqual((gb['fetched_at'], gb['carried_over']), (iso('2026-11-16 23:53:00'), True))

        self.elexon(at('2026-11-17 00:25:00'))                              # the first half-hour is out
        gb = read(PRICES)['zones']['GB']
        self.assertEqual(gb['fetched_at'], iso('2026-11-17 00:25:00'))
        self.assertNotIn('carried_over', gb)
        self.assertEqual(read(STATUS)['prices_zones_carried_over'], 0)

    def test_the_price_of_the_day_before_is_kept_for_an_hour_after_midnight_and_no_longer(self):
        self.entsoe(at('2026-11-16 23:50:00'), prices={'PT': 50})
        self.elexon(at('2026-11-16 23:53:00'))
        for run, kept in (('2026-11-17 00:07:00', True), ('2026-11-17 00:52:00', True),
                          ('2026-11-17 00:59:59', True), ('2026-11-17 01:00:00', False)):
            _code, log = self.entsoe(at(run), prices={'PT': 55})
            self.assertEqual('GB' in read(PRICES)['zones'], kept, run)
        self.assertIn('Left out, not of the day in course: GB', log)
        # And once it is out it does not come back by itself.
        self.entsoe(at('2026-11-17 01:07:00'), prices={'PT': 55})
        self.assertEqual(list(read(PRICES)['zones']), ['PT'])

    def test_only_the_price_of_the_day_that_has_just_ended_is_kept_after_midnight(self):
        # The feed stood still for a day: the United Kingdom's price is of two days ago.
        self.entsoe(at('2026-11-15 23:50:00'), prices={'PT': 50})
        self.elexon(at('2026-11-15 23:53:00'))
        self.entsoe(at('2026-11-17 00:07:00'), prices={'PT': 55})
        self.assertEqual(list(read(PRICES)['zones']), ['PT'])

    def test_the_hour_after_midnight_is_for_the_united_kingdom_only(self):
        # A price of ENTSO-E goes by its delivery day, whatever the hour: one
        # of the day before is out, also in the hour after midnight UTC.
        self.entsoe(at('2026-11-16 23:50:00'), prices={'PT': 50, 'FR': (70, '2026-11-16')})
        self.assertEqual(list(read(PRICES)['zones']), ['PT'])
        self.entsoe(at('2026-11-16 22:50:00'), prices={'PT': 50, 'FR': 70})          # FR of the 16th...
        self.elexon(at('2026-11-16 22:53:00'))
        self.entsoe(at('2026-11-17 00:07:00'), prices={'PT': 55})                     # ...is out on the 17th
        self.assertEqual(list(read(PRICES)['zones']), ['PT', 'GB'])

    def test_a_mix_obtained_three_hours_before_is_not_kept(self):
        self.entsoe(at('2026-11-16 10:00:00'), generation={'PT': 4000})
        self.elexon(at('2026-11-16 10:03:00'))
        self.entsoe(at('2026-11-16 13:03:00'), generation={'PT': 4400})
        self.elexon(at('2026-11-16 13:06:00'), answers=False)
        self.assertEqual(list(read(GENERATION)['zones']), ['PT'])

    def test_when_entsoe_gave_nothing_only_gb_is_new_and_the_file_time_does_not_move(self):
        self.entsoe(MORNING, prices={'PT': 50}, generation={'PT': 4000})
        self.elexon(self.GB_MORNING)
        self.entsoe(LATER)
        self.elexon(self.GB_LATER)
        doc = read(PRICES)
        self.assertEqual(doc['updated'], MORNING.isoformat())
        self.assertEqual(doc['zones']['PT']['fetched_at'], MORNING.isoformat())
        self.assertEqual(doc['zones']['GB']['fetched_at'], self.GB_LATER.isoformat())
        status = read(STATUS)
        self.assertEqual((status['prices_zones'], status['prices_zones_fetched'],
                          status['prices_zones_carried_over']), (2, 1, 1))

    def test_stays_out_of_the_archive_as_before(self):
        self.entsoe(MORNING, prices={'PT': 50}, generation={'PT': 4000})
        self.elexon(self.GB_MORNING)
        self.entsoe(LATER, prices={'PT': 55, 'FR': 70}, generation={'PT': 4400})
        published = read(PRICES)
        archived = read('data/archive/spot-prices-2026-11-16.json')
        self.assertIn('GB', published['zones'])
        self.assertNotIn('GB', archived['zones'])
        published['zones'].pop('GB')
        self.assertEqual(archived, published)                              # otherwise the same document

    def test_a_status_file_from_another_run_is_left_alone(self):
        self.entsoe(MORNING, prices={'PT': 50}, generation={'PT': 4000})
        before = read(STATUS)
        self.elexon(at('2026-11-16 12:00:00'))
        self.assertEqual(read(STATUS), before)


class TheArchive(Feed):

    def test_follows_what_is_published(self):
        self.entsoe(MORNING, prices={'PT': 50, 'FR': 70}, generation={'PT': 4000, 'FR': 50000},
                    flows={('PT', 'ES'): 1000, ('ES', 'PT'): 200})
        self.entsoe(LATER, prices={'PT': 55}, generation={'PT': 4400}, flows={('PT', 'ES'): 1500})
        for name, path in (('spot-prices', PRICES), ('generation-mix', GENERATION), ('cross-border-flows', FLOWS)):
            self.assertEqual(read(f'data/archive/{name}-2026-11-16.json'), read(path), name)
        self.assertIs(read('data/archive/spot-prices-2026-11-16.json')['zones']['FR']['carried_over'], True)


class TheFormat(Feed):
    """The site reads these files as they are: fields may only be added."""

    def test_only_gains_fields_and_keeps_the_order(self):
        self.entsoe(MORNING, prices={'XK': 90, 'PT': 50, 'DK1': 30, 'DK2': 34, 'ES': 60, 'NO1': 40, 'NO2': 60},
                    generation={'XK': 300, 'PT': 4000, 'ES': 30000, 'SE1': 1500, 'SE3': 7000},
                    flows={('ES', 'PT'): 200, ('PT', 'ES'): 1000})
        self.elexon(at('2026-11-16 10:03:00'))
        self.entsoe(LATER, prices={'ES': 61, 'NO1': 41, 'NO2': 61}, generation={'ES': 31000},
                    flows={('ES', 'PT'): 210})
        prices, gen, flows = read(PRICES), read(GENERATION), read(FLOWS)

        self.assertEqual(list(prices), ['updated', 'source', 'endpoint', 'zones'])
        self.assertEqual(list(gen), ['updated', 'source', 'zones', 'missing'])     # North Macedonia is not in it
        self.assertEqual(list(flows), ['updated', 'source', 'corridors', 'net'])
        # ZONES order, then the consolidated countries, then GB: as in a run where all answer.
        self.assertEqual(list(prices['zones']), ['PT', 'ES', 'XK', 'NO', 'DK', 'GB'])
        self.assertEqual(list(gen['zones']), ['PT', 'ES', 'XK', 'SE', 'GB'])
        self.assertEqual(list(flows['corridors']), ['PT→ES', 'ES→PT'])

        self.assertEqual(list(prices['zones']['ES']),
                         ['eic', 'prices', 'latest', 'avg', 'min', 'max', 'delivery_date', 'fetched_at'])
        self.assertEqual(list(prices['zones']['PT']),
                         ['eic', 'prices', 'latest', 'avg', 'min', 'max', 'delivery_date', 'fetched_at', 'carried_over'])
        self.assertEqual(list(prices['zones']['GB']),
                         ['eic', 'prices', 'latest', 'avg', 'min', 'max', 'source', 'currency',
                          'fetched_at', 'carried_over'])
        self.assertEqual(list(gen['zones']['ES']), ['mix', 'total_mw', 'renewable_pct', 'data_time', 'fetched_at'])
        self.assertEqual(list(gen['zones']['SE']),
                         ['mix', 'total_mw', 'renewable_pct', 'data_time', 'fetched_at', 'carried_over'])
        self.assertEqual(list(gen['zones']['GB']),
                         ['mix', 'total_mw', 'renewable_pct', 'source', 'data_time', 'fetched_at', 'carried_over'])
        self.assertEqual(list(flows['corridors']['ES→PT']),
                         ['from', 'to', 'latest', 'values', 'data_time', 'fetched_at'])
        self.assertEqual(list(flows['corridors']['PT→ES']),
                         ['from', 'to', 'latest', 'values', 'data_time', 'fetched_at', 'carried_over'])
        self.assertEqual(list(flows['net']['ES-PT']),
                         ['from', 'to', 'net_mw', 'data_time', 'fetched_at', 'carried_over'])

    def test_every_value_keeps_its_type(self):
        self.entsoe(MORNING, generation={'PT': 4000, 'NO1': 2000, 'NO2': 6000},
                    flows={('PT', 'ES'): 1000, ('ES', 'PT'): 200})
        gen, flows = read(GENERATION), read(FLOWS)
        for zone in gen['zones'].values():
            self.assertIsInstance(zone['mix'], dict)
            self.assertIsInstance(zone['total_mw'], float)
            self.assertIsInstance(zone['renewable_pct'], float)
            self.assertIsInstance(zone['data_time'], str)
        self.assertEqual(gen['zones']['PT']['mix'], {'Solar': 1000.0, 'Fossil Gas': 3000.0})
        for corridor in flows['corridors'].values():
            self.assertEqual(sorted(corridor['latest']), ['mw', 'time'])
            self.assertIsInstance(corridor['latest']['mw'], int)
            self.assertIsInstance(corridor['values'], list)
            self.assertEqual(corridor['values'][-1], corridor['latest'])    # as it always was
            self.assertEqual([sorted(v) for v in corridor['values']], [['mw', 'time']] * 10)   # 00:00 to 09:00
        self.assertEqual(flows['corridors']['PT→ES']['values'][0], {'time': '00:00', 'mw': 990})
        self.assertIsInstance(flows['net']['ES-PT']['net_mw'], int)

    def test_status_keeps_its_fields_and_gains_the_counts(self):
        self.entsoe(MORNING, prices={'PT': 50, 'FR': 70}, generation={'PT': 4000}, flows={('PT', 'ES'): 1000})
        self.entsoe(LATER, prices={'PT': 55}, generation={'PT': 4400}, flows={('PT', 'ES'): 1200})
        status = read(STATUS)
        self.assertEqual(list(status)[:6],
                         ['status', 'endpoint', 'time', 'prices_zones', 'generation_zones', 'flow_corridors'])
        self.assertEqual((status['prices_zones'], status['prices_zones_fetched'],
                          status['prices_zones_carried_over']), (2, 1, 1))
        self.assertEqual((status['flow_corridors'], status['flow_corridors_fetched'],
                          status['flow_corridors_carried_over']), (1, 1, 0))
        self.assertEqual(status['run_started'], LATER.isoformat())


class TheCopiesOfPortugalAndSpain(Feed):
    """ree-generation.json and ren-generation.json take the time of the zone
    they copy, not of the file they copy it from."""

    def test_take_the_time_of_a_kept_zone(self):
        self.entsoe(MORNING, generation={'PT': 4000, 'ES': 30000, 'FR': 50000})
        self.entsoe(LATER, generation={'FR': 51000})                       # PT and ES did not answer
        gen = read(GENERATION)
        self.assertEqual(gen['updated'], LATER.isoformat())

        spain = fetch_ree.from_generation_mix(gen)
        portugal = fetch_ren.from_generation_mix(gen)
        self.assertEqual(spain['updated'], MORNING.isoformat())
        self.assertEqual(portugal['updated'], MORNING.isoformat())
        self.assertEqual((spain['total_mw'], portugal['total_mw']), (30000, 4000))
        # ... and the time its data are for, which is not the later run's either.
        self.assertEqual((spain['data_time'], portugal['data_time']), (NINE, NINE))
        self.assertEqual(list(spain), ['updated', 'source', 'mix', 'total_mw', 'renewable_pct', 'data_time'])
        self.assertEqual(list(portugal), ['updated', 'source', 'mix', 'total_mw', 'renewable_pct', 'data_time'])

    def test_take_the_time_of_a_zone_of_this_run(self):
        self.entsoe(MORNING, generation={'PT': 4000, 'ES': 30000})
        self.entsoe(LATER, generation={'PT': 4400, 'ES': 31000})
        gen = read(GENERATION)
        self.assertEqual(fetch_ree.from_generation_mix(gen)['updated'], LATER.isoformat())
        self.assertEqual(fetch_ren.from_generation_mix(gen)['updated'], LATER.isoformat())

    def test_take_the_time_of_the_file_when_the_zone_has_none(self):
        gen = {'updated': iso('2026-11-15 22:07:02'), 'source': 'ENTSO-E Transparency Platform',
               'zones': {'PT': {'mix': {'Solar': 10.0}, 'total_mw': 10.0, 'renewable_pct': 100.0},
                         'ES': {'mix': {'Solar': 20.0}, 'total_mw': 20.0, 'renewable_pct': 100.0}}}
        self.assertEqual(fetch_ree.from_generation_mix(gen)['updated'], iso('2026-11-15 22:07:02'))
        self.assertEqual(fetch_ren.from_generation_mix(gen)['updated'], iso('2026-11-15 22:07:02'))
        self.assertNotIn('data_time', fetch_ree.from_generation_mix(gen))
        self.assertNotIn('data_time', fetch_ren.from_generation_mix(gen))

    def test_take_yesterdays_value_just_after_midnight(self):
        night = at('2026-11-17 00:59:00')
        self.entsoe(night, generation={'PT': (4000, '2026-11-16 23:00'), 'ES': (30000, '2026-11-16 22:00')})
        gen = read(GENERATION)
        spain, portugal = fetch_ree.from_generation_mix(gen), fetch_ren.from_generation_mix(gen)
        self.assertEqual((spain['updated'], spain['data_time']), (night.isoformat(), iso('2026-11-16 22:00:00')))
        self.assertEqual((portugal['updated'], portugal['data_time']),
                         (night.isoformat(), iso('2026-11-16 23:00:00')))

    def test_the_spanish_file_does_not_change_while_spain_is_being_kept(self):
        self.entsoe(MORNING, generation={'ES': 30000, 'FR': 50000})
        with contextlib.redirect_stdout(io.StringIO()):
            fetch_ree.main()
        before = fingerprint('data/ree-generation.json')
        self.assertEqual(read('data/ree-generation.json')['updated'], MORNING.isoformat())

        self.entsoe(LATER, generation={'FR': 51000})
        with contextlib.redirect_stdout(io.StringIO()):
            fetch_ree.main()
        self.assertEqual(fingerprint('data/ree-generation.json'), before)


if __name__ == '__main__':
    unittest.main()
