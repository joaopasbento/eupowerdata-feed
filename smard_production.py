#!/usr/bin/env python3
"""smard_production.py - SMARD's actual generation of Germany-Luxembourg (solar and wind), for the capture analysis.

The capture analysis (analysis_capture.py) weighs each interval's day-ahead price by what solar and wind
plants actually produced in it. ENTSO-E's generation may not go into anything paid, so the generation is
taken from SMARD (Bundesnetzagentur), whose "Market data visuals" are under CC BY 4.0, attributed
"Bundesnetzagentur | SMARD.de" (smard.de/en/datennutzung, checked on 30 Nov 2026; the reservation the page
makes is about the wholesale prices only, not about generation).

What is read. SMARD's "Realisierte Erzeugung" (actual generation), by the quarter-hour, from the same JSON
files its own site reads (SMARD_URL, as fetch_open_prices.py): an index of weekly files for each filter,
region and resolution, and the weekly files, each a list of [start in ms UTC, MWh or null] that starts on a
Monday at 00:00 Brussels time. The filters, from the configuration the site loads
(https://www.smard.de/app/chart_configuration/market_data_configuration.json, "Stromerzeugung" >
"Realisierte Erzeugung"; checked on 30 Nov 2026):

    solar           4068   Photovoltaik
    wind_onshore    4067   Wind Onshore
    wind_offshore   1225   Wind Offshore

The region. SMARD has these series for the country (DE), for Luxembourg (LU) and for the bidding zone
(DE-LU, which is DE + LU to the hundredth of a MWh). The zone's own series only begins later than the
country's (solar and onshore wind from the week of 26 Dec 2016, offshore from 1 Oct 2018, the day the zone
was split from Austria), and before that SMARD's Luxembourg has nothing but zeros. So each weekly file is
taken from region DE-LU when SMARD has that week for it, and from DE otherwise: the bidding zone wherever
SMARD has it, and the country, which is all of it that SMARD has, before. Luxembourg's share is a few
tenths of a percent of the solar and none of the offshore wind.

Units. SMARD gives the energy of each quarter-hour (MWh); the store has the mean power of each interval
(MW = MWh x 4), as the grid's generation is usually written. Only the shape matters to a capture price.

The store, data/production/DE-LU/<YEAR>.json (kept out of git and synced to the private bucket):

    {"zone": "DE-LU", "year": 2025, "unit": "MW", "source": ..., "license": "cc-by-4.0", "license_url": ...,
     "attribution": "Bundesnetzagentur | SMARD.de", "regions": ...,
     "days": {"2025-03-30": {"start": "2025-03-29T23:00:00+00:00", "step_minutes": 15,
                             "solar": [...], "wind_onshore": [...], "wind_offshore": [...]}},
     "incomplete": {"2025-11-29": "wind_offshore: 4 of 96 quarter-hours missing"}}

Days are delivery days on the market's clock (Europe/Brussels), as the price history: 92, 96 or 100
quarter-hours. A day is stored only whole (every quarter-hour of the three series); one SMARD has with a
gap goes into `incomplete` with why, and is asked again in later runs while it is less than RECHECK old (the
latest days fill in as the grid operators report them), never after: an old gap is SMARD's, and asking for
it in every run would cost a request a week for nothing.

update() asks only for the weeks of the days missing: the first run is the one-off backfill from FIRST_DAY
(about 620 weekly files for each of the three series), a daily run the last week or two.
"""

import os
import sys
import time
from datetime import date, datetime, timedelta, timezone

import carry_over
from feed_common import CC_BY, Budget, http_get, iso, load_json, write_json

FOLDER = 'data/production'
ZONE = 'DE-LU'
FIRST_DAY = date(2015, 1, 1)
SMARD_URL = 'https://www.smard.de/app/chart_data'
RESOLUTION = 'quarterhour'
STEP = timedelta(minutes=15)
SERIES = {'solar': 4068, 'wind_onshore': 4067, 'wind_offshore': 1225}
REGIONS = ('DE-LU', 'DE')          # in order of preference, for each weekly file
RECHECK = timedelta(days=14)       # how long a day SMARD has with a gap is asked again
PAUSE_S = 0.2                      # between requests to SMARD
UNIT = 'MW'
SOURCE = ('SMARD (Bundesnetzagentur), actual generation (Realisierte Erzeugung): photovoltaics (filter 4068), '
          'wind onshore (4067), wind offshore (1225), by the quarter-hour')
ATTRIBUTION = 'Bundesnetzagentur | SMARD.de'
LICENSE_URL = 'https://creativecommons.org/licenses/by/4.0/'
REGIONS_NOTE = ('each day from SMARD region DE-LU (the bidding zone) where SMARD has it whole, else from DE '
                '(Germany): solar and wind onshore until 30 Dec 2016, wind offshore until 30 Sep 2018')


class SourceDown(Exception):
    """SMARD did not give what was asked for."""


# --- Days and weeks ---

def week_stamp(day):
    """The stamp (ms UTC) of SMARD's weekly file that holds a delivery day: its Monday, 00:00 Brussels time."""
    monday = day - timedelta(days=day.weekday())
    return int(carry_over.day_bounds(monday)[0].timestamp() * 1000)


def last_day(now):
    """The last delivery day that may be whole in SMARD: yesterday on the market's clock."""
    return carry_over.delivery_day(now) - timedelta(days=1)


def days_between(first, last):
    out, day = [], first
    while day <= last:
        out.append(day)
        day += timedelta(days=1)
    return out


# --- Reading SMARD ---

def read_week(payload):
    """{start of a quarter-hour (UTC): MW} of a weekly file of SMARD (MWh a quarter-hour); null left out."""
    values = {}
    for point in (payload or {}).get('series') or []:
        if (isinstance(point, list) and len(point) == 2 and isinstance(point[0], int)
                and isinstance(point[1], (int, float)) and not isinstance(point[1], bool)):
            values[datetime.fromtimestamp(point[0] / 1000, timezone.utc)] = round(point[1] * 4, 2)
    return values


def whole(day, values):
    """The quarter-hours of a delivery day in {start: MW}, and how many of them are missing."""
    start, end = carry_over.day_bounds(day)
    row = [values.get(start + STEP * i) for i in range(int((end - start) / STEP))]
    return row, sum(1 for v in row if v is None)


def day_block(day, series_values):
    """(block, problem) of a delivery day from {series: [{start: MW}, ...]}, the weekly files of each series
    in the order of REGIONS (or a single {start: MW}): of each series, the first file that has the whole day.
    None and what is missing when a series has it whole in none."""
    start, _end = carry_over.day_bounds(day)
    block, missing = {'start': iso(start), 'step_minutes': 15}, []
    for name in SERIES:
        candidates = series_values.get(name) or [{}]
        if isinstance(candidates, dict):
            candidates = [candidates]
        rows = [whole(day, values) for values in candidates]
        row, gaps = next(((r, g) for r, g in rows if not g), min(rows, key=lambda rg: rg[1]))
        if gaps:
            missing.append(f'{name}: {gaps} of {len(row)} quarter-hours missing')
        block[name] = row
    return (None, '; '.join(missing)) if missing else (block, None)


class Smard:
    """The requests of one run: counts them, keeps to the pause and the budget."""

    def __init__(self, get, budget, pause):
        self.get, self.budget, self.pause, self.requests = get, budget, pause, 0

    def json(self, url):
        if self.budget.left() <= 1:
            raise SourceDown('out of time')
        if self.requests:
            time.sleep(self.pause)
        self.requests += 1
        response = self.get(url, timeout=min(30, max(1, self.budget.left())))
        if not response.ok:
            raise SourceDown(response.describe())
        try:
            return response.json()
        except ValueError:
            raise SourceDown('not JSON')

    def index(self, filter_id, region):
        payload = self.json(f'{SMARD_URL}/{filter_id}/{region}/index_{RESOLUTION}.json') or {}
        return {s for s in payload.get('timestamps') or [] if isinstance(s, int)}

    def week(self, filter_id, region, stamp):
        return read_week(self.json(f'{SMARD_URL}/{filter_id}/{region}/{filter_id}_{region}_{RESOLUTION}_{stamp}.json'))


# --- The store ---

def year_path(folder, year):
    return os.path.join(folder, ZONE, f'{year}.json')


def year_doc(year, days=None, incomplete=None):
    return {'zone': ZONE, 'year': year, 'unit': UNIT, 'source': SOURCE, 'license': CC_BY,
            'license_url': LICENSE_URL, 'attribution': ATTRIBUTION, 'regions': REGIONS_NOTE,
            'days': dict(sorted((days or {}).items())), 'incomplete': dict(sorted((incomplete or {}).items()))}


def load_years(folder):
    """{year: doc} of the store as it is."""
    docs, path = {}, os.path.join(folder, ZONE)
    if os.path.isdir(path):
        for name in sorted(os.listdir(path)):
            if name.endswith('.json') and name[:-5].isdigit():
                doc = load_json(os.path.join(path, name))
                if isinstance(doc, dict):
                    docs[int(name[:-5])] = doc
    return docs


def load(folder=FOLDER):
    """{date: block} of every whole day in the store, in order."""
    days = {}
    for doc in load_years(folder).values():
        days.update((doc.get('days')) or {})
    return {date.fromisoformat(d): block for d, block in sorted(days.items()) if isinstance(block, dict)}


def missing_days(docs, now):
    """The days from FIRST_DAY to yesterday the store lacks: not there, and not an old gap of SMARD's."""
    have, gaps = set(), {}
    for doc in docs.values():
        have.update(doc.get('days') or {})
        gaps.update(doc.get('incomplete') or {})
    today = carry_over.delivery_day(now)
    return [day for day in days_between(FIRST_DAY, last_day(now))
            if day.isoformat() not in have
            and not (day.isoformat() in gaps and today - day > RECHECK)]


# --- The run ---

def update(now, get=http_get, folder=FOLDER, budget=None, pause=PAUSE_S):
    """Fetch the days the store lacks, week by week, and write the years that changed.

    For each series, SMARD's index of region DE-LU says which weeks the zone's own series has (and, only when
    a week is not there or not whole, DE's index which the country has). Then, week by week in order, the
    three weekly files of that week, each from DE-LU or else DE; of a DE-LU file that lacks some of the
    week's days (the zone's first week of a series starts part-way through), also DE's, and each day is
    taken from the first file that has it whole. A year is written when the run moves past it and at the
    end, so a run cut short (by its budget, or interrupted) keeps what it had obtained.

    Returns {requests, seconds, added, incomplete, problems}."""
    budget = budget or Budget(float('inf'))
    started = time.monotonic()
    smard = Smard(get, budget, pause)
    docs = load_years(folder)
    wanted = missing_days(docs, now)
    summary = {'requests': 0, 'seconds': 0.0, 'added': 0, 'incomplete': [], 'problems': []}
    if not wanted:
        return summary

    weeks = {}
    for day in wanted:
        weeks.setdefault(week_stamp(day), []).append(day)

    # Which weeks each region has, for each series: DE-LU's index always, DE's only when it is needed.
    indexes = {}

    def has(name, region, stamp):
        if (name, region) not in indexes:
            indexes[(name, region)] = smard.index(SERIES[name], region)
        return stamp in indexes[(name, region)]

    try:
        for name in SERIES:
            has(name, REGIONS[0], 0)
    except SourceDown as e:
        summary['problems'].append(f'index: {e}')
        summary['requests'], summary['seconds'] = smard.requests, time.monotonic() - started
        return summary

    changed = set()

    def flush(years):
        for year in sorted(years):
            doc = docs.get(year) or {}
            write_json(year_path(folder, year), year_doc(year, doc.get('days'), doc.get('incomplete')),
                       separators=(',', ':'))
        years.clear()

    for stamp in sorted(weeks):
        week_days = weeks[stamp]
        if changed and min(changed) < week_days[0].year:
            flush(changed)
        # Each series from the first region that has the week, and from the next one too when the first lacks
        # some day of it (DE-LU's first week of a series starts part-way through).
        values, failed = {}, []
        for name, filter_id in SERIES.items():
            got = []
            for region in REGIONS:
                try:
                    if not has(name, region, stamp):
                        continue
                    got.append(smard.week(filter_id, region, stamp))
                except SourceDown as e:
                    failed.append(f'{name} ({region}): {e}')
                    break
                if all(not whole(day, got[-1])[1] for day in week_days):
                    break
            if got:
                values[name] = got
            elif not any(f.startswith(name + ' ') for f in failed):
                failed.append(f'{name}: no weekly file')
        if budget.left() <= 1:
            summary['problems'].append(f'out of time at the week of {week_days[0]}')
            break
        if failed:
            summary['problems'].append(f'week of {week_days[0]}: ' + '; '.join(failed))
            if not values:
                continue
        for day in week_days:
            block, problem = day_block(day, values)
            doc = docs.setdefault(day.year, year_doc(day.year))
            doc.setdefault('days', {})
            doc.setdefault('incomplete', {})
            if block:
                doc['days'][day.isoformat()] = block
                doc['incomplete'].pop(day.isoformat(), None)
                summary['added'] += 1
            else:
                if failed:
                    continue            # a file that did not answer is asked again next run, not a gap of SMARD's
                doc['incomplete'][day.isoformat()] = problem or 'not answered'
                summary['incomplete'].append(day.isoformat())
            changed.add(day.year)
    flush(changed)
    summary['requests'], summary['seconds'] = smard.requests, round(time.monotonic() - started, 1)
    return summary


def main():
    summary = update(datetime.now(timezone.utc))
    print(f"smard_production: {summary['added']} days added, {len(summary['incomplete'])} incomplete, "
          f"{summary['requests']} requests in {summary['seconds']}s")
    for problem in summary['problems'][:20]:
        print('  ' + problem)
    return 0


if __name__ == '__main__':
    sys.exit(main())
