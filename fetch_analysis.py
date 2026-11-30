#!/usr/bin/env python3
"""fetch_analysis.py - the analyses of the Pro plan, once a day, after the price history is brought up to date.

From the price history of open sources only (data/price-history/, see fetch_price_history.py) and the
sources this step adds (SMARD's actual generation in DE-LU, smard_production.py; PVGIS's solar profiles,
data/pvgis-profiles.json), never ENTSO-E's, it writes one file per analysis and zone, a summary and an index,
in data/analysis/, which price-history.yml keeps in the private R2 bucket eupowerdata-pro under analysis/
(r2_sync.sh), for the site to read through the routes of the Pro plan:

    analysis/index.json                     what there is: analyses, zones, files, fields, last day
    analysis/battery/<ZONE>.json            the battery: spread and theoretical revenue of 1, 2, 4 h
    analysis/battery/summary.json           the ranking of the zones: last 12 months, current year
    analysis/negative_prices/<ZONE>.json    negative and zero hours, longest runs, hour × month matrix
    analysis/capture/<ZONE>.json            mean price, capture price and rate of solar (and wind)
    analysis/week/<ZONE>.json               the last complete week, against the one before and last year's

Every file has the frame of analysis_common.py: source, licence, attribution, method and date of the
last update, and tables of rows with fixed fields (for CSV).

netztransparenz.de's monthly market value of solar ("Marktwert Solar") is not used in the files: the
site's legal notice asks for written consent to reproduce its contents (30 Nov 2026), so the check of the
solar capture price in DE-LU against it stays out of what is published until that consent is had
(analysis_capture.build(..., marktwert=...) puts it back; data/marktwert-solar.json is kept out of git). Each analysis is in its own module
(analysis_battery.py, analysis_negative.py, analysis_capture.py, analysis_week.py). A file is only
written when what it holds changes.

    python fetch_analysis.py            the daily step (price-history.yml)
"""

import os
import sys
import time
from datetime import datetime, timezone

import analysis_battery
import analysis_capture
import analysis_negative
import analysis_week
import smard_production
from analysis_common import OUT_DIR, PRICE_DIR, ZONES, price_days, price_source, write_if_changed
from feed_common import Budget, http_get, iso, load_json

ANALYSES = (analysis_battery, analysis_negative, analysis_capture, analysis_week)
PROFILES_PATH = 'data/pvgis-profiles.json'
R2_PREFIX = 'analysis/'
PRODUCTION_BUDGET_S = float(os.environ.get('SMARD_PRODUCTION_BUDGET_SECONDS', '1200'))


def file_key(analysis, zone):
    return f'{analysis}/{zone}.json'


def capture_inputs(zone, production, profiles):
    """The extra inputs of the capture price for a zone (no Marktwert Solar: see the docstring)."""
    profile = ((profiles or {}).get('zones') or {}).get(zone)
    return {'production': production if zone == 'DE-LU' else None, 'profile': profile, 'marktwert': None}


def index_doc(docs, now):
    """analysis/index.json: for each analysis, its tables and their fields, and each zone's file with its first
    and last day, its method (capture's differs: actual generation in DE-LU, PVGIS estimate elsewhere), its tables
    and its sources; the files' keys are relative to analysis/."""
    analyses = {}
    for name, by_zone in docs.items():
        tables = {}                      # every table any zone has (the validation of capture: DE-LU only)
        for doc in by_zone.values():
            for t, tab in (doc.get('tables') or {}).items():
                tables.setdefault(t, tab.get('fields'))
        analyses[name] = {
            'tables': tables,
            'zones': {zone: {'file': file_key(name, zone), 'first_day': doc.get('first_day'),
                             'last_day': doc.get('last_day'), 'method': doc.get('method'),
                             'tables': sorted(doc.get('tables') or {}),
                             'sources': [s.get('name') for s in doc.get('sources') or []]}
                      for zone, doc in sorted(by_zone.items())},
        }
    return {'updated': iso(now), 'prefix': R2_PREFIX, 'analyses': analyses}


def main(now=None, folder=OUT_DIR, price_folder=PRICE_DIR, get=http_get, update_production=True):
    now = now or datetime.now(timezone.utc)
    started = time.monotonic()
    history_index = load_json(os.path.join(price_folder, 'index.json')) or {}
    if update_production:
        try:
            done = smard_production.update(now, get, budget=Budget(PRODUCTION_BUDGET_S))
            print(f'  SMARD generation: {done}')
        except Exception as e:  # noqa: BLE001 - the analyses go on with the generation kept
            print(f'::warning::SMARD generation not brought up to date: {type(e).__name__}: {e}')
    production = smard_production.load()
    profiles = load_json(PROFILES_PATH)

    docs, written = {}, 0
    for zone in ZONES:
        days = price_days(zone, price_folder)
        if not days:
            print(f'  {zone}: no price history here - no analysis')
            continue
        zone_started = time.monotonic()
        for module in ANALYSES:
            path = os.path.join(folder, file_key(module.ANALYSIS, zone))
            extra = capture_inputs(zone, production, profiles) if module is analysis_capture else {}
            doc = module.build(zone, days, now, [price_source(zone, history_index)], previous=load_json(path), **extra)
            written += write_if_changed(path, doc)
            docs.setdefault(module.ANALYSIS, {})[zone] = doc
        print(f'  {zone}: {len(days)} days, {time.monotonic() - zone_started:.1f}s')

    if not docs:
        print('::error::no price history to analyse (data/price-history/ is empty: was it got from R2?)')
        return 1
    if analysis_battery.ANALYSIS in docs:
        written += write_if_changed(os.path.join(folder, analysis_battery.ANALYSIS, 'summary.json'),
                                    analysis_battery.summary(docs[analysis_battery.ANALYSIS], now))
    index = index_doc(docs, now)
    written += write_if_changed(os.path.join(folder, 'index.json'), index)
    print(f'Analyses: {sum(len(z) for z in docs.values())} files of {len(docs)} analyses, {written} written, '
          f'in {time.monotonic() - started:.0f}s')
    return 0


if __name__ == '__main__':
    sys.exit(main())
