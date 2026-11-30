"""analysis_common.py - what the analyses of the Pro plan share (fetch_analysis.py and the analysis_*.py modules).

The analyses are made from the price history of open sources only (data/price-history/, see
fetch_price_history.py: SMARD and Energy-Charts, CC BY 4.0, for 15 zones; OMIE for PT and ES) and the
sources fetch_analysis.py adds (SMARD's actual generation in DE-LU, PVGIS's solar profiles), never from
ENTSO-E, whose day-ahead prices and generation may not go into anything paid. They are kept in the private
R2 bucket eupowerdata-pro, under analysis/, and read by the site through the routes of the Pro plan.

Every file of an analysis has the same frame, so that the site can read it and turn each table into a CSV
with no conversion:

    {"analysis": "battery", "zone": "DE-LU", "updated": "...", "first_day": "2015-01-05", "last_day": "...",
     "method": "...", "sources": [{"name", "license", "license_url", "attribution", "role"}],
     "tables": {"daily": {"fields": ["date", ...], "rows": [["2015-01-05", ...], ...]},
                "monthly": {...}, "yearly": {...}}}

A table is a list of rows with fixed fields, in order: `fields` names the columns, each row has one value
for each (null where there is none). Days are delivery days on the market's clock (Europe/Brussels, as
the price history); a moment or an hour of the day "in local time" is on the zone's own clock (ZONE_TZ:
Portugal is on Lisbon's, an hour behind the others). A day is computed at the resolution the price history
has for it (step_minutes 60 or 15), never a mix of the two: a daily row says its `step_minutes`, and a
monthly or yearly row how many of its days were by the hour and by the quarter-hour.
"""

import json
import os
from datetime import date, datetime, timedelta, timezone
from zoneinfo import ZoneInfo

from feed_common import iso, load_json, write_json

PRICE_DIR = 'data/price-history'
OUT_DIR = 'data/analysis'
UNIT = 'EUR/MWh'

ZONES = ['DE-LU', 'AT', 'BE', 'CH', 'CZ', 'DK1', 'DK2', 'FR', 'HU', 'IT-North', 'NL', 'NO2', 'PL', 'SE4', 'SI',
         'PT', 'ES']
ZONE_TZ = {
    'DE-LU': 'Europe/Berlin', 'AT': 'Europe/Vienna', 'BE': 'Europe/Brussels', 'CH': 'Europe/Zurich',
    'CZ': 'Europe/Prague', 'DK1': 'Europe/Copenhagen', 'DK2': 'Europe/Copenhagen', 'FR': 'Europe/Paris',
    'HU': 'Europe/Budapest', 'IT-North': 'Europe/Rome', 'NL': 'Europe/Amsterdam', 'NO2': 'Europe/Oslo',
    'PL': 'Europe/Warsaw', 'SE4': 'Europe/Stockholm', 'SI': 'Europe/Ljubljana', 'PT': 'Europe/Lisbon',
    'ES': 'Europe/Madrid',
}


def zone_tz(zone):
    return ZoneInfo(ZONE_TZ[zone])


# --- The price history ---

def price_days(zone, folder=PRICE_DIR):
    """[(date, block)] of a zone's whole price history, in order: block = {start, step_minutes, prices, source...}
    as fetch_price_history.py writes it (every interval of the day priced)."""
    path = os.path.join(folder, zone)
    if not os.path.isdir(path):
        return []
    days = {}
    for name in sorted(os.listdir(path)):
        if name.endswith('.json') and name[:-5].isdigit():
            days.update(((load_json(os.path.join(path, name)) or {}).get('days')) or {})
    return [(date.fromisoformat(d), block) for d, block in sorted(days.items()) if isinstance(block, dict)]


def intervals(block):
    """[(start in UTC, length, price)] of a day block."""
    start = datetime.fromisoformat(block['start']).astimezone(timezone.utc)
    step = timedelta(minutes=block['step_minutes'])
    return [(start + step * i, step, price) for i, price in enumerate(block['prices'])]


def local(moment, zone):
    """A moment on the zone's own clock."""
    return moment.astimezone(zone_tz(zone))


def hours(step):
    return step.total_seconds() / 3600


# --- The sources and the frame of a file ---

def price_source(zone, index=None):
    """The source of a zone's prices, as the price history's index gives it (each source's own licence when the
    index has nothing for the zone)."""
    index = index if index is not None else (load_json(os.path.join(PRICE_DIR, 'index.json')) or {})
    entry = (index.get('zones') or {}).get(zone) or {}
    if zone in ('PT', 'ES'):
        name = 'OMIE, day-ahead market'
    else:
        name = 'SMARD (Bundesnetzagentur), day-ahead prices' + (
            '; days SMARD lacked: Energy-Charts (Fraunhofer ISE), republishing SMARD'
            if 'energy-charts' in str(entry.get('attribution', '')) else '')
    omie = zone in ('PT', 'ES')
    return {'name': name, 'license': entry.get('license') or ('omie' if omie else 'cc-by-4.0'),
            'license_url': entry.get('license_url') or (
                'https://www.omie.es/en/legal-warning' if omie else 'https://creativecommons.org/licenses/by/4.0/'),
            'attribution': entry.get('attribution') or ('OMIE' if omie else 'Bundesnetzagentur | SMARD.de'),
            'role': 'day-ahead prices'}


def table(fields, rows):
    return {'fields': list(fields), 'rows': [list(row) for row in rows]}


def frame(analysis, zone, method, sources, tables, first_day, last_day, now):
    """The frame of an analysis file (see the docstring of this module)."""
    return {'analysis': analysis, 'zone': zone, 'updated': iso(now),
            'first_day': first_day.isoformat() if isinstance(first_day, date) else first_day,
            'last_day': last_day.isoformat() if isinstance(last_day, date) else last_day,
            'method': method, 'sources': sources, 'tables': tables}


def write_if_changed(path, doc):
    """Writes an analysis file unless only its `updated` would change; returns whether it was written."""
    before = load_json(path) or {}
    if {k: v for k, v in before.items() if k != 'updated'} == {k: v for k, v in doc.items() if k != 'updated'}:
        return False
    write_json(path, doc, separators=(',', ':'))
    return True


def rounded(value, digits=2):
    return None if value is None else round(value, digits)


def month_key(day):
    return day.strftime('%Y-%m')


def dumps(doc):
    return json.dumps(doc, separators=(',', ':'), ensure_ascii=False)
