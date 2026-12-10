"""energinet.py - Denmark's generation per production type from Energinet, when ENTSO-E has none.

ENTSO-E has not published the actual generation per production type
(16.1.B&C) of DK1 and DK2 since 4 Nov 2026, around 09:00 Brussels time, with
no notice. Energinet, Denmark's TSO, publishes it on its own Energi Data
Service. When ENTSO-E has no generation for one of the two zones in a run,
fetch_entsoe.py takes that zone from here; when ENTSO-E has it again, it goes
back to ENTSO-E by itself, as nothing here is asked for while it answers.

The dataset is "Generation per Production Type and Exchange"
(GenerationProdTypeExchange), the successor of ElectricityBalanceNonv, which
stopped on 6 Jan 2026. It is the one closest to real time that separates the
fuels: hourly, by price area, with about two hours of delay (at 14:45 UTC on
10 Dec 2026 it had up to the hour of 12:00). Each hour first comes as
"Initial" (SCADA), is replaced by "Preliminary" 8 to 10 days later and by
"Final" the next June; the API gives one version of each hour, the latest.
ElectricityProdex5MinRealtime is newer (5 minutes) but only splits wind,
solar and the rest by the size of the plant, with no fuel.

Energinet's categories, as the feed names them (PSR codes of ENTSO-E):

    OffshoreWindPower   Wind Offshore        B18
    OnshoreWindPower    Wind Onshore         B19
    SolarPower          Solar                B16
    HydroPower          Hydro Run-of-river   B11
    Biomass, Biogas     Biomass              B01   (added up, as ENTSO-E counts biogas)
    Waste               Waste                B17
    FossilGas           Fossil Gas           B04
    FossilOil           Fossil Oil           B06
    FossilHardCoal      Fossil Hard coal     B05

SolarPowerSelfCon (solar used where it is made, behind the meter) is left
out, as it is not in what ENTSO-E publishes for the other countries; and so
are the exchanges and the consumption. Energinet says its solar is wrongly
above zero at night now and then: it is published as it comes.

The licence: everything on Energi Data Service but a few price datasets is
under CC BY 4.0, commercial use included ("Data published on Energi Data
Service is subject to the conditions of Creative Commons CC-BY 4.0",
https://www.energidataservice.dk/terms-and-conditions). The zones taken from
here say so, with Energinet's attribution and what the feed changed.

Energinet asks for no more than one request per update of a dataset (once an
hour here); a run asks once, for both zones, and only while ENTSO-E has
nothing for one of them. Over its limit it answers HTTP 429: the zone then
counts as not obtained, and keeps what was published (carry_over.py).
"""

import json
import urllib.parse
from datetime import timedelta, timezone

from feed_common import http_get, parse_time

API = 'https://api.energidataservice.dk/dataset/GenerationProdTypeExchange'
DATASET = 'GenerationProdTypeExchange'
ZONES = ('DK1', 'DK2')
LICENSE = 'cc-by-4.0'
ATTRIBUTION = 'Source: Energinet (www.energidataservice.dk)'
SOURCE = ('Energinet, Energi Data Service: Generation per Production Type and Exchange '
          '(GenerationProdTypeExchange), licensed under CC BY 4.0')
CHANGES = ("Converted by EUPowerData: Energinet's hourly production types renamed to ENTSO-E's "
           "(Biomass and Biogas added up as Biomass, HydroPower as Hydro Run-of-river), "
           "solar used behind the meter left out, DK1 and DK2 added up for Denmark.")
STEP = timedelta(hours=1)

# Energinet's column -> ENTSO-E's production type (PSR code), as fetch_entsoe.PSR_MAP names it.
COLUMNS = {
    'OffshoreWindPower': 'B18',
    'OnshoreWindPower': 'B19',
    'SolarPower': 'B16',
    'HydroPower': 'B11',
    'Biomass': 'B01',
    'Biogas': 'B01',
    'Waste': 'B17',
    'FossilGas': 'B04',
    'FossilOil': 'B06',
    'FossilHardCoal': 'B05',
}


def request_url(start, end, zones=ZONES):
    """The address that asks for the hours from `start` to `end` (UTC) of some price areas."""
    params = {
        'start': start.astimezone(timezone.utc).strftime('%Y-%m-%dT%H:%M'),
        'end': end.astimezone(timezone.utc).strftime('%Y-%m-%dT%H:%M'),
        'filter': json.dumps({'PriceArea': list(zones)}, separators=(',', ':')),
        'sort': 'TimeUTC ASC',
        'timezone': 'UTC',
        'limit': '0',
    }
    return API + '?' + urllib.parse.urlencode(params)


def ask(start, end, get=http_get, zones=ZONES, timeout=30):
    """The records of the hours from `start` to `end`, or (None, why) when there are none."""
    response = get(request_url(start, end, zones), timeout=timeout, max_seconds=timeout + 15)
    if response.status != 200:
        return None, (f'HTTP {response.status}' if response.status else f'no answer ({response.error})')
    try:
        records = json.loads(response.body).get('records')
    except (ValueError, AttributeError):
        return None, 'not JSON'
    if not isinstance(records, list):
        return None, 'no records'
    return records, None


def series_of(records, zone):
    """The records of one price area as fetch_entsoe.read_series() gives an
    A75 answer: one series for each column, in periods of consecutive hours
    (an hour with no value ends a period, as a gap of a fixed curve)."""
    hours = {}
    for record in records:
        if not isinstance(record, dict) or record.get('PriceArea') != zone:
            continue
        at = parse_time(record.get('TimeUTC'))
        if at is None:
            continue
        hours[at.astimezone(timezone.utc)] = record
    series = []
    for column, psr in COLUMNS.items():
        values = {}
        for at, record in hours.items():
            value = record.get(column)
            if isinstance(value, (int, float)) and not isinstance(value, bool):
                values[at] = float(value)
        if not values:
            continue
        periods, run = [], []
        for at in sorted(values):
            if run and at - run[-1] != STEP:
                periods.append(run)
                run = []
            run.append(at)
        periods.append(run)
        series.append({
            'psr': psr, 'out': False, 'contract': None, 'sequence': None, 'currency': None, 'domain': None,
            'periods': [{'start': run[0], 'end': run[-1] + STEP, 'step': STEP, 'variable': False,
                         'points': [(i + 1, round(values[at], 3)) for i, at in enumerate(run)]}
                        for run in periods],
        })
    return series
