#!/usr/bin/env python3
"""analysis_capture.py - solar and wind capture prices and capture rates, per month and per year.

A capture price is what a plant's output earned on the day-ahead market: the mean of the prices weighted by
the energy produced in each interval, sum(price x generation) / sum(generation). The capture rate is that
price over the time-weighted mean price of the same days: below 1 when the plants produce most when prices
are low, as solar does more and more. The analysis has three inputs besides the price history of open
sources (analysis_common.py), all of them allowed in something paid, none from ENTSO-E:

  - SMARD's actual generation of Germany-Luxembourg (smard_production.py, CC BY 4.0, "Bundesnetzagentur |
    SMARD.de"): solar, wind onshore and wind offshore, by the quarter-hour. It is the only open-licence
    generation the feed has, so DE-LU is the only zone with actual weights ('actual-smard') and the only one
    with wind.
  - PVGIS's standard solar profiles (data/pvgis-profiles.json, refreshed by refresh_pvgis()): for each zone,
    one representative point and a fixed PV system, the mean output by hour of the day (UTC) for each month,
    over 2014-2023. The solar capture of the other 16 zones is an estimate made with it ('pvgis-estimate'):
    it has each month's typical daily shape but not the day-to-day weather, so it misses the low prices of
    the sunniest days. PVGIS is free to reuse, also commercially, "as long as you clearly acknowledge the
    source" and do not suggest the Commission endorses the product (its usage conditions, checked on 30 Nov
    2026): hence PVGIS_ATTRIBUTION.
  - netztransparenz.de's monthly market value of solar ("MW Solar", data/marktwert-solar.json, refreshed by
    refresh_marktwert()): the official monthly solar value the German TSOs publish under the EEG, used only to
    validate the DE-LU solar capture made from SMARD.

Matching the resolutions. Each day is computed at its price history's resolution, never a mix: on a day of
quarter-hour prices (since 1 Oct 2025) each quarter-hour's price is weighted by that quarter-hour's
generation; on a day of hourly prices by the hour's mean generation (the mean of its four quarter-hours).
The PVGIS profile is hourly: on a quarter-hour day each quarter-hour gets the value of its hour (UTC).

Which days. The mean price is over all the price days of the month or year. A capture price is over the days
that have weights: in DE-LU the days SMARD has whole generation for (the last day or two, whose generation is
not out yet, are left out), elsewhere every day; its capture rate is over the mean price of the same days,
so that the two match.

The file has the frame of analysis_common.py, with the tables:

    monthly     MONTHLY_FIELDS: one row a month (YYYY-MM)
    yearly      YEARLY_FIELDS: the same, one row a year
    validation  VALIDATION_FIELDS, in DE-LU only: for each month with actual generation, the solar capture
                from SMARD; the MW Solar of netztransparenz.de (from 2023) and the deviation of the capture
                from it; and the PVGIS estimate for DE-LU on the same days, and its deviation from the
                actual capture (what the estimate of the other zones may be off by).

Run as a script: --refresh-pvgis fetches the PVGIS profiles again (17 requests, one a point);
--refresh-marktwert the MW Solar of netztransparenz.de (one request a year, from 2023).
"""

import json
import sys
import time
import urllib.error
import urllib.request
from datetime import date, datetime, timezone

import analysis_common as ac
from feed_common import CC_BY, SOURCE_TERMS, USER_AGENT, Response, http_get, iso, load_json, write_json

ANALYSIS = 'capture'
ACTUAL = 'actual-smard'
ESTIMATE = 'pvgis-estimate'
PRODUCTION_ZONE = 'DE-LU'

MONTHLY_FIELDS = ['month', 'days', 'days_hourly', 'days_quarter', 'mean_price', 'solar_capture_price',
                  'solar_capture_rate', 'solar_basis', 'wind_capture_price', 'wind_capture_rate']
YEARLY_FIELDS = ['year'] + MONTHLY_FIELDS[1:]
VALIDATION_FIELDS = ['month', 'solar_capture_actual', 'marktwert_solar', 'deviation', 'deviation_pct',
                     'solar_capture_pvgis', 'pvgis_deviation', 'pvgis_deviation_pct']

# --- Sources ---

SMARD_GENERATION_SOURCE = {
    'name': 'SMARD (Bundesnetzagentur), actual generation (Realisierte Erzeugung) of Germany-Luxembourg: '
            'photovoltaics, wind onshore, wind offshore',
    'license': CC_BY, 'license_url': 'https://creativecommons.org/licenses/by/4.0/',
    'attribution': 'Bundesnetzagentur | SMARD.de',
    'role': 'actual solar and wind generation: the weights of the capture prices'}

PVGIS_PATH = 'data/pvgis-profiles.json'
PVGIS_API = 'https://re.jrc.ec.europa.eu/api/v5_3/seriescalc'
PVGIS_TERMS_URL = ('https://joint-research-centre.ec.europa.eu/photovoltaic-geographical-information-system-pvgis/'
                   'general-information/usage-conditions-data-protection_en')
PVGIS_ATTRIBUTION = 'Data and calculations based on PVGIS – © European Union, Joint Research Centre'
PVGIS_LICENSE = 'pvgis'          # PVGIS's usage conditions: free use, commercial included, source acknowledged
PVGIS_YEARS = (2014, 2023)       # the last ten years PVGIS 5.3 has (SARAH3 radiation: 2005-2023)
PVGIS_SYSTEM = {'pvcalculation': 1, 'peakpower': 1, 'loss': 14, 'mountingplace': 'free',
                'pvtechchoice': 'crystSi', 'optimalangles': 1}
PVGIS_PAUSE_S = 2.0

# One point a zone, where its solar capacity is thickest (rounded to a tenth of a degree): the profile's shape
# depends mostly on latitude and longitude (the hour of sunrise and noon in UTC), so a point near the middle of
# the zone's PV, not its geographical centre, is what matters. For DE-LU it is used only for the validation.
PVGIS_POINTS = {
    'DE-LU': (50.3, 10.0, 'northern Bavaria near Schweinfurt: the middle of German PV, which leans south'),
    'AT': (48.1, 15.0, 'Lower Austria near Amstetten, between the PV of Upper and Lower Austria'),
    'BE': (51.0, 4.5, 'Flanders near Mechelen, where most Belgian PV is'),
    'CH': (47.2, 7.9, 'the Swiss Plateau near Sursee'),
    'CZ': (49.8, 15.5, 'central Bohemia near Čáslav'),
    'DK1': (56.0, 9.3, 'central Jutland near Silkeborg'),
    'DK2': (55.5, 11.8, 'Zealand near Ringsted'),
    'FR': (45.7, 2.5, 'Massif Central near Clermont-Ferrand: between the large PV of the south-west and '
                      'south-east and that of the north'),
    'HU': (47.2, 19.4, 'central Hungary near Cegléd'),
    'IT-North': (45.3, 10.0, 'the Po valley near Cremona'),
    'NL': (52.2, 5.5, 'central Netherlands near Amersfoort'),
    'NO2': (58.8, 7.0, 'southern Norway, between Stavanger and Kristiansand'),
    'PL': (51.8, 19.5, 'central Poland near Łódź'),
    'SE4': (55.9, 13.5, 'Skåne near Höör'),
    'SI': (46.1, 14.8, 'central Slovenia near Ljubljana'),
    'PT': (38.9, -8.2, 'the Tagus valley and northern Alentejo, where Portuguese utility PV is'),
    'ES': (38.8, -4.5, 'southern Castilla-La Mancha near Puertollano, between the PV of Extremadura, '
                       'Andalusia and La Mancha'),
}

MARKTWERT_PATH = 'data/marktwert-solar.json'
MARKTWERT_PAGE = ('https://www.netztransparenz.de/de-de/Erneuerbare-Energien-und-Umlagen/EEG/'
                  'Transparenzanforderungen/Marktprämie/Marktwertübersicht')
MARKTWERT_SERVICE = ('https://www.netztransparenz.de/DesktopModules/LotesCharts/Services/HighchartService.asmx/'
                     'GetMarketpremiumData')
MARKTWERT_TERMS_URL = 'https://www.netztransparenz.de/de-de/Impressum'
MARKTWERT_FIRST_YEAR = 2023
MARKTWERT_PAUSE_S = 2.0


def pvgis_source(doc, zone):
    role = ('validation: the solar capture of DE-LU estimated from a standard profile, against the actual one'
            if zone == PRODUCTION_ZONE else
            'standard solar profile (hourly, by month) of a representative point: the weights of the estimated '
            'solar capture price')
    return {'name': 'PVGIS 5.3 (European Commission, Joint Research Centre), hourly PV output of a fixed '
                    f'system, {PVGIS_YEARS[0]}-{PVGIS_YEARS[1]}',
            'license': (doc or {}).get('license', PVGIS_LICENSE),
            'license_url': (doc or {}).get('license_url', PVGIS_TERMS_URL),
            'attribution': (doc or {}).get('attribution', PVGIS_ATTRIBUTION), 'role': role}


def marktwert_source(doc):
    return {'name': 'netztransparenz.de (50Hertz, Amprion, TenneT, TransnetBW), Monatsmarktwerte: '
                    'monthly market value of solar (MW Solar)',
            'license': SOURCE_TERMS, 'license_url': (doc or {}).get('terms_url', MARKTWERT_TERMS_URL),
            'attribution': 'netztransparenz.de',
            'role': 'validation only: the published monthly market value of solar, compared with the solar '
                    'capture made from SMARD'}


# --- The weights of a day ---

def as_days(production):
    """{date: block} from production keyed by date or by its ISO text."""
    return {(date.fromisoformat(k) if isinstance(k, str) else k): v for k, v in (production or {}).items()}


def zone_profile(profile, zone):
    """The 12 x 24 table (month, hour UTC) of a zone from data/pvgis-profiles.json (the whole document or the
    zone's entry), or None."""
    if not isinstance(profile, dict):
        return None
    entry = (profile.get('zones') or {}).get(zone) if 'zones' in profile else profile
    table = (entry or {}).get('profile')
    if (isinstance(table, list) and len(table) == 12
            and all(isinstance(row, list) and len(row) == 24 for row in table)):
        return table
    return None


def actual_weights(block, gen, names):
    """The generation (MW) of each of a price day's intervals, summed over the series `names`, at the price
    day's resolution: the quarter-hours themselves on a quarter-hour day, each hour's mean of its four on an
    hourly day. None when the generation day does not line up with the price day."""
    if not gen or gen.get('step_minutes') != 15 or gen.get('start') is None:
        return None
    if (datetime.fromisoformat(gen['start']).astimezone(timezone.utc)
            != datetime.fromisoformat(block['start']).astimezone(timezone.utc)):
        return None
    series = [gen.get(name) for name in names]
    if any(not isinstance(s, list) for s in series) or len({len(s) for s in series}) != 1:
        return None
    quarters = [sum(values) for values in zip(*series)]
    per = block['step_minutes'] // 15
    if per < 1 or block['step_minutes'] % 15 or len(quarters) != per * len(block['prices']):
        return None
    return [sum(quarters[i * per:(i + 1) * per]) / per for i in range(len(block['prices']))]


def profile_weights(block, table, month):
    """The PVGIS profile's value for each of a price day's intervals: that of the interval's hour (UTC), in the
    profile of the delivery day's month. A quarter-hour gets the value of its hour."""
    return [table[month - 1][start.hour] for start, _step, _price in ac.intervals(block)]


# --- Sums ---

class Sums:
    """The running sums of a month or a year."""

    def __init__(self):
        self.days = self.hourly = self.quarter = 0
        self.price_h = self.hours = 0.0
        self.capture = {}            # name -> [sum p*e, sum e, sum p*h of the same days, sum h of the same days]
        self.basis = set()

    def add_day(self, block):
        self.days += 1
        if block['step_minutes'] == 60:
            self.hourly += 1
        else:
            self.quarter += 1
        for _start, step, price in ac.intervals(block):
            h = ac.hours(step)
            self.price_h += price * h
            self.hours += h

    def add_weights(self, name, block, weights):
        h = block['step_minutes'] / 60
        sums = self.capture.setdefault(name, [0.0, 0.0, 0.0, 0.0])
        for price, weight in zip(block['prices'], weights):
            sums[0] += price * weight * h
            sums[1] += weight * h
            sums[2] += price * h
            sums[3] += h

    def mean(self):
        return self.price_h / self.hours if self.hours else None

    def capture_price(self, name):
        sums = self.capture.get(name)
        return sums[0] / sums[1] if sums and sums[1] > 0 else None

    def capture_rate(self, name):
        sums, price = self.capture.get(name), self.capture_price(name)
        if price is None or not sums[3]:
            return None
        mean = sums[2] / sums[3]
        return price / mean if mean > 0 else None


def pct(part, whole):
    return None if part is None or not whole else part / whole * 100


def diff(a, b):
    return None if a is None or b is None else a - b


# --- The analysis ---

def build(zone, days, now, sources, previous=None, production=None, profile=None, marktwert=None):
    """The capture analysis of a zone, as a frame of analysis_common.

    zone        a zone of analysis_common.ZONES
    days        [(date, block)] of its price history (analysis_common.price_days)
    now         the time of the run (the frame's `updated`)
    sources     the sources of the prices (analysis_common.price_source); the inputs used here are added to
                a copy of the list, the list given is left as it is
    previous    not used: the analysis is quick enough to be made whole in every run (kept for the common
                signature of the analyses)
    production  {date or 'YYYY-MM-DD': block} of smard_production.load(): used in DE-LU only
    profile     data/pvgis-profiles.json as loaded (or the zone's entry)
    marktwert   data/marktwert-solar.json as loaded: used in DE-LU only, for the validation table
    """
    days = [(d, b) for d, b in days if isinstance(b, dict) and b.get('prices')]
    gen = as_days(production) if zone == PRODUCTION_ZONE and production else {}
    table = zone_profile(profile, zone)
    actual = bool(gen)
    monthly, yearly = {}, {}
    pvgis_on_actual = {}             # month -> Sums of the PVGIS estimate on the days with actual generation

    for day, block in days:
        month, year = ac.month_key(day), day.year
        for sums in (monthly.setdefault(month, Sums()), yearly.setdefault(year, Sums())):
            sums.add_day(block)
        if actual:
            solar = actual_weights(block, gen.get(day), ('solar',))
            wind = actual_weights(block, gen.get(day), ('wind_onshore', 'wind_offshore'))
            for sums in (monthly[month], yearly[year]):
                if solar is not None:
                    sums.add_weights('solar', block, solar)
                    sums.basis.add(ACTUAL)
                if wind is not None:
                    sums.add_weights('wind', block, wind)
            if solar is not None and table is not None:
                pvgis_on_actual.setdefault(month, Sums()).add_weights(
                    'solar', block, profile_weights(block, table, day.month))
        elif table is not None:
            weights = profile_weights(block, table, day.month)
            for sums in (monthly[month], yearly[year]):
                sums.add_weights('solar', block, weights)
                sums.basis.add(ESTIMATE)

    def row(key, sums):
        return [key, sums.days, sums.hourly, sums.quarter, ac.rounded(sums.mean()),
                ac.rounded(sums.capture_price('solar')), ac.rounded(sums.capture_rate('solar'), 4),
                next(iter(sums.basis)) if sums.capture_price('solar') is not None else None,
                ac.rounded(sums.capture_price('wind')), ac.rounded(sums.capture_rate('wind'), 4)]

    tables = {'monthly': ac.table(MONTHLY_FIELDS, [row(k, s) for k, s in sorted(monthly.items())]),
              'yearly': ac.table(YEARLY_FIELDS, [row(k, s) for k, s in sorted(yearly.items())])}

    out_sources = list(sources)
    if actual:
        out_sources.append(dict(SMARD_GENERATION_SOURCE))
    if table is not None:
        out_sources.append(pvgis_source(profile, zone))

    if zone == PRODUCTION_ZONE and actual:
        values = marktwert_months(marktwert)
        rows = []
        for month, sums in sorted(monthly.items()):
            captured = sums.capture_price('solar')
            if captured is None:
                continue
            published = values.get(month)
            estimate = pvgis_on_actual[month].capture_price('solar') if month in pvgis_on_actual else None
            deviation, pvgis_deviation = diff(captured, published), diff(estimate, captured)
            rows.append([month, ac.rounded(captured), ac.rounded(published), ac.rounded(deviation),
                         ac.rounded(pct(deviation, published)), ac.rounded(estimate), ac.rounded(pvgis_deviation),
                         ac.rounded(pct(pvgis_deviation, captured))])
        if values:
            tables['validation'] = ac.table(VALIDATION_FIELDS, rows)
            out_sources.append(marktwert_source(marktwert))
        else:                            # no Marktwert Solar (not published: see fetch_analysis.py): no empty columns
            keep = [i for i, name in enumerate(VALIDATION_FIELDS)
                    if name not in ('marktwert_solar', 'deviation', 'deviation_pct')]
            tables['validation'] = ac.table([VALIDATION_FIELDS[i] for i in keep],
                                            [[r[i] for i in keep] for r in rows])

    method = METHOD_ACTUAL if actual else (METHOD_ESTIMATE if table is not None else METHOD_PRICES)
    return ac.frame(ANALYSIS, zone, method, out_sources, tables,
                    days[0][0] if days else None, days[-1][0] if days else None, now)


METHOD_ACTUAL = (
    'Capture price = sum(price x generation x duration) / sum(generation x duration) over the days with '
    'generation; capture rate = capture price / time-weighted mean price of the same days. Solar and wind '
    '(onshore + offshore) weighted by SMARD\'s actual generation of Germany-Luxembourg (solar_basis '
    '"actual-smard"), at each day\'s price resolution: quarter-hours on quarter-hour days, hourly means of the '
    'quarter-hours on hourly days. mean_price is over all the price days. Validation: the solar capture against '
    'netztransparenz.de\'s monthly MW Solar (EUR/MWh = ct/kWh x 10; deviation = capture - MW Solar) and against '
    'the PVGIS-profile estimate for the same days (pvgis_deviation = estimate - actual).')
METHOD_ESTIMATE = (
    'Capture price = sum(price x weight x duration) / sum(weight x duration); capture rate = capture price / '
    'time-weighted mean price. Solar only, estimated (solar_basis "pvgis-estimate"): the weights are PVGIS\'s '
    'mean output of a fixed PV system at a representative point of the zone, by hour of the day (UTC) for each '
    'month, over 2014-2023, the same shape for every day of a month; on quarter-hour days each quarter-hour gets '
    'its hour\'s value. It has no day-to-day weather, so it tends to overstate the capture rate where solar '
    'pushes prices down on sunny days (see the validation table of DE-LU). No wind: no open-licence generation.')
METHOD_PRICES = 'Mean price only: no generation and no solar profile for this zone.'


# --- netztransparenz.de: the monthly MW Solar ---

def marktwert_months(doc):
    """{'YYYY-MM': EUR/MWh} of data/marktwert-solar.json (published in ct/kWh)."""
    out = {}
    for month, value in ((doc or {}).get('months') or {}).items():
        if isinstance(value, (int, float)) and not isinstance(value, bool):
            out[month] = value * 10
    return out


def http_post(url, body, timeout=30):
    """POST a JSON body, as the site's own page does; never raises (a Response like feed_common.http_get's)."""
    request = urllib.request.Request(url, data=body.encode('utf-8'), method='POST', headers={
        'User-Agent': USER_AGENT, 'Accept': 'application/json', 'Content-Type': 'application/json; charset=utf-8'})
    try:
        with urllib.request.urlopen(request, timeout=timeout) as r:
            return Response(r.status, {k.lower(): v for k, v in r.headers.items()}, r.read())
    except urllib.error.HTTPError as e:
        return Response(e.code, {}, b'', error=str(e.reason))
    except (urllib.error.URLError, OSError) as e:
        return Response(error=str(getattr(e, 'reason', e)))


def read_marktwert(payload):
    """({'YYYY-MM': MW Solar in ct/kWh}, last updated) of an answer of netztransparenz.de's chart service: its
    `d` is a JSON text whose `chartData` is a CSV (Monat;Spotmarktpreis;MW Wind an Land;MW Wind auf See;MW
    Solar;MW), the month as ms UTC of its first day, an empty cell for a month not yet published."""
    inner = json.loads(payload['d']) if isinstance(payload.get('d'), str) else (payload.get('d') or {})
    lines = [line.split(';') for line in (inner.get('chartData') or '').splitlines() if line.strip()]
    if not lines or 'MW Solar' not in lines[0]:
        return {}, inner.get('LastUpdated')
    col = lines[0].index('MW Solar')
    out = {}
    for cells in lines[1:]:
        try:
            month = datetime.fromtimestamp(int(cells[0]) / 1000, timezone.utc)
            value = float(cells[col])
        except (ValueError, IndexError):
            continue
        out[month.strftime('%Y-%m')] = value
    return out, inner.get('LastUpdated')


def refresh_marktwert(path=MARKTWERT_PATH, post=http_post, now=None, first_year=MARKTWERT_FIRST_YEAR,
                      pause=MARKTWERT_PAUSE_S):
    """Fetch the monthly MW Solar from `first_year` to this year and write `path`. Returns the months, or None
    when a year did not answer (the file is then left as it was)."""
    now = now or datetime.now(timezone.utc)
    months, updated = {}, None
    for i, year in enumerate(range(first_year, now.year + 1)):
        if i:
            time.sleep(pause)
        body = ("{'dateFrom': '%d-01-01T00:00:00', 'asImage': false, 'diagramType': 'line', 'highChartType': '2', "
                "'columnColors': null, 'template': '', 'title': 'Monatsmarktwerte', 'timezone': 'ME(S)Z'}" % year)
        response = post(MARKTWERT_SERVICE, body)
        if not response.ok:
            print(f'  netztransparenz.de {year}: {response.describe()}', flush=True)
            return None
        try:
            values, updated = read_marktwert(response.json())
        except (ValueError, KeyError, TypeError):
            print(f'  netztransparenz.de {year}: not the expected answer', flush=True)
            return None
        months.update({m: v for m, v in values.items() if m.startswith(str(year))})
    write_json(path, {
        'source': 'netztransparenz.de (50Hertz, Amprion, TenneT, TransnetBW), Marktwertübersicht: '
                  'Monatsmarktwerte, MW Solar',
        'page': MARKTWERT_PAGE, 'service': MARKTWERT_SERVICE, 'unit': 'ct/kWh',
        'fetched': iso(now), 'source_last_updated': updated,
        'terms': ('Impressum, "Nutzung der Internetseiten": content protected by copyright; reproduction needs '
                  'the prior written consent of the German TSOs by e-mail, unless permitted by law'),
        'terms_url': MARKTWERT_TERMS_URL,
        'use': 'validation only: the solar capture of DE-LU from SMARD is compared with it',
        'months': dict(sorted(months.items()))}, indent=1)
    return months


# --- PVGIS: the standard solar profiles ---

def pvgis_url(lat, lon):
    params = {'lat': lat, 'lon': lon, **PVGIS_SYSTEM, 'startyear': PVGIS_YEARS[0], 'endyear': PVGIS_YEARS[1],
              'outputformat': 'json'}
    return PVGIS_API + '?' + '&'.join(f'{k}={v}' for k, v in params.items())


def read_pvgis(payload):
    """(profile, mounting) of an answer of PVGIS's seriescalc: profile[month - 1][hour] = the mean output in kW
    per kWp (the capacity factor) in the hour from hour:00 to hour:59 UTC, over every day of that month in the
    years asked for.

    PVGIS writes each row as 'YYYYMMDD:HHMM' in UTC, and its values are those of that instant, HH:10 for
    SARAH's radiation (the sun height it gives with each row is the sun's at HH:10, not at HH:30). So the
    mean of each hour is taken from the line through the instants: the hour HH:00-HH:59 runs from 10 minutes
    before the instant HH:10 to 50 minutes after it, which gives 1/72 of the instant before, 46/72 of its
    own and 25/72 of the one after. That is done on the month's mean of each instant (it is linear), with the
    hours around midnight, at night, taken as neighbours of each other."""
    sums = [[0.0] * 24 for _ in range(12)]
    counts = [[0] * 24 for _ in range(12)]
    peak = (((payload.get('inputs') or {}).get('pv_module') or {}).get('peak_power')) or 1
    for row in (payload.get('outputs') or {}).get('hourly') or []:
        stamp, power = row.get('time'), row.get('P')
        if not isinstance(stamp, str) or len(stamp) < 11 or not isinstance(power, (int, float)):
            continue
        month, hour = int(stamp[4:6]), int(stamp[9:11])
        sums[month - 1][hour] += power / 1000 / peak
        counts[month - 1][hour] += 1
    if not all(all(row) for row in counts):
        return None, None
    instants = [[s / c for s, c in zip(srow, crow)] for srow, crow in zip(sums, counts)]
    profile = [[round(max(0.0, (row[h - 1] + 46 * row[h] + 25 * row[(h + 1) % 24]) / 72), 4) for h in range(24)]
               for row in instants]
    fixed = ((payload.get('inputs') or {}).get('mounting_system') or {}).get('fixed') or {}
    mounting = {'type': fixed.get('type'), 'slope': (fixed.get('slope') or {}).get('value'),
                'azimuth': (fixed.get('azimuth') or {}).get('value')}
    return profile, mounting


def refresh_pvgis(path=PVGIS_PATH, get=http_get, now=None, pause=PVGIS_PAUSE_S, zones=None):
    """Fetch the profile of each zone's point from PVGIS and write `path`. A zone PVGIS does not answer for
    keeps the profile it had. Returns the zones fetched."""
    now = now or datetime.now(timezone.utc)
    before = load_json(path) or {}
    entries, fetched = dict(before.get('zones') or {}), []
    for i, zone in enumerate(zones or PVGIS_POINTS):
        lat, lon, place = PVGIS_POINTS[zone]
        if i:
            time.sleep(pause)
        response = get(pvgis_url(lat, lon), timeout=120, max_seconds=300)
        try:
            payload = response.json() if response.ok else None
        except ValueError:
            payload = None
        profile, mounting = read_pvgis(payload) if payload else (None, None)
        if profile is None:
            print(f'  PVGIS {zone}: {response.describe()}', flush=True)
            continue
        location = (payload.get('inputs') or {}).get('location') or {}
        entries[zone] = {'lat': lat, 'lon': lon, 'elevation': location.get('elevation'), 'place': place,
                         'mounting': mounting, 'fetched': iso(now), 'profile': profile}
        fetched.append(zone)
        print(f'  PVGIS {zone}: {response.describe()}, annual yield '
              f'{sum(sum(r) * n for r, n in zip(profile, MONTH_DAYS)):.0f} kWh/kWp', flush=True)
    write_json(path, {
        'source': 'PVGIS 5.3, seriescalc (European Commission, Joint Research Centre): hourly PV output, '
                  'SARAH3 radiation and ERA5 temperature',
        'api': PVGIS_API, 'license': PVGIS_LICENSE, 'license_url': PVGIS_TERMS_URL,
        'attribution': PVGIS_ATTRIBUTION,
        'terms': 'PVGIS usage conditions: free, no restrictions on use, commercial use allowed if the source is '
                 'clearly acknowledged and no endorsement by the European Commission is suggested',
        'years': list(PVGIS_YEARS),
        'system': {'peak_power_kw': 1, 'technology': 'crystalline silicon', 'system_loss_pct': 14,
                   'mounting': 'fixed, free-standing, slope and azimuth optimised by PVGIS for each point'},
        'profile': 'profile[month - 1][hour] = mean output in kW per kWp (capacity factor) from hour:00 to '
                   'hour:59 UTC over every day of that month in the years, from the line through PVGIS\'s '
                   'instants (HH:10 UTC)',
        'time': 'UTC', 'updated': iso(now),
        'zones': {z: entries[z] for z in PVGIS_POINTS if z in entries}}, indent=1)
    return fetched


MONTH_DAYS = [31, 28.25, 31, 30, 31, 30, 31, 31, 30, 31, 30, 31]


def main(argv):
    if '--refresh-pvgis' in argv:
        print('PVGIS: fetched', refresh_pvgis())
    if '--refresh-marktwert' in argv:
        months = refresh_marktwert()
        print('netztransparenz.de MW Solar:', 'failed' if months is None else f'{len(months)} months')
    if not {'--refresh-pvgis', '--refresh-marktwert'} & set(argv):
        print(__doc__.split('\n\n')[0])
        print('usage: analysis_capture.py [--refresh-pvgis] [--refresh-marktwert]')
    return 0


if __name__ == '__main__':
    sys.exit(main(sys.argv[1:]))
