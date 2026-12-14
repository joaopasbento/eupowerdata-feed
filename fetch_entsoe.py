"""
EU Power Data — ENTSO-E data fetcher
Runs via GitHub Actions every 15 minutes.
Outputs JSON files consumed by eupowerdata.com

One run makes about 170 requests (36 price zones, 36 generation zones, 100 flow
links, plus OMIP). They are sent in parallel, under a total time budget,
and each file is written as soon as its dataset is done — see "Run limits".

Prices are those of the delivery day in course on the market's clock (Central
European Time), one value for each hour of that day — see "The prices of the
day". Generation and flows are asked for the last 24 hours, and each zone and
corridor shows the last value ENTSO-E has published for it, with the time that
value is for (data_time): just after midnight most countries have nothing for
the new day yet, and a request "since midnight" came back empty for them — see
"The last value".

A zone or a corridor that does not answer in a run keeps what was published
for it before, with the time it was obtained (fetched_at) and a mark
(carried_over): a price while it is of the delivery day in course, generation
and flows if they were obtained less than three hours before, and never with
the time of the run that kept it — see carry_over.py and publish().
"""

import os
import re
import sys
import json
import queue
import tempfile
import threading
import time
import http.client
import urllib.error
import urllib.request
import urllib.parse
import ssl
from datetime import datetime, timedelta, timezone
from decimal import Decimal, ROUND_HALF_UP
from xml.etree import ElementTree as ET

import carry_over
from carry_over import CARRIED_OVER, DATA_TIME, DELIVERY_DATE, FETCHED_AT, MARKET_TZ
from feed_common import load_json

API_KEY = os.environ.get('ENTSOE_API_KEY', '')
BASE_URL = 'https://web-api.tp.entsoe.eu/api'
ALT_URLS = [
    'https://web-api.tp.entsoe.eu/api',
    'https://transparency.entsoe.eu/api',
    'https://webportal.tp.entsoe.eu/api',
]

ZONES = {
    'PT': '10YPT-REN------W',
    'ES': '10YES-REE------0',
    'DE': '10Y1001A1001A82H',
    'FR': '10YFR-RTE------C',
    'IT': '10Y1001A1001A73I',
    'NL': '10YNL----------L',
    'BE': '10YBE----------2',
    'AT': '10YAT-APG------L',
    'CH': '10YCH-SWISSGRIDZ',
    'PL': '10YPL-AREA-----S',
    'NO1': '10YNO-1--------2',
    'NO2': '10YNO-2--------T',
    'SE1': '10Y1001A1001A44P',
    'SE3': '10Y1001A1001A46L',
    'DK1': '10YDK-1--------W',
    'DK2': '10YDK-2--------M',
    'FI': '10YFI-1--------U',
    'GR': '10YGR-HTSO-----Y',
    'IE': '10Y1001A1001A59C',
    'RO': '10YRO-TEL------P',
    'BG': '10YCA-BULGARIA-R',
    'HU': '10YHU-MAVIR----U',
    'CZ': '10YCZ-CEPS-----N',
    'EE': '10Y1001A1001A39I',
    'LV': '10YLV-1001A00074',
    'LT': '10YLT-1001A0008Q',
    'GB': '10YGB----------A',
    # Energy Community / South-East Europe (Phase 3 — ENTSO-E members/associates)
    'SI': '10YSI-ELES-----O',
    'HR': '10YHR-HEP------M',
    'RS': '10YCS-SERBIATSOV',
    'BA': '10YBA-JPCC-----D',
    'ME': '10YCS-CG-TSO---S',
    'MK': '10YMK-MEPSO----8',
    'AL': '10YAL-KESH-----5',
    'MD': '10Y1001A1001A990',
    'XK': '10Y1001C--00100H',
}

TIER1 = ['PT', 'ES', 'DE', 'FR', 'IT', 'NL', 'BE']

CONSOLIDATE = {
    'NO': ['NO1', 'NO2'],
    'SE': ['SE1', 'SE3'],
    'DK': ['DK1', 'DK2'],
}

GEN_COUNTRIES = ['PT', 'ES', 'DE', 'FR', 'IT', 'NL', 'BE', 'AT', 'CH', 'PL', 'FI', 'GR', 'IE', 'RO', 'BG', 'HU', 'CZ', 'EE', 'LV', 'LT', 'GB', 'SI', 'HR', 'RS', 'BA', 'ME', 'MK', 'AL', 'MD', 'XK']

# The zone each country's generation is asked for, where it is not the one of
# ZONES. ZONES['IT'] is Italy's North bidding zone, which is right for the
# price shown as Italy's and for its northern borders, but its generation is
# that of the North alone: 17 110 MW on 18 Nov 2026, when the country was
# generating 31 866. The generation of Italy is asked for by the country's own
# code, in the regular runs and in backfill_archive.py.
GEN_ZONES = {
    **ZONES,
    'IT': '10YIT-GRTN-----B',
}

CORRIDORS = [
    ('PT', 'ES'), ('ES', 'PT'), ('ES', 'FR'), ('FR', 'ES'),
    ('FR', 'DE'), ('DE', 'FR'), ('FR', 'GB'), ('GB', 'FR'),
    ('DE', 'NL'), ('NL', 'DE'), ('DE', 'AT'), ('AT', 'DE'),
    ('FR', 'IT'), ('IT', 'FR'), ('NL', 'BE'), ('BE', 'NL'),
    ('DE', 'PL'), ('PL', 'DE'), ('DE', 'DK1'), ('DK1', 'DE'),
]

# Simplified zone codes for cross-border flow fetching
# Maps aggregated codes to representative EIC zone
FLOW_ZONES = {
    **ZONES,
    'NO': ZONES['NO2'],   # Southern Norway (main exchange zone)
    'SE': ZONES['SE3'],   # Southern Sweden (most liquid)
    'DK': ZONES['DK1'],   # Western Denmark (mainland)
}

# Flow corridors use simplified codes (DK not DK1, NO/SE/FI included)
# These must match the pair keys expected by eew-grid.js
FLOW_CORRIDORS = [
    ('PT', 'ES'), ('ES', 'PT'), ('ES', 'FR'), ('FR', 'ES'),
    ('FR', 'DE'), ('DE', 'FR'), ('FR', 'GB'), ('GB', 'FR'),
    ('DE', 'NL'), ('NL', 'DE'), ('DE', 'AT'), ('AT', 'DE'),
    ('FR', 'IT'), ('IT', 'FR'), ('NL', 'BE'), ('BE', 'NL'),
    ('DE', 'PL'), ('PL', 'DE'), ('DE', 'DK'), ('DK', 'DE'),
    ('NO', 'SE'), ('SE', 'NO'), ('NO', 'DK'), ('DK', 'NO'),
    ('SE', 'FI'), ('FI', 'SE'), ('SE', 'DK'), ('DK', 'SE'),
    ('NO', 'GB'), ('GB', 'NO'),
    ('AT', 'HU'), ('HU', 'AT'),
    ('HU', 'RO'), ('RO', 'HU'),
    ('RO', 'BG'), ('BG', 'RO'),
    ('BG', 'GR'), ('GR', 'BG'),
    # Baltic states — synchronised with continental Europe since Feb 2025
    # via LitPol Link (LT↔PL); Nordic links via NordBalt (LT↔SE) and EstLink (EE↔FI).
    ('EE', 'FI'), ('FI', 'EE'),
    ('EE', 'LV'), ('LV', 'EE'),
    ('LV', 'LT'), ('LT', 'LV'),
    ('LT', 'PL'), ('PL', 'LT'),
    ('LT', 'SE'), ('SE', 'LT'),
    # Phase A inc. 3 — Energy Community / SE Europe corridors.
    # Endpoints already in ZONES (inc.1). Corridors the ENTSO-E feed does not
    # serve are skipped server-side (no data) and never render anywhere; the
    # display subset is wired into eew-grid.js only for corridors verified via
    # a fetch.yml run.
    # Anchors to core-EU nodes
    ('SI', 'IT'), ('IT', 'SI'), ('SI', 'AT'), ('AT', 'SI'),
    ('SI', 'HU'), ('HU', 'SI'), ('HR', 'HU'), ('HU', 'HR'),
    ('RS', 'HU'), ('HU', 'RS'), ('RS', 'RO'), ('RO', 'RS'),
    ('RS', 'BG'), ('BG', 'RS'), ('ME', 'IT'), ('IT', 'ME'),
    ('MK', 'BG'), ('BG', 'MK'), ('MK', 'GR'), ('GR', 'MK'),
    ('AL', 'GR'), ('GR', 'AL'),
    # Internal SE-Europe mesh
    ('SI', 'HR'), ('HR', 'SI'), ('HR', 'RS'), ('RS', 'HR'),
    ('HR', 'BA'), ('BA', 'HR'), ('RS', 'BA'), ('BA', 'RS'),
    ('RS', 'ME'), ('ME', 'RS'), ('RS', 'MK'), ('MK', 'RS'),
    ('RS', 'XK'), ('XK', 'RS'), ('BA', 'ME'), ('ME', 'BA'),
    ('ME', 'AL'), ('AL', 'ME'), ('MK', 'AL'), ('AL', 'MK'),
    ('MK', 'XK'), ('XK', 'MK'), ('AL', 'XK'), ('XK', 'AL'),
]

# Corridors that are asked for between other zones than those of FLOW_ZONES.
#
# A corridor of the file is between two countries, and FLOW_ZONES picks one
# zone for each. For three borders that pair of zones does not touch, so
# ENTSO-E has no flow for it, while it has for the zones that do (seen in its
# answers of 17 Nov 2026):
#
#   - Lithuania-Sweden is the NordBalt cable, which lands in SE4;
#   - Italy-Montenegro is the cable that lands in Italy's Centre-South zone;
#   - Norway-Sweden is four borders between zones, NO1-SE3, NO3-SE2, NO4-SE1
#     and NO4-SE2. The corridor is their sum, the whole border: the flow of
#     NO1-SE3 alone would leave out what crosses further north.
#
# Each link is one request. A corridor of several links is published only
# when every one of them answered: part of a border is not the border.
LINK_ZONES = {
    **FLOW_ZONES,
    'NO3': '10YNO-3--------J', 'NO4': '10YNO-4--------9',
    'SE2': '10Y1001A1001A45N', 'SE4': '10Y1001A1001A47J',
    'IT-CSUD': '10Y1001A1001A71M',
}
FLOW_LINKS = {
    ('NO', 'SE'): [('NO1', 'SE3'), ('NO3', 'SE2'), ('NO4', 'SE1'), ('NO4', 'SE2')],
    ('SE', 'NO'): [('SE3', 'NO1'), ('SE2', 'NO3'), ('SE1', 'NO4'), ('SE2', 'NO4')],
    ('LT', 'SE'): [('LT', 'SE4')],
    ('SE', 'LT'): [('SE4', 'LT')],
    ('IT', 'ME'): [('IT-CSUD', 'ME')],
    ('ME', 'IT'): [('ME', 'IT-CSUD')],
}


def flow_links(frm, to):
    """The (from, to) zones a corridor is asked for: itself, but for those of FLOW_LINKS."""
    return FLOW_LINKS.get((frm, to), [(frm, to)])


PSR_MAP = {
    'B01': 'Biomass', 'B02': 'Fossil Brown coal/Lignite',
    'B03': 'Fossil Coal-derived gas', 'B04': 'Fossil Gas',
    'B05': 'Fossil Hard coal', 'B06': 'Fossil Oil',
    'B09': 'Geothermal', 'B10': 'Hydro Pumped Storage',
    'B11': 'Hydro Run-of-river', 'B12': 'Hydro Water Reservoir',
    'B13': 'Marine', 'B14': 'Nuclear',
    'B15': 'Other renewable', 'B16': 'Solar',
    'B17': 'Waste', 'B18': 'Wind Offshore',
    'B19': 'Wind Onshore', 'B20': 'Other',
    # Batteries. Until 9 Dec 2026 they were added to "Other", the code being
    # missing here. Storage gives back what it took from the grid: it is not
    # renewable (not in RENEWABLE_TYPES) and has no emissions of its own
    # (the site works out the carbon intensity from the mix). What a battery
    # takes in while charging is consumption and stays out of the mix, as
    # for pumped storage (latest_generation).
    'B25': 'Energy storage',
}

RENEWABLE_TYPES = [
    'Biomass', 'Geothermal', 'Hydro Run-of-river', 'Hydro Water Reservoir',
    'Marine', 'Solar', 'Wind Offshore', 'Wind Onshore', 'Other renewable',
]

# The order of the zones and corridors in the published files: the ENTSO-E
# zones as listed above, then the countries put together from several zones,
# then the zones that fetch_gb.py fills in from Elexon after this script. A
# zone kept from an earlier run (see carry_over.py) goes back to its place.
ELEXON_ZONES = ('GB',)
SUBZONES = {zone for zones in CONSOLIDATE.values() for zone in zones}
PRICE_ORDER = ([code for code in ZONES if code not in SUBZONES and code not in ELEXON_ZONES]
               + list(CONSOLIDATE) + list(ELEXON_ZONES))
GEN_ORDER = ([code for code in GEN_COUNTRIES if code not in ELEXON_ZONES]
             + list(CONSOLIDATE) + list(ELEXON_ZONES))
FLOW_ORDER = [f'{frm}→{to}' for frm, to in FLOW_CORRIDORS]


def utcnow():
    """The current time, in UTC. The run's day and the files' `updated` come from here."""
    return datetime.now(timezone.utc)


# --- Run limits ---
#
# The requests used to go out one after another and the files were only written
# at the very end of main(), so on a slow ENTSO-E day the run hit the job's time
# limit and everything it had fetched was lost. Now:
#   - requests run in parallel, throttled well below ENTSO-E's limit of 400
#     requests per minute per API token (a breach suspends the token for about
#     10 minutes): https://transparencyplatform.zendesk.com/hc/en-us/articles/12783148966036
#   - every request has a hard time limit, so a slow or dead zone only costs
#     its own slot and never holds the others back;
#   - the run has a total time budget, shared by the three datasets;
#   - each file is written as soon as its dataset is done.
#
# The time limits are sized for how ENTSO-E has been answering since late
# October 2026: roughly half of the requests, even ones it rejects outright,
# sit for about 15 seconds before the first byte arrives, and the rest answer
# in under a second. A request therefore needs well over 15 s, and it takes
# many requests in flight to finish a run in a couple of minutes.
TOTAL_BUDGET_S = float(os.environ.get('FETCH_BUDGET_SECONDS', '300'))
MAX_WORKERS = 16         # requests in flight at the same time
MIN_INTERVAL_S = 0.25    # between request starts: 240 requests per minute at most
SOCKET_TIMEOUT_S = 45    # connecting, and each read
REQUEST_MAX_S = 60       # one attempt, however slowly the bytes arrive
ATTEMPTS = 2             # one retry after a connection error or an HTTP 5xx (never after a timeout)
GRACE_S = 5              # how long a dataset waits past its deadline for stragglers
PROBE_MAX_S = 5          # how long the test of the endpoint waits for its answer (see find_working_endpoint)
OUT_OF_TIME = 'time budget exhausted'   # why a request was dropped, as shown in the log


# --- HTTP ---

_print_lock = threading.Lock()


def log(msg):
    """print() that stays one whole line when several threads are writing."""
    with _print_lock:
        print(msg, flush=True)


class _Throttle:
    """Spaces out request starts across all threads."""

    def __init__(self, min_interval):
        self._lock = threading.Lock()
        self._min = min_interval
        self._next = 0.0

    def wait(self, deadline=None):
        """Sleep until this request's slot. False if the slot is past `deadline`."""
        with self._lock:
            slot = max(time.monotonic(), self._next)
            if deadline is not None and slot >= deadline:
                return False
            self._next = slot + self._min
        delay = slot - time.monotonic()
        if delay > 0:
            time.sleep(delay)
        return True


_throttle = _Throttle(MIN_INTERVAL_S)

# Set when ENTSO-E answers 401 (key rejected) or 429 (token suspended): sending
# the rest of the run's requests would only fail too, or prolong the suspension.
_stop = threading.Event()


def _http_once(req, limit, socket_timeout, context=None):
    """One attempt. Raises on any failure, including running past `limit`."""
    remaining = limit - time.monotonic()
    if remaining <= 0:
        raise TimeoutError(OUT_OF_TIME)
    with urllib.request.urlopen(req, timeout=min(socket_timeout, remaining), context=context) as r:
        chunks = []
        while True:
            chunk = r.read1(65536)
            if not chunk:
                break
            chunks.append(chunk)
            if time.monotonic() > limit:
                raise TimeoutError('response too slow')
        return b''.join(chunks).decode('utf-8')


def _timeout_reason(reason, deadline):
    """Tell a request cut short by the run's budget from a zone that is not answering."""
    if deadline is not None and time.monotonic() >= deadline - 0.1:
        return OUT_OF_TIME
    return reason


def _get(url, deadline=None, socket_timeout=SOCKET_TIMEOUT_S, max_s=REQUEST_MAX_S):
    """GET with a hard time limit. Returns (body, None) or (None, reason).

    The reason never includes the URL, which carries the API key.
    """
    headers = {
        'Accept': 'application/xml',
        'User-Agent': 'EUPowerData-GitHubAction/1.0',
    }
    req = urllib.request.Request(url, headers=headers)
    reason = 'not attempted'
    context = None
    for _ in range(ATTEMPTS):
        if not _throttle.wait(deadline):
            return None, OUT_OF_TIME
        limit = time.monotonic() + max_s
        if deadline is not None:
            limit = min(limit, deadline)
        try:
            return _http_once(req, limit, socket_timeout, context), None
        except urllib.error.HTTPError as e:
            reason = f'HTTP {e.code}'
            if e.code < 500:
                return None, reason      # the answer will not change on a retry
        except urllib.error.URLError as e:
            reason = str(e.reason)
            if isinstance(e.reason, TimeoutError):
                return None, _timeout_reason(reason, deadline)
            if isinstance(e.reason, ssl.SSLCertVerificationError):
                return None, reason      # a certificate that does not verify is a failure, never retried without it
        except TimeoutError as e:
            # A zone that is not answering: do not wait for it twice.
            return None, _timeout_reason(f'timeout: {e}', deadline)
        except (OSError, http.client.HTTPException, UnicodeDecodeError) as e:
            reason = f'{type(e).__name__}: {e}'
    return None, reason


def http_get(url, timeout=45):
    """Single GET, returning the body or None. Used by backfill_archive.py."""
    text, reason = _get(url, socket_timeout=timeout, max_s=2 * timeout)
    if text is None:
        print(f'  HTTP failed: {reason}')
    return text


def fetch_all(label, jobs, parser, describe, deadline):
    """Send every (key, name, url) job in parallel and parse each answer.

    Returns {key: parsed} for the jobs that produced data. A job that fails,
    stalls or is still running at `deadline` is simply left out.
    """
    started = time.monotonic()
    results = {}
    counts = {'ok': 0, 'no data': 0, 'failed': 0, 'out of time': 0}
    lock = threading.Lock()
    todo = queue.SimpleQueue()
    for job in jobs:
        todo.put(job)

    def work():
        while True:
            try:
                key, name, url = todo.get_nowait()
            except queue.Empty:
                return
            t0 = time.monotonic()
            if _stop.is_set():
                text, reason = None, 'skipped: ENTSO-E is refusing this API key'
            else:
                text, reason = _get(url, deadline)
            if text is None and reason == OUT_OF_TIME:
                with lock:
                    counts['out of time'] += 1
                continue                 # counted in the summary, not one line each
            if text is None:
                if reason in ('HTTP 401', 'HTTP 429'):
                    _stop.set()
                outcome, line = 'failed', f'FAIL ({reason})'
            else:
                parsed = parser(text)
                if parsed:
                    with lock:
                        results[key] = parsed
                    outcome, line = 'ok', f'OK ({describe(parsed)})'
                else:
                    outcome, line = 'no data', 'no data'
            with lock:
                counts[outcome] += 1
            log(f'  {label}: {name}... {line} [{time.monotonic() - t0:.1f}s]')

    # Daemon threads: one stuck in a socket cannot keep the script from exiting.
    threads = [threading.Thread(target=work, daemon=True)
               for _ in range(min(MAX_WORKERS, len(jobs)))]
    for t in threads:
        t.start()
    for t in threads:
        t.join(max(0.0, deadline + GRACE_S - time.monotonic()))

    with lock:
        done = dict(results)
        tally = dict(counts)
    out_of_time = tally['out of time'] + len(jobs) - sum(tally.values())
    log(f"  {label}: {len(jobs)} requests in {time.monotonic() - started:.0f}s — "
        f"{tally['ok']} ok, {tally['no data']} no data, {tally['failed']} failed, "
        f"{out_of_time} out of time")
    return done


def write_json(path, payload, **dump_args):
    """Write JSON through a temp file + rename, so a run that is interrupted
    mid-write can never leave a truncated file for the commit step to pick up."""
    fd, tmp = tempfile.mkstemp(dir=os.path.dirname(path) or '.', prefix='.', suffix='.tmp')
    try:
        with os.fdopen(fd, 'w') as f:
            json.dump(payload, f, **dump_args)
        os.chmod(tmp, 0o644)
        os.replace(tmp, path)
    except BaseException:
        try:
            os.unlink(tmp)
        except OSError:
            pass
        raise


# What a failed request says about going on with the run.
REFUSED = ('HTTP 401', 'HTTP 429')      # the key was rejected, or the token is suspended


def _slow(reason):
    """True when a request failed for lack of an answer in time, as opposed to
    an answer that says something is wrong."""
    return reason == OUT_OF_TIME or 'timed out' in (reason or '') or (reason or '').startswith('timeout')


def find_working_endpoint(deadline=None):
    """Which endpoint this run uses, or None when ENTSO-E is refusing the API
    key and there is no point in going on.

    One small request (today's prices for Portugal) is sent to the main
    endpoint. Its answer chooses the endpoint; it does not decide whether the
    run goes ahead. On 16 Nov 2026 (run 2375) that one request took over 45
    seconds on a morning when ENTSO-E was slow but answering most requests,
    and the run ended there without asking for prices, generation or flows.
    Now:

      - an answer with data: the endpoint is confirmed;
      - no answer in PROBE_MAX_S: ENTSO-E is slow, not gone. The run goes on
        with the main endpoint and brings what it can within its time budget;
        what does not answer is kept by the usual rules (carry_over.py). The
        alternatives are not tried: they would only take more of the budget;
      - HTTP 401 or 429: the key is rejected or the token suspended. Every
        other request would get the same answer (or prolong the suspension),
        so the run ends here: None;
      - anything else (connection refused, HTTP 5xx, a page that is not data):
        the alternatives get one short try each and, if none of them works
        either, the run still goes on with the main endpoint.

    Whether ENTSO-E gave anything is settled by the requests that matter, at
    the end of main(): with nothing at all the step fails, as before.

    The wait is short on purpose. Its time comes out of the run's budget, and
    since the run goes on either way, waiting for the test buys nothing but the
    confirmation. On a good day ENTSO-E answers in under a second and 5 seconds
    are plenty; on a slow one it sits on an answer for 20 seconds and more (a
    first limit of 20 s never got one, in any of the four runs of the afternoon
    of 16 Nov 2026), and those seconds are better spent on the data."""
    now = datetime.now(timezone.utc)
    start = now.strftime('%Y%m%d') + '0000'
    end = (now + timedelta(days=1)).strftime('%Y%m%d') + '0000'
    params = urllib.parse.urlencode({
        'securityToken': API_KEY,
        'documentType': 'A44',
        'in_Domain': '10YPT-REN------W',
        'out_Domain': '10YPT-REN------W',
        'periodStart': start,
        'periodEnd': end,
    })
    main_endpoint = ALT_URLS[0]
    for i, base in enumerate(ALT_URLS):
        print(f'Testing endpoint: {base}')
        limit = time.monotonic() + (PROBE_MAX_S if i == 0 else 10)
        if deadline is not None:
            limit = min(limit, deadline)
        xml, reason = _get(f'{base}?{params}', limit)
        if xml and 'TimeSeries' in xml:
            print(f'  Working!')
            return base
        if i == 0 and _slow(reason):
            print(f'  No answer in {PROBE_MAX_S} s: ENTSO-E is slow, not gone — going on with {main_endpoint}')
            return main_endpoint
        print(f'  Failed ({reason or "no TimeSeries in the answer"})')
        if reason in REFUSED:
            print(f'  ENTSO-E is refusing the API key ({reason}) — check the ENTSOE_API_KEY secret')
            return None
    print(f'  No endpoint confirmed — going on with {main_endpoint} all the same')
    return main_endpoint


# --- Parsers ---

def get_ns(root):
    tag = root.tag
    if '{' in tag:
        return tag[1:tag.index('}')]
    return ''

def parse_generation_xml(xml_str):
    """Parse ENTSO-E A75 (Aggregated Generation per Type) response.

    For each TimeSeries (one per generation type), pick the value at the
    latest timestamp <= now. The previous implementation iterated all
    points and kept the LAST in the array, which for a 24h request window
    typically pointed to the last hour of the day (23:00). At 23:00 solar
    is 0, so 'live mix' showed solar = 0 even mid-day on sunny days.

    Fallback: if no point has timestamp <= now (e.g. only forecasts are
    available — happens for PT/REN with publication latency), use the
    earliest future point instead. Without this fallback, the country
    would be entirely missing from the output for that fetch.

    Resolution can be PT15M, PT30M or PT60M depending on the country —
    parsed dynamically per Period.
    """
    mix = {}
    now = datetime.now(timezone.utc)
    try:
        root = ET.fromstring(xml_str)
        ns = get_ns(root)
        prefix = f'{{{ns}}}' if ns else ''
        for ts in root.iter(f'{prefix}TimeSeries'):
            psr_el = ts.find(f'{prefix}MktPSRType/{prefix}psrType')
            if psr_el is None:
                continue
            psr_code = psr_el.text
            gen_type = PSR_MAP.get(psr_code, 'Other')

            best_val = None
            best_ts  = None
            # Fallback for "all forecast" responses: track earliest future point
            fallback_val = None
            fallback_ts  = None

            for period in ts.iter(f'{prefix}Period'):
                start_el = period.find(f'{prefix}timeInterval/{prefix}start')
                if start_el is None:
                    continue
                try:
                    start_dt = datetime.fromisoformat(start_el.text.replace('Z', '+00:00'))
                except Exception:
                    continue

                res_el = period.find(f'{prefix}resolution')
                res_min = 60
                if res_el is not None and res_el.text:
                    if res_el.text == 'PT15M':
                        res_min = 15
                    elif res_el.text == 'PT30M':
                        res_min = 30

                for pt in period.iter(f'{prefix}Point'):
                    pos_el = pt.find(f'{prefix}position')
                    qty_el = pt.find(f'{prefix}quantity')
                    if pos_el is None or qty_el is None:
                        continue
                    try:
                        pos = int(pos_el.text)
                        qty = float(qty_el.text)
                    except (TypeError, ValueError):
                        continue
                    point_ts = start_dt + timedelta(minutes=res_min * (pos - 1))
                    if point_ts <= now:
                        if best_ts is None or point_ts > best_ts:
                            best_ts  = point_ts
                            best_val = qty
                    else:
                        if fallback_ts is None or point_ts < fallback_ts:
                            fallback_ts  = point_ts
                            fallback_val = qty

            # Prefer historical point; fall back to earliest future point so
            # countries with only forecast data (PT via REN, occasionally) still
            # appear in the output.
            chosen = best_val if best_val is not None else fallback_val
            if chosen is not None:
                mix[gen_type] = mix.get(gen_type, 0) + chosen
    except Exception as e:
        print(f'  XML parse error: {e}')
    return mix


def parse_flow_xml(xml_str):
    values = []
    try:
        root = ET.fromstring(xml_str)
        ns = get_ns(root)
        prefix = f'{{{ns}}}' if ns else ''
        for ts in root.iter(f'{prefix}TimeSeries'):
            for period in ts.iter(f'{prefix}Period'):
                start_el = period.find(f'{prefix}timeInterval/{prefix}start')
                if start_el is None:
                    continue
                start_dt = datetime.fromisoformat(start_el.text.replace('Z', '+00:00'))
                for pt in period.iter(f'{prefix}Point'):
                    pos = int(pt.find(f'{prefix}position').text)
                    qty = float(pt.find(f'{prefix}quantity').text)
                    hour_dt = start_dt + timedelta(hours=pos - 1)
                    values.append({
                        'time': hour_dt.strftime('%H:%M'),
                        'mw': round(qty),
                    })
    except Exception as e:
        print(f'  XML parse error: {e}')
    return values


# --- The last value ---
#
# Generation and flows are asked for the last 24 hours and each zone and
# corridor shows the last value ENTSO-E has published for it, with the time
# that value is for. The two parsers above are left as they are for
# backfill_archive.py, which reads one whole day at a time; the functions
# below read the same documents with what a rolling window needs:
#
#   - the real time of every point. A Period says how long its intervals are
#     (PT15M, PT30M, PT60M); parse_flow_xml() counts every position as an hour.
#   - curveType A03. ENTSO-E leaves out a point that repeats the one before
#     it, so the last point written stands for every interval up to the end of
#     the Period: the value is that point's, the time is the last interval's.
#   - a series cut in pieces. One technology can come as several TimeSeries
#     (a gap, a change of resolution). Only the piece with the latest value
#     counts: adding the last value of each piece would count it twice.

def last_day(now):
    """(periodStart, periodEnd) for the last 24 hours, in whole hours: from 24
    hours before the hour `now` is in to the end of that hour."""
    hour = now.replace(minute=0, second=0, microsecond=0)
    return ((hour - timedelta(hours=24)).strftime('%Y%m%d%H%M'),
            (hour + timedelta(hours=1)).strftime('%Y%m%d%H%M'))


def _step(text):
    """The length of a Period's intervals: 'PT15M' -> 15 minutes. An hour when
    it cannot be read, as the parsers above assume."""
    found = re.fullmatch(r'PT(\d+)([MH])', (text or '').strip())
    if not found or int(found.group(1)) == 0:
        return timedelta(hours=1)
    return timedelta(**{'minutes' if found.group(2) == 'M' else 'hours': int(found.group(1))})


def _instant(element):
    """The time in a <start> or <end> element, or None."""
    try:
        parsed = datetime.fromisoformat(element.text.strip().replace('Z', '+00:00'))
    except (AttributeError, ValueError):
        return None
    return parsed if parsed.tzinfo else parsed.replace(tzinfo=timezone.utc)


def read_series(xml_str):
    """The TimeSeries of an ENTSO-E answer as plain data, in document order:

        {'psr': 'B16' | None,        the technology (generation)
         'out': bool,                consumption (pumped storage), not generation
         'contract': 'A01' | None,   the kind of market a price is of (A01 day-ahead, A07 intraday)
         'sequence': 1 | None,       which auction of that market, when a zone has more than one
         'currency': 'EUR' | None,   the currency of a price series
         'domain': EIC | None,       the zone a price series is of
         'periods': [{'start', 'end', 'step', 'variable', 'points': [(position, value)]}]}

    The value of a point is its quantity (generation, flows) or its price
    (prices). `variable` is curveType A03. An answer that is not such a
    document (an error page, "no matching data") gives an empty list."""
    try:
        root = ET.fromstring(xml_str)
    except ET.ParseError:
        return []
    ns = get_ns(root)
    prefix = f'{{{ns}}}' if ns else ''
    series = []
    for ts in root.iter(f'{prefix}TimeSeries'):
        psr = ts.find(f'{prefix}MktPSRType/{prefix}psrType')
        curve = ts.find(f'{prefix}curveType')
        variable = curve is not None and (curve.text or '').strip() == 'A03'
        periods = []
        for period in ts.iter(f'{prefix}Period'):
            start = _instant(period.find(f'{prefix}timeInterval/{prefix}start'))
            if start is None:
                continue
            resolution = period.find(f'{prefix}resolution')
            points = []
            for pt in period.iter(f'{prefix}Point'):
                value = pt.find(f'{prefix}quantity')
                if value is None:
                    value = pt.find(f'{prefix}price.amount')
                try:
                    points.append((int(pt.find(f'{prefix}position').text), float(value.text)))
                except (AttributeError, TypeError, ValueError):
                    continue
            periods.append({
                'start': start,
                'end': _instant(period.find(f'{prefix}timeInterval/{prefix}end')),
                'step': _step(resolution.text if resolution is not None else None),
                'variable': variable,
                'points': sorted(points),
            })
        contract = ts.find(f'{prefix}contract_MarketAgreement.type')
        sequence = ts.find(f'{prefix}classificationSequence_AttributeInstanceComponent.position')
        try:
            sequence = int(sequence.text)
        except (AttributeError, TypeError, ValueError):
            sequence = None
        currency = ts.find(f'{prefix}currency_Unit.name')
        domain = ts.find(f'{prefix}in_Domain.mRID')
        series.append({
            'psr': psr.text.strip() if psr is not None and psr.text else None,
            'out': ts.find(f'{prefix}outBiddingZone_Domain.mRID') is not None,
            'contract': contract.text.strip() if contract is not None and contract.text else None,
            'sequence': sequence,
            'currency': currency.text.strip() if currency is not None and currency.text else None,
            'domain': domain.text.strip() if domain is not None and domain.text else None,
            'periods': periods,
        })
    return series


def _in_force(period, now):
    """(time, quantity) of the value a Period has for `now`: its last point
    that has started, and the start of the interval it is for. None when the
    Period only has later points."""
    start, step = period['start'], period['step']
    at = quantity = None
    for position, value in period['points']:
        point_time = start + step * (position - 1)
        if point_time > now:
            break
        at, quantity = point_time, value
    if at is None:
        return None
    if period['variable'] and period['end'] is not None:
        # The point stands for every interval after it, up to the end of the Period.
        at = max(at, min(period['end'] - step, start + step * ((now - start) // step)))
    return at, quantity


def _first_after(period, now):
    """(time, quantity) of a Period's first point after `now`, or None."""
    for position, value in period['points']:
        point_time = period['start'] + period['step'] * (position - 1)
        if point_time > now:
            return point_time, value
    return None


def _values_at(all_series, now, ahead=True):
    """The value each series of an A75 answer has for `now`, one for each
    technology and direction, in document order:

        [(technology code, consumption?, time, MW)]

    A series is the latest point up to `now` or, with `ahead`, when it only
    has later ones, the earliest of those (as in parse_generation_xml()). A
    technology that comes in pieces, as several TimeSeries, counts once: by
    the piece with the latest value."""
    order = []                 # (technology code, consumption?) in document order
    current, later = {}, {}    # -> [(time, MW)], one for each TimeSeries
    for series in all_series:
        if series['psr'] is None:
            continue
        key = (series['psr'], series['out'])
        if key not in order:
            order.append(key)
        found = [v for v in (_in_force(p, now) for p in series['periods']) if v]
        if found:
            current.setdefault(key, []).append(max(found, key=lambda v: v[0]))
            continue
        found = [v for v in (_first_after(p, now) for p in series['periods']) if v] if ahead else []
        if found:
            later.setdefault(key, []).append(min(found, key=lambda v: v[0]))

    values = []
    for key in order:
        if key in current:
            at = max(t for t, _mw in current[key])       # the piece with the latest value
            pieces = current[key]
        elif key in later:
            at = min(t for t, _mw in later[key])
            pieces = later[key]
        else:
            continue
        values.append((key[0], key[1], at, sum(mw for t, mw in pieces if t == at)))
    return values


def _generating(values):
    """The MW of the generation series in a list of _values_at(), consumption left out."""
    return sum(mw for _code, consumption, _at, mw in values if not consumption)


def _last_with_generation(all_series, before):
    """_values_at() for the last interval before `before` in which the
    generation series add up to more than zero, or None when the answer has
    no such interval."""
    moments = set()
    for series in all_series:
        if series['psr'] is None or series['out']:
            continue
        for period in series['periods']:
            count = period['points'][-1][0] if period['points'] else 0
            if period['end'] is not None:
                count = max(count, int((period['end'] - period['start']) / period['step']))
            moments.update(period['start'] + period['step'] * i for i in range(min(count, 2000)))
    for moment in sorted((m for m in moments if m < before), reverse=True):
        values = _values_at(all_series, moment, ahead=False)
        if _generating(values) > 0:
            return values
    return None


def latest_generation(xml_str, now, all_series=None):
    """The generation mix an A75 answer has for `now`:

        {'mix': {technology: MW}, 'data_time': ISO time, 'newest': ISO time,
         'behind': [(technology, ISO time, MW)],
         'consumption': [(technology, ISO time, MW)][, 'zero_at': ISO time]}

    or None when it has no data. Each technology has the last value ENTSO-E
    published for it (as in parse_generation_xml(): the latest point up to
    `now` or, when it only has later ones, the earliest of those).

    `data_time` is the time of the oldest of those values and `newest` of the
    most recent: they differ when a country publishes some technologies later
    than others, and `behind` says which ones, for the run log.

    Consumption is not generation. ENTSO-E sends what a technology takes from
    the grid (the pumps of pumped storage, mostly) as series of their own, the
    ones with outBiddingZone_Domain instead of inBiddingZone_Domain. They used
    to be added to the generation of the same technology, so a country that
    was pumping 1 000 MW showed 1 000 MW more generation, all of it "hydro".
    They are left out of the mix, and so of the total and of the renewable
    share; `consumption` lists them for the run log. A country with nothing
    but consumption series has no mix: None.

    A latest interval that adds up to zero is not a country that stopped.
    Montenegro now and then publishes its newest interval with every
    technology at 0 and fills it in later, and showed 0 MW meanwhile. When the
    last values add up to zero the mix is read from the last interval before
    it in which they do not, with the time of that interval (`zero_at` says
    which interval was passed over); with no such interval in the answer, the
    country has no mix: None, and counts as not obtained in the run.

    `all_series` is the answer as read_series() gives it, for a caller that
    has read it already."""
    if all_series is None:
        all_series = read_series(xml_str)
    values = _values_at(all_series, now)
    generation = [value for value in values if not value[1]]
    if not generation:
        return None
    zero_at = None
    if _generating(values) <= 0:
        zero_at = max(at for _code, _consumption, at, _mw in generation)
        values = _last_with_generation(all_series, zero_at)
        if values is None:
            return None
        generation = [value for value in values if not value[1]]
    mix = {}
    for code, _consumption, _at, mw in generation:
        name = PSR_MAP.get(code, 'Other')
        mix[name] = mix.get(name, 0) + mw
    newest = max(at for _code, _consumption, at, _mw in generation)
    found = {'zero_at': zero_at.isoformat()} if zero_at else {}
    return {
        **found,
        'mix': mix,
        DATA_TIME: min(at for _code, _consumption, at, _mw in generation).isoformat(),
        'newest': newest.isoformat(),
        'behind': [(PSR_MAP.get(code, 'Other'), at.isoformat(), mw)
                   for code, _consumption, at, mw in generation if at < newest],
        'consumption': [(PSR_MAP.get(code, 'Other'), at.isoformat(), mw)
                        for code, consumption, at, mw in values if consumption],
    }


def read_generation(xml_str, now, mean_of=None, all_series=None):
    """latest_generation() and, under 'wind_solar', the series the answer has
    for solar and wind, for wind_solar_actual.py to keep (the forecast error
    is worked out from them: see fetch_forecast.py). They are not published
    in generation-mix.json, and failing to read them changes nothing else.
    With `mean_of` (a delivery day), its means are under 'means' (see "The
    mean of a day"), when the answer has generation for it. `all_series` is
    the answer already read, as read_series() gives it (Energinet's records
    are turned into it: energinet.py)."""
    if all_series is None:
        all_series = read_series(xml_str)
    got = latest_generation(xml_str, now, all_series)
    if got and mean_of is not None:
        means = generation_means(all_series, [mean_of]).get(mean_of)
        if means:
            got['means'] = means
    if got:
        try:
            import wind_solar_actual
            got['wind_solar'] = wind_solar_actual.series_of(all_series, now, _every_interval)
        except Exception as e:  # noqa: BLE001 - never the reason a zone has no mix
            log(f'  Wind and solar series not read: {type(e).__name__}: {e}')
    return got


def latest_flow(xml_str, now, mean_of=None):
    """What an A11 answer has for one corridor:

        {'latest': {time, mw}, 'values': [{time, mw}], 'data_time': ISO time}

    or None when it has no data.

    `values` is what it always was, the points of the current UTC day as
    ENTSO-E writes them, and never has a point of the day before: just after
    midnight it is empty until ENTSO-E has something for the new day. When a
    Period that began the day before goes on into this one without a point at
    midnight (curveType A03: the value did not change), the value in force at
    midnight is given as the 00:00 point, which is what a request starting at
    midnight gets. `latest` is the last of `values` or, when the day has none
    yet, the last point of the day before. `data_time` is the start of the
    last interval the answer has a value for. With `mean_of` (a delivery
    day), its intervals are under 'day' (flow_intervals()), for its mean."""
    day = now.replace(hour=0, minute=0, second=0, microsecond=0)
    points = {}          # time -> MW, as published
    intervals = {}       # time -> MW of every interval, the points left out put back
    covered = None
    all_series = read_series(xml_str)
    for series in all_series:
        for period in series['periods']:
            start, step = period['start'], period['step']
            for position, value in period['points']:
                points[start + step * (position - 1)] = value
            in_force = _in_force(period, now)
            if in_force is None:
                continue
            intervals.update((at, value) for at, value in _every_interval(period) if at <= in_force[0])
            covered = in_force[0] if covered is None else max(covered, in_force[0])
            if period['variable'] and start < day <= in_force[0] and day not in points:
                points[day] = _in_force(period, day)[1]     # the day before's last point
    if not points or covered is None:
        return None

    def point(at):
        return {'time': at.strftime('%H:%M'), 'mw': round(points[at])}

    values = [point(at) for at in sorted(points) if at >= day]
    found = {
        'latest': values[-1] if values else point(max(points)),
        'values': values,
        DATA_TIME: covered.isoformat(),
        'intervals': intervals,           # for sum_flows(); not published
    }
    if mean_of is not None:
        found['day'] = flow_intervals(all_series, [mean_of]).get(mean_of)     # not published
    return found


def sum_flows(parts, now):
    """A corridor made of several links, from what latest_flow() read of each:
    in every interval all of them have a value for, their sum. Same shape as a
    corridor of one link: `values` are the intervals of the current UTC day,
    `latest` the last of them (or of the day before, when the day has none
    yet) and `data_time` the last interval every link has, so that the sum is
    as old as the oldest of its parts. None when they have no interval in
    common."""
    shared = sorted(set.intersection(*(set(part['intervals']) for part in parts)))
    if not shared:
        return None
    day = now.replace(hour=0, minute=0, second=0, microsecond=0)

    def point(at):
        return {'time': at.strftime('%H:%M'), 'mw': round(sum(part['intervals'][at] for part in parts))}

    values = [point(at) for at in shared if at >= day]
    return {
        'latest': values[-1] if values else point(shared[-1]),
        'values': values,
        DATA_TIME: shared[-1].isoformat(),
    }


def _data_of(parsed, now):
    """For the run log: the time a zone's or a corridor's value is for, and how
    long before the run that is."""
    oldest = carry_over.parse_time(parsed[DATA_TIME])
    text = f"data of {oldest:%d %b %H:%M}"
    newest = carry_over.parse_time(parsed.get('newest'))
    if newest is not None and newest != oldest:
        text += f" to {newest:%H:%M}"
    minutes = round((now - oldest).total_seconds() / 60)
    text += f', {minutes} min before the run' if minutes >= 0 else ', ahead of the run'
    if parsed.get('behind'):
        text += '; behind the rest: ' + ', '.join(
            f'{name} {carry_over.parse_time(at):%d %b %H:%M} ({mw:.0f} MW)' for name, at, mw in parsed['behind'])
    if parsed.get('zero_at'):
        text += (f"; the interval of {carry_over.parse_time(parsed['zero_at']):%d %b %H:%M} adds up to zero: "
                 f'read from the last one with generation')
    if parsed.get('consumption'):
        text += '; consumption, not in the mix: ' + ', '.join(
            f'{name} {mw:.0f} MW ({carry_over.parse_time(at):%d %b %H:%M})' for name, at, mw in parsed['consumption'])
    return text


# --- The mean of a day, for the archive ---
#
# The file of the archive of a past day (data/archive/generation-mix-*.json,
# cross-border-flows-*.json) used to have the last instant of that day: the
# mix of about 23:00 UTC, with almost no solar, and the flows of that hour.
# It now has the mean of the delivery day (the day on the market's clock,
# Brussels time): for each zone the mean in MW of each technology over every
# interval of the day, and for each corridor the mean of its flow.
#
#   - The mean of a technology is over the intervals it has in the day; an
#     interval in which the zone's generation adds up to zero is left out (a
#     country that publishes its newest interval at zero and fills it in
#     later, as in latest_generation()). total_mw and renewable_pct are worked
#     out from the means. Consumption (pumped storage) is not generation.
#   - Intervals of different lengths are weighted by their length: an hour of
#     a technology published by the hour counts as its four quarter-hours.
#   - A day with intervals missing counts the ones there are. `intervals`
#     says how many entered, in the zone's or the corridor's own resolution
#     (96 for a whole day of quarter-hours, 24 for one of hours, 92 or 100
#     and 23 or 25 on the days the clock changes); `period` is "day_mean".
#   - A corridor keeps its shape: `latest` and the one point of `values` are
#     the mean, at 00:00, the start of the day it stands for. A corridor of
#     several links is the sum of them in the intervals they all have. The
#     `net` block is worked out from the corridors, as in the live file.
#
# The regular runs work the mean out from the answers they get anyway: in the
# first MEAN_HOURS of a delivery day the generation and the flows are asked
# from the start of the day before (asked_window()), and each run writes the
# day before's means into its file, a zone or a corridor keeping the mean it
# has when the new one has fewer intervals. The file of the day in course is
# the last instant, as before, under the delivery day it is in.

MEAN_HOURS = 3                 # hours after a delivery day ends in which the runs work out its mean
DAY_MEAN = 'day_mean'


def mean_day(now):
    """The delivery day whose mean a run at `now` works out (the one that
    ended less than MEAN_HOURS before), or None."""
    today = carry_over.delivery_day(now)
    if now - carry_over.day_bounds(today)[0] < timedelta(hours=MEAN_HOURS):
        return today - timedelta(days=1)
    return None


def asked_window(now):
    """(periodStart, periodEnd) of the generation and the flows asked for at
    `now`: the last 24 hours (last_day()) or, in the first MEAN_HOURS of a
    delivery day, from the start of the day before, for its mean."""
    start, end = last_day(now)
    day = mean_day(now)
    if day is not None:
        start = min(start, carry_over.day_bounds(day)[0].strftime('%Y%m%d%H%M'))
    return start, end


def _intervals_of(all_series, key):
    """{key(series): [(start, length, value)]} of every interval of some series
    (as read_series() gives them), the points curveType A03 leaves out put
    back. A series whose key is None is left out."""
    found = {}
    for series in all_series:
        name = key(series)
        if name is None:
            continue
        kept = found.setdefault(name, [])
        for period in series['periods']:
            kept.extend((at, period['step'], value) for at, value in _every_interval(period))
    return found


def _slots(intervals, step, add):
    """{start of a slot of length `step`: (value, length of the interval it
    comes from)}. An interval longer than `step` gives its value to each of
    its slots; where a shorter interval has the slot too, the shorter one is
    taken. Intervals of the same length and start are added up with `add`
    (series of one technology, as latest_generation() adds them), else the
    last one is taken (as latest_flow() does)."""
    by_length = {}
    for start, length, value in intervals:
        kept = by_length.setdefault(length, {})
        kept[start] = kept.get(start, 0) + value if add else value
    slots = {}
    for length in sorted(by_length, reverse=True):
        count = length // step if length % step == timedelta(0) else 1
        for start, value in by_length[length].items():
            for k in range(count):
                slots[start + step * k] = (value, length)
    return slots


def _count(moments, lengths, step):
    """How many intervals some slots are, in their own resolution."""
    return round(sum(step / lengths[at] for at in moments))


def generation_means(all_series, days):
    """{delivery day: {'mix': {technology: MW}, 'intervals': n, 'data_time'}}
    of an A75 answer, for the days of `days` it has generation for: the mean
    of each technology over the intervals of the day (see above). data_time
    is the start of the last interval that entered."""
    by_code = _intervals_of(all_series, lambda s: s['psr'] if s['psr'] and not s['out'] else None)
    by_code = {code: intervals for code, intervals in by_code.items() if intervals}
    if not by_code:
        return {}
    step = min(length for intervals in by_code.values() for _at, length, _value in intervals)
    slots = {code: _slots(intervals, step, add=True) for code, intervals in by_code.items()}
    wanted = set(days)
    moments = {}
    for at in set().union(*slots.values()):
        day = carry_over.delivery_day(at)
        if day in wanted:
            moments.setdefault(day, []).append(at)
    found = {}
    for day, day_moments in moments.items():
        valid = [at for at in day_moments
                 if sum(slots[code][at][0] for code in slots if at in slots[code]) > 0]
        if not valid:
            continue
        lengths = {at: min(slots[code][at][1] for code in slots if at in slots[code]) for at in valid}
        mix = {}
        for code, kept in slots.items():
            values = [kept[at][0] for at in valid if at in kept]
            if values:
                name = PSR_MAP.get(code, 'Other')
                mix[name] = mix.get(name, 0) + sum(values) / len(values)
        found[day] = {
            'mix': {name: round(mw, 1) for name, mw in mix.items()},
            'intervals': _count(valid, lengths, step),
            DATA_TIME: max(valid).isoformat(),
        }
    return found


def mean_entry(means, fetched_at=None):
    """A zone of a day-mean file of the archive, from generation_means() (or
    from several zones of a country, put together by mean_of_zones())."""
    entry = generation_entry({'mix': means['mix'], DATA_TIME: means[DATA_TIME]})
    entry['total_mw'] = round(entry['total_mw'], 1)
    entry['period'] = DAY_MEAN
    entry['intervals'] = means['intervals']
    if fetched_at:
        entry[FETCHED_AT] = fetched_at
    return entry


def mean_of_zones(parts):
    """The means of a country made of several zones (CONSOLIDATE): the mix
    added up, the fewest intervals of them and the oldest data_time."""
    mix = {}
    for part in parts:
        for name, mw in part['mix'].items():
            mix[name] = round(mix.get(name, 0) + mw, 1)
    return {'mix': mix, 'intervals': min(part['intervals'] for part in parts),
            DATA_TIME: carry_over.oldest(part[DATA_TIME] for part in parts)}


def zone_means(found, day, fetched_at=None, sources=None):
    """{zone: entry} of a day-mean file, in the feed's order, from {code: {day:
    means}} as generation_means() gives them for each code asked for, with the
    zones of CONSOLIDATE put together as in fetch_generation(). `sources`
    ({code: ENERGINET or None}) says which zones were taken from Energinet."""
    sources = sources or {}
    of_day = {code: by_day[day] for code, by_day in found.items() if by_day and day in by_day}
    zones = {}
    for country, codes in CONSOLIDATE.items():
        if all(code in of_day for code in codes):
            zones[country] = mean_entry(mean_of_zones([of_day[code] for code in codes]), fetched_at)
            if any(sources.get(code) == ENERGINET for code in codes):
                zones[country].update(energinet_fields({code: sources.get(code) for code in codes}))
    for code, means in of_day.items():
        if code not in SUBZONES:
            zones[code] = mean_entry(means, fetched_at)
    return {name: zones[name] for name in GEN_ORDER + sorted(set(zones) - set(GEN_ORDER)) if name in zones}


def flow_intervals(all_series, days):
    """{delivery day: [(start, length, MW)]} of an A11 answer, for the days of `days`."""
    wanted = set(days)
    found = {}
    for interval in _intervals_of(all_series, lambda s: 'flow').get('flow', []):
        day = carry_over.delivery_day(interval[0])
        if day in wanted:
            found.setdefault(day, []).append(interval)
    return found


def corridor_mean(parts, frm, to, fetched_at=None):
    """A corridor of a day-mean file from the intervals of a day of each of its
    links (flow_intervals()): the mean of their sum over the intervals they
    all have, or None when they have none in common."""
    if not parts or not all(parts):
        return None
    step = min(length for part in parts for _at, length, _mw in part)
    slots = [_slots(part, step, add=False) for part in parts]
    shared = set.intersection(*(set(kept) for kept in slots))
    if not shared:
        return None
    lengths = {at: min(kept[at][1] for kept in slots) for at in shared}
    mean = round(sum(sum(kept[at][0] for kept in slots) for at in shared) / len(shared))
    point = {'time': '00:00', 'mw': mean}
    entry = {'from': frm, 'to': to, 'latest': point, 'values': [dict(point)],
             DATA_TIME: max(shared).isoformat(), 'period': DAY_MEAN, 'intervals': _count(shared, lengths, step)}
    if fetched_at:
        entry[FETCHED_AT] = fetched_at
    entry.update(licence_of(frm, to))
    return entry


def net_of_means(corridors):
    """The `net` block of a day-mean file (net_flows()), a pair marked as a
    day mean when both its corridors in the file are, with the fewer intervals."""
    net = net_flows(corridors)
    for pair, entry in net.items():
        frm, to = pair.split('-')
        both = [c for c in (corridors.get(f'{frm}→{to}'), corridors.get(f'{to}→{frm}')) if c]
        if both and all(c.get('period') == DAY_MEAN for c in both):
            entry['period'] = DAY_MEAN
            entry['intervals'] = min(c['intervals'] for c in both)
    return net


def archive_day_means(dataset, day, means, now):
    """Write the means of a past day (zones or corridors, from this run) into
    its file of the archive. A zone or corridor keeps the mean the file has
    when that one has at least as many intervals; one with no mean in this run
    stays as the file has it. Returns how many entries changed."""
    key = 'zones' if dataset == 'generation-mix' else 'corridors'
    order = GEN_ORDER if key == 'zones' else FLOW_ORDER
    path = f'data/archive/{dataset}-{day.isoformat()}.json'
    doc = load_json(path) or {'source': 'ENTSO-E Transparency Platform', key: {}}
    before = doc.get(key) or {}
    entries, changed = dict(before), 0
    for name, entry in means.items():
        old = before.get(name) or {}
        if old.get('period') == DAY_MEAN and old.get('intervals', 0) >= entry['intervals']:
            continue
        entries[name] = entry
        changed += 1
    if not changed:
        return 0
    doc[key] = {name: entries[name] for name in order + [n for n in entries if n not in order] if name in entries}
    if key == 'corridors':
        doc['net'] = net_of_means(doc[key])
    doc['updated'] = now
    os.makedirs('data/archive', exist_ok=True)
    write_json(path, doc, separators=(',', ':'))
    print(f'Archived the means of {day} to {path} ({changed} {key})')
    return changed


# --- The means of the days ENTSO-E publishes late ---
#
# The runs work out the mean of the day before in its first MEAN_HOURS. Some
# zones are published later: ENTSO-E has Albania's day only at about noon of
# the next one (North Macedonia's too, until it stopped on 11 Dec 2026), and
# Bulgaria's last hours of a day later than the others. Their file of the
# archive was left with an instant of the day before, or a mean of part of the
# day. So, once an hour at most (LATE_MEANS_EVERY, less ENERGINET_SLACK), a run
# asks again for each zone that does not have the complete mean of the day in
# the file of one of the two days before the one in course (the day before
# only once its MEAN_HOURS are over), one request a zone for the days it
# lacks; and writes the means it gets, as the runs of the first hours do.
#   - A mean is complete when it reaches the last hour of the day (its
#     data_time is no earlier than an hour before the day ends).
#   - A day is given up at the end of the second day after it: from then on it
#     belongs to `backfill_archive.py --rewrite-day-means`, which leaves the
#     same two days alone (means_to_do), so the two never write the same file.
#   - A country taken from Energinet is not asked of ENTSO-E, which has nothing
#     for it. The flows have no corridor in this case (seen on 14 Dec 2026).
# When it last asked is kept in status.json, block `late_means` (LATE_MEANS_STATE).
LATE_MEANS_EVERY = timedelta(hours=1)
LATE_MEANS_DAYS = 2
LATE_MEANS_STATE = 'late_means'


def late_mean_days(now):
    """The delivery days whose means a run at `now` may complete: the two before
    the day in course, the day before only after the first MEAN_HOURS."""
    today = carry_over.delivery_day(now)
    days = [today - timedelta(days=n) for n in range(LATE_MEANS_DAYS, 0, -1)]
    if mean_day(now) is not None:
        days.remove(today - timedelta(days=1))      # the runs of the first hours are working it out
    return days


def mean_is_complete(entry, day):
    """Whether a zone of a file of the archive has the mean of all of `day`."""
    if not isinstance(entry, dict) or entry.get('period') != DAY_MEAN:
        return False
    last = carry_over.parse_time(entry.get(DATA_TIME))
    return last is not None and last >= carry_over.day_bounds(day)[1] - timedelta(hours=1)


def late_mean_codes(days):
    """{code: [days]} of the zones to ask for again: the codes of each country
    of the feed whose mean is not complete in the file of a day of `days`."""
    codes = [code for code in GEN_COUNTRIES + ['NO1', 'NO2', 'SE1', 'SE3', 'DK1', 'DK2'] if ZONES.get(code, '')]
    parent = {zone: country for country, zones in CONSOLIDATE.items() for zone in zones}
    wanted = {}
    for day in days:
        zones = (load_json(f'data/archive/generation-mix-{day.isoformat()}.json') or {}).get('zones') or {}
        for code in codes:
            name = parent.get(code, code)
            entry = zones.get(name)
            if name in ELEXON_ZONES or mean_is_complete(entry, day):
                continue
            if isinstance(entry, dict) and entry.get('attribution'):
                continue                         # from Energinet: ENTSO-E has nothing for it
            wanted.setdefault(code, []).append(day)
    return wanted


def complete_late_means(base, now, state, deadline):
    """Ask again for the zones whose mean of one of the two days before is not
    complete, and write what comes. Returns the `late_means` block for
    status.json (`state` as it was when it is not time to ask)."""
    after = carry_over.parse_time((state or {}).get('next_request'))
    if after is not None and now < after:
        print(f'Late means: not asked before {after:%H:%M} UTC (once an hour)')
        return state
    wanted = late_mean_codes(late_mean_days(now))
    state = {'asked_at': now.isoformat(), 'zones': sorted(wanted),
             'next_request': (now + LATE_MEANS_EVERY - ENERGINET_SLACK).isoformat()}
    if not wanted:
        print('Late means: every zone has the complete mean of the two days before')
        return state
    print(f"Late means: asking again for {', '.join(f'{c} ({len(d)} days)' for c, d in wanted.items())}")
    jobs = []
    for code, days in wanted.items():
        params = urllib.parse.urlencode({
            'securityToken': API_KEY, 'documentType': 'A75', 'processType': 'A16', 'in_Domain': GEN_ZONES[code],
            'periodStart': carry_over.day_bounds(min(days))[0].strftime('%Y%m%d%H%M'),
            'periodEnd': carry_over.day_bounds(max(days))[1].strftime('%Y%m%d%H%M'),
        })
        jobs.append((code, code, f'{base}?{params}'))
    fetched = fetch_all('Late means', jobs,
                        lambda text: generation_means(read_series(text), late_mean_days(now)) or None,
                        lambda found: ', '.join(f"{day:%d %b} {m['intervals']} intervals" for day, m in sorted(found.items())),
                        deadline)
    fetched_at = utcnow().isoformat()
    for day in late_mean_days(now):
        found = {code: by_day for code, by_day in fetched.items() if day in by_day and day in wanted[code]}
        zones = zone_means(found, day, fetched_at)      # only the zones asked for, and a country with all its zones
        if zones:
            archive_day_means('generation-mix', day, zones, fetched_at)
    return state


# --- The prices of the day ---
#
# spot-prices.json has, for each zone, the day-ahead prices of the delivery day
# in course on the market's clock (Central European Time, as in
# omie-prices.json): one value for each hour of that day, 00:00 to 23:00.
#
# The reading that was here before (parse_prices_xml, now gone) took every
# position for an hour, did not put back the points curveType A03 leaves out
# and added up every series of the answer.
# On 17 Nov 2026 that gave Portugal 86 "hours" and an average of 68.76 (64.56
# with the 96 quarter-hours put back, OMIE's figure) and Spain 263 "hours" from
# three series. What an A44 answer really has, as seen in the answers of that
# day:
#
#   - Intervals of 15 minutes for most zones since October 2025 (60 for a
#     few), in a Period that says how long they are. An hour's price is the
#     mean of its intervals.
#   - curveType A03: a point that repeats the price before it is left out.
#   - More than one market. Spain's answer also has the prices of the intraday
#     auctions (contract_MarketAgreement.type A07, one series for each
#     auction); only A01, the day-ahead market, is read.
#   - More than one day-ahead auction. Germany and Austria have two day-ahead
#     series for the same day, told apart by
#     classificationSequence_AttributeInstanceComponent.position. Position 1
#     is the coupled European auction (it is the one Energy-Charts and SMARD
#     publish: 211.58 and 245.77 on that day); position 2 is a second, local
#     auction. The series with the lowest position is read, a series with no
#     position counting as the first (western Denmark has one of each, equal).
#   - Delivery days on other clocks. Moldova's day begins an hour earlier, at
#     22:00 UTC in winter. Each hour is taken from the Period that covers it,
#     whatever the day that Period belongs to.

#   - Not always in euros. Each series says its currency. Bulgaria's prices
#     came in levs until January 2022 and were taken for euros (389 "EUR/MWh"
#     on 1 Dec 2021, with Romania at 199). A price that is not in euros is
#     converted with the rate of its delivery day (fx_rates.py: a fixed rate
#     for the lev and the Bosnian mark, the ECB's reference rate for the
#     others, the last one published while the day's own is not out). With no
#     rate at all for a currency the zone has no prices for that day, and the
#     log says so.

DAY_AHEAD = 'A01'                 # contract_MarketAgreement.type of the day-ahead market
HOUR = timedelta(hours=1)

_rates = None                     # fx_rates.Rates, read from the repository's file when first needed
_no_rate = set()                  # (zone, currency, day) already said to have no rate


def euro_rate(currency, day):
    """How many units of `currency` one euro is on a delivery day, as a
    Decimal, or None when there is no rate for it (see fx_rates.py)."""
    global _rates
    if currency in (None, 'EUR'):
        return Decimal(1)
    if _rates is None:
        import fx_rates
        _rates = fx_rates.load()
    found = _rates.rate(currency, day)
    return found[0] if found else None


def _say_no_rate(domain, currency, day):
    """Once for each zone, currency and day: why a zone has no prices."""
    zone = next((code for code, eic in ZONES.items() if eic == domain), domain or 'a zone')
    if (zone, currency, day) not in _no_rate:
        _no_rate.add((zone, currency, day))
        log(f'  {zone}: its prices of {day} are in {currency} and there is no exchange rate for it - '
            f'left out of that day')


def _cents(value):
    """A price as the file has it: two decimals, halves rounded up."""
    return float(Decimal(value).quantize(Decimal('0.01'), rounding=ROUND_HALF_UP))


def _every_interval(period):
    """(start, value) of every interval of a Period, with the points curveType
    A03 leaves out put back: such a point repeats the one before it."""
    points = dict(period['points'])
    if not points:
        return
    count = max(points)
    if period['variable'] and period['end'] is not None:
        count = max(count, int((period['end'] - period['start']) / period['step']))
    value = None
    for position in range(1, min(count, 40000) + 1):      # a year of quarter-hours is 35 136
        if position in points:
            value = points[position]
        elif not period['variable']:
            value = None                  # a fixed curve with a point missing has a gap there
        if value is not None:
            yield period['start'] + period['step'] * (position - 1), value


def _complete_hours(all_series):
    """The complete hours of the day-ahead prices an A44 answer has, for every
    delivery day it has one of:

        {day: [(start of the hour, length of its intervals, {start of an interval: price})]}

    in order, the prices as Decimals in euros, not rounded (a series in
    another currency is converted with the rate of the delivery day, and has
    no prices for a day there is no rate for). Each day is read from one
    auction only (the first that has a complete hour of it) and each hour from
    the finest intervals that cover it whole; an hour with an interval missing
    is left out. The hourly prices (prices_by_day) and the prices at the
    market's own resolution (read_day_prices) are both made from this."""
    days = {}       # day -> position of the auction -> {start of an hour: {interval length: {start: price}}}
    for series in all_series:
        if series['contract'] not in (None, DAY_AHEAD):
            continue
        position = series['sequence'] or 0
        currency = series.get('currency') or 'EUR'
        for period in series['periods']:
            step = period['step']
            if step > HOUR or HOUR % step:
                continue                  # not a part of an hour: nothing an hourly price can be made of
            for at, value in _every_interval(period):
                hour = at.replace(minute=0, second=0, microsecond=0)
                day = at.astimezone(MARKET_TZ).date()
                price = Decimal(repr(value))
                if currency != 'EUR':
                    rate = euro_rate(currency, day)
                    if rate is None:
                        _say_no_rate(series.get('domain'), currency, day)
                        continue
                    price = price / rate
                days.setdefault(day, {}).setdefault(position, {}) \
                    .setdefault(hour, {}).setdefault(step, {})[at] = price

    found = {}
    for day, auctions in days.items():
        for position in sorted(auctions):
            hours = []
            for hour in sorted(auctions[position]):
                for step, values in sorted(auctions[position][hour].items()):      # the finest intervals first
                    if step * len(values) == HOUR:
                        hours.append((hour, step, values))
                        break
            if hours:
                found[day] = hours
                break
    return found


def _hourly(hours):
    """[(hour on the market's clock, price)] from the complete hours of a day:
    an hour's price is the mean of its intervals, and the two hours called
    02:00 on the day the clocks go back are one entry, their mean."""
    by_label = {}                 # hour on the market's clock -> the mean of each hour so called
    for hour, _step, values in hours:
        by_label.setdefault(hour.astimezone(MARKET_TZ).hour, []).append(sum(values.values()) / len(values))
    return [(label, sum(means) / len(means)) for label, means in sorted(by_label.items())]


def prices_by_day(all_series):
    """The day-ahead prices the series of an A44 answer have, for every
    delivery day they have a complete hour of:

        {day: [(hour, price)]}    hour 0 to 23 on the market's clock, in order;
                                  price a Decimal, not rounded

    An hour's price is the mean of the intervals of that hour, and an hour
    with an interval missing is left out. On the day the clocks go back the
    two hours called 02:00 are one entry, their mean; on the day they go
    forward there is no 02:00. Each day is read from one auction only: the
    first that has an hour of it.

    One answer may cover one day (a run of the feed) or a whole year (the
    rewriting of the archive, backfill_archive.py): every day is read the
    same way."""
    return {day: _hourly(hours) for day, hours in _complete_hours(all_series).items()}


def read_prices(xml_str, day):
    """The day-ahead prices an A44 answer has for the delivery day `day`, as
    prices_by_day() gives them: [(hour, price)], or [] when it has none."""
    return prices_by_day(read_series(xml_str)).get(day, [])


class DayPrices(list):
    """The hourly prices of a zone's delivery day, as read_prices() gives
    them: a plain list for everything that reads spot-prices.json's prices.
    It also carries the prices they were made of, at the market's own
    resolution, for price_intervals.py to keep: `intervals` is [(start, length
    of the interval, price)], in order, of the complete hours of the day."""
    intervals = ()


def read_day_prices(xml_str, day):
    """read_prices(), with the intervals the hourly prices were made of."""
    hours = _complete_hours(read_series(xml_str)).get(day, [])
    prices = DayPrices(_hourly(hours))
    prices.intervals = [(at, step, value) for _hour, step, values in hours for at, value in sorted(values.items())]
    return prices


REPEATED_HOUR = 2                 # on the day the clocks go back, the hour there are two of: 02:00


def hour_weights(labels, day):
    """How many hours of the delivery day each entry of a zone's prices
    stands for: one, but for the entry of 02:00 on the day of 25 hours, two."""
    start, end = carry_over.day_bounds(day)
    long_day = end - start > timedelta(hours=24)
    return [2 if long_day and label == REPEATED_HOUR else 1 for label in labels]


def price_entry(eic, hours, day):
    """A zone of spot-prices.json from its [(hour, price)] of the delivery day.

    `avg` is the mean of every hour of the delivery day, as OMIE and the
    exchanges work it out (taken before the values are rounded, so that it is
    the mean of every interval of the day, to the cent). On the day the clocks
    go back the day has 25 hours and `prices` 24 entries, that of 02:00 being
    the mean of the two hours so called: it counts twice. Taken once, as it
    was, Portugal's mean came to 77.52 instead of 77.67 on 27 Oct 2024 and to
    110.61 instead of 111.88 on 25 Oct 2026. `min` and `max` are the lowest
    and the highest of the hourly values as published."""
    prices = [{'time': f'{hour:02d}:00', 'hour': hour, 'price': _cents(value)} for hour, value in hours]
    published = [p['price'] for p in prices]
    weights = hour_weights([hour for hour, _value in hours], day)
    return {
        'eic': eic,
        'prices': prices,
        'latest': prices[-1],
        'avg': _cents(sum(value * weight for (_hour, value), weight in zip(hours, weights)) / sum(weights)),
        'min': min(published),
        'max': max(published),
        DELIVERY_DATE: day.isoformat(),
    }


# Zones for which a day of one hour is not written to the archive.
#
# Moldova's delivery day begins an hour before the market's (at 23:00 Central
# European Time), so a day Moldova has no prices for still has, on the
# market's clock, the first hour of the Moldovan day after: 13 days of the
# archive had Moldova with the price of 23:00 and nothing else. spot-prices.json
# shows what there is; the archive, which is what a day is looked up in
# afterwards, does not keep such a day for the zone.
ONE_HOUR_IS_NO_DAY = ('MD',)


def for_the_archive(zones):
    """The zones of a day's prices that go to the archive."""
    return {name: entry for name, entry in zones.items()
            if not (name in ONE_HOUR_IS_NO_DAY and len(entry.get('prices') or []) <= 1)}


def price_request(base, eic, day):
    """The address that asks ENTSO-E for a zone's prices of a delivery day:
    from midnight to midnight on the market's clock."""
    start, end = carry_over.day_bounds(day)
    params = urllib.parse.urlencode({
        'securityToken': API_KEY,
        'documentType': 'A44',
        'in_Domain': eic,
        'out_Domain': eic,
        'periodStart': start.strftime('%Y%m%d%H%M'),
        'periodEnd': end.strftime('%Y%m%d%H%M'),
    })
    return f'{base}?{params}'


def price_zones(found, day):
    """The zones of spot-prices.json from {zone: [(hour, price)]}, with the
    countries put together from several zones (CONSOLIDATE).

    Such a country is made hour by hour over the corrected series of its
    zones: an hour's price is the mean of the zones' prices for that hour, and
    only the hours every one of its zones has are published."""
    zones, hourly = {}, {}
    for code, eic in ZONES.items():      # ZONES order, so the file keeps its zone order
        if found.get(code):
            zones[code] = price_entry(eic, found[code], day)
            hourly[code] = dict(found[code])

    for country, zone_codes in CONSOLIDATE.items():
        if not any(zc in zones for zc in zone_codes):
            continue
        if _incomplete(country, zone_codes, zones):
            continue
        eic = ', '.join(zones[zc]['eic'] for zc in zone_codes)
        shared = [hour for hour in sorted(hourly[zone_codes[0]]) if all(hour in hourly[zc] for zc in zone_codes)]
        for zc in zone_codes:
            zones.pop(zc, None)
        if not shared:
            print(f'  {country}: {"+".join(zone_codes)} have no hour in common — not put together')
            continue
        zones[country] = price_entry(
            eic, [(hour, sum(hourly[zc][hour] for zc in zone_codes) / len(zone_codes)) for hour in shared], day)
        print(f'  Consolidated {"+".join(zone_codes)} → {country}')
    return zones


# --- Fetchers ---

def _incomplete(country, zone_codes, zones):
    """True when only some of a country's zones answered. The country is then
    not built from the part that did: half of Norway is not Norway, and for
    generation it would show the country's output falling by the missing part.
    Its zones are dropped, so the country counts as not obtained in this run:
    it keeps what was published before, while carry_over.py allows it, or is
    left out."""
    missing = [zc for zc in zone_codes if zc not in zones]
    if not missing:
        return False
    answered = [zc for zc in zone_codes if zc in zones]
    for zc in zone_codes:
        zones.pop(zc, None)
    print(f'  {country}: {"+".join(answered)} answered but {"+".join(missing)} did not — '
          f'not put together from part of the country')
    return True


def fetch_prices(base, deadline=None, intervals=None):
    """The prices of the delivery day in course, by zone. With `intervals` (a
    dict), the prices each answer had at the market's own resolution are put
    in it, by zone as asked for."""
    if deadline is None:
        deadline = time.monotonic() + TOTAL_BUDGET_S
    now = utcnow()
    day = carry_over.delivery_day(now)   # the delivery day in course on the market's clock

    prices = {
        'updated': now.isoformat(),
        'source': 'ENTSO-E Transparency Platform',
        'endpoint': base,
        'zones': {},
    }

    jobs = [(code, code, price_request(base, eic, day)) for code, eic in ZONES.items()]
    fetched = fetch_all('Prices', jobs, lambda text: read_day_prices(text, day),
                        lambda hours: f'{len(hours)} hours of {day:%d %b}', deadline)
    if intervals is not None:
        intervals.update({code: hours.intervals for code, hours in fetched.items() if getattr(hours, 'intervals', None)})
    prices['zones'] = price_zones(fetched, day)
    return prices


def generation_entry(got):
    """A zone of generation-mix.json from what latest_generation() read."""
    mix = got['mix']
    total = sum(mix.values())
    renewable = sum(mix.get(rt, 0) for rt in RENEWABLE_TYPES)
    entry = {
        'mix': mix,
        'total_mw': total,
        'renewable_pct': round((renewable / total) * 100, 1) if total > 0 else 0,
        DATA_TIME: got[DATA_TIME],
    }
    if got.get('source') == ENERGINET:
        entry.update(energinet_fields())
    return entry


def rounded(entry):
    """A zone of generation-mix.json with its mix and total_mw to one decimal,
    as the day means: the sums and the percentages are worked out before, on
    the values as they came (ENTSO-E's have up to six decimals, and the sums
    of them more, such as 1.7289999999999999)."""
    entry['mix'] = {name: round(mw, 1) for name, mw in entry['mix'].items()}
    entry['total_mw'] = round(entry['total_mw'], 1)
    return entry


# --- Denmark from Energinet ---
#
# ENTSO-E has had no generation per production type for DK1 and DK2 since 4 Nov
# 2026. A zone of ENERGINET_ZONES that ENTSO-E gives nothing for in a run is
# taken from Energinet's Energi Data Service (energinet.py), in one request for
# the zones that lack it; one that ENTSO-E answers for is ENTSO-E's, so the
# feed goes back to ENTSO-E by itself. Such a zone, and Denmark when one of
# its zones is from Energinet, says so in generation-mix.json and in the
# archive: `source`, `license` (only when all of it is Energinet's),
# `attribution` and `changes` (what the feed changed, which CC BY asks to say).
ENERGINET = 'energinet'
ENERGINET_ZONES = ('DK1', 'DK2')


def energinet_fields(zones=None):
    """What a zone (or a country, with the `zones` of it from each source:
    {code: ENERGINET or None}) taken from Energinet says of its source."""
    import energinet
    if zones and not all(source == ENERGINET for source in zones.values()):
        named = '; '.join(f"{code}: {'Energinet' if source == ENERGINET else 'ENTSO-E Transparency Platform'}"
                          for code, source in zones.items())
        return {'source': named, 'attribution': energinet.ATTRIBUTION, 'changes': energinet.CHANGES}
    return {'source': energinet.SOURCE, 'license': energinet.LICENSE, 'attribution': energinet.ATTRIBUTION,
            'changes': energinet.CHANGES}


# Energinet asks for at most one request per update of a dataset, and
# GenerationProdTypeExchange is updated once an hour, while the feed runs every
# 15 minutes. So it is asked again only when its last answer is an hour old
# (ENERGINET_EVERY, less ENERGINET_SLACK, as the runs start a little earlier or
# later than their quarter); in between, Denmark keeps the value it had, by the
# rule of kept values (carry_over.py). After an HTTP 429 (too many requests) it
# is not asked again before the next hour. When it was last answered or refused
# is kept in status.json, block `energinet` (ENERGINET_STATE), from run to run.
ENERGINET_EVERY = timedelta(hours=1)
ENERGINET_SLACK = timedelta(minutes=2)
ENERGINET_STATE = 'energinet'


def energinet_get(url, deadline):
    """Energinet's answer to `url`: (body, None) or (None, reason). Not through
    fetch_all(), whose HTTP 429 stops every request to ENTSO-E in the run."""
    return _get(url, deadline)


def may_ask_energinet(state, now):
    """Whether Energinet may be asked at `now`, by the `energinet` block of the
    last status.json; and, when not, from when it may."""
    after = carry_over.parse_time((state or {}).get('next_request'))
    return (after is None or now >= after), after


def energinet_state_after(state, outcome, now):
    """The `energinet` block of status.json after a request at `now` whose
    outcome was 'ok', 'refused' (HTTP 429) or 'failed'."""
    state = dict(state or {})
    state['asked_at'] = now.isoformat()
    state['outcome'] = outcome
    if outcome == 'ok':
        state['answered_at'] = now.isoformat()
        state['next_request'] = (now + ENERGINET_EVERY - ENERGINET_SLACK).isoformat()
    elif outcome == 'refused':
        state['next_request'] = (now.replace(minute=0, second=0, microsecond=0) + timedelta(hours=1)).isoformat()
    else:
        state.pop('next_request', None)          # a failure of another kind: asked again in the next run
    return state


def generation_from_energinet(codes, start, end, now, mean_of, deadline):
    """({code: what read_generation() gives}, outcome) for the zones of `codes`,
    from Energinet, between `start` and `end` (ENTSO-E's periodStart and
    periodEnd). Each zone is marked with its source. The outcome is 'ok',
    'refused' (HTTP 429) or 'failed' (no answer, or nothing in it)."""
    import energinet
    first = datetime.strptime(start, '%Y%m%d%H%M').replace(tzinfo=timezone.utc)
    last = datetime.strptime(end, '%Y%m%d%H%M').replace(tzinfo=timezone.utc)
    name = '+'.join(codes)
    t0 = time.monotonic()
    text, reason = energinet_get(energinet.request_url(first, last, codes), deadline)
    if text is None:
        log(f'  Energinet: {name}... FAIL ({reason}) [{time.monotonic() - t0:.1f}s]')
        return {}, ('refused' if reason == 'HTTP 429' else 'failed')
    try:
        records = json.loads(text).get('records')
    except (ValueError, AttributeError):
        records = None
    found = {}
    for code in codes if isinstance(records, list) else ():
        got = read_generation(None, now, mean_of, energinet.series_of(records, code))
        if got:
            got['source'] = ENERGINET
            found[code] = got
    if not found:
        log(f'  Energinet: {name}... no data [{time.monotonic() - t0:.1f}s]')
        return {}, 'failed'
    said = ', '.join(f"{code} {sum(got['mix'].values()):.0f} MW of {got[DATA_TIME][11:16]}" for code, got in found.items())
    log(f'  Energinet: {name}... OK ({said}) [{time.monotonic() - t0:.1f}s]')
    return found, 'ok'


def fetch_generation(base, deadline=None, wind_solar=None, now=None, energinet_state=None):
    """The generation mix of each zone. With `wind_solar` (a dict), the series
    of solar and wind each answer had are put in it, by zone as asked for.

    `now` is the instant the mix is of: the time of the run or, for
    backfill_archive.py, the end of a past day. The 24 hours before it are
    asked for and each technology has its last value up to it.

    In the first hours of a delivery day (mean_day()) the answers go back to
    the start of the day before, and `day_mean` has that day's means, {'day',
    'zones'}, for the archive: the caller takes it out before publishing.

    `energinet_state` is the `energinet` block of the last status.json: when
    it is given, Energinet is asked only as often as it allows (see
    ENERGINET_EVERY), and `energinet_state` of the result is the block for the
    next status.json, which the caller takes out. Without it (a backfill of the
    archive), Energinet is asked whenever ENTSO-E lacks a zone of Denmark."""
    if deadline is None:
        deadline = time.monotonic() + TOTAL_BUDGET_S
    now = now or utcnow()
    start, end = asked_window(now)
    mean_of = mean_day(now)

    gen = {
        'updated': now.isoformat(),
        'source': 'ENTSO-E Transparency Platform',
        'zones': {},
    }

    codes = [code for code in GEN_COUNTRIES + ['NO1', 'NO2', 'SE1', 'SE3', 'DK1', 'DK2']
             if ZONES.get(code, '')]
    jobs = []
    for code in codes:
        params = urllib.parse.urlencode({
            'securityToken': API_KEY,
            'documentType': 'A75',
            'processType': 'A16',
            'in_Domain': GEN_ZONES[code],
            'periodStart': start,
            'periodEnd': end,
        })
        jobs.append((code, code, f'{base}?{params}'))
    fetched = fetch_all('Generation', jobs, lambda text: read_generation(text, now, mean_of),
                        lambda got: (f"{len(got['mix'])} types, {sum(got['mix'].values()):.0f} MW, "
                                     f"{_data_of(got, now)}"), deadline)
    # Only while ENTSO-E answers for the other zones: a run that gets nothing from it publishes nothing.
    lacking = [code for code in ENERGINET_ZONES if code in codes and not fetched.get(code)]
    if lacking and any(fetched.values()):
        allowed, after = may_ask_energinet(energinet_state, now) if energinet_state is not None else (True, None)
        if allowed:
            log(f"  {'+'.join(lacking)}: no generation from ENTSO-E - asked of Energinet")
            found, outcome = generation_from_energinet(lacking, start, end, now, mean_of, deadline)
            fetched.update(found)
            if energinet_state is not None:
                gen['energinet_state'] = energinet_state_after(energinet_state, outcome, now)
        else:
            log(f"  {'+'.join(lacking)}: no generation from ENTSO-E - Energinet not asked before "
                f"{after:%H:%M} UTC (once an hour): kept from before")
    sources = {code: fetched[code].get('source') for code in codes if fetched.get(code)}
    if wind_solar is not None:
        wind_solar.update({code: fetched[code]['wind_solar'] for code in codes
                           if fetched.get(code) and fetched[code].get('wind_solar')})
        gen['wind_solar_sources'] = {code: source for code, source in sources.items()
                                     if source and code in wind_solar}      # taken out before publishing

    for code in codes:                   # same order as before, so the file keeps its zone order
        got = fetched.get(code)
        if got:
            gen['zones'][code] = generation_entry(got)

    for country, zone_codes in CONSOLIDATE.items():
        zone_data = [gen['zones'].get(zc) for zc in zone_codes if zc in gen['zones']]
        if not zone_data:
            continue
        if _incomplete(country, zone_codes, gen['zones']):
            continue
        merged_mix = {}
        for z in zone_data:
            for k, v in z.get('mix', {}).items():
                merged_mix[k] = merged_mix.get(k, 0) + v
        total = sum(merged_mix.values())
        renewable = sum(merged_mix.get(rt, 0) for rt in RENEWABLE_TYPES)
        gen['zones'][country] = {
            'mix': merged_mix,
            'total_mw': total,
            'renewable_pct': round((renewable / total) * 100, 1) if total > 0 else 0,
        }
        data_time = carry_over.oldest(z.get(DATA_TIME) for z in zone_data)
        if data_time:
            gen['zones'][country][DATA_TIME] = data_time     # as old as the oldest of its zones
        if any(sources.get(zc) == ENERGINET for zc in zone_codes):
            gen['zones'][country].update(energinet_fields({zc: sources.get(zc) for zc in zone_codes}))
        for zc in zone_codes:
            gen['zones'].pop(zc, None)
        print(f'  Consolidated generation {"+".join(zone_codes)} → {country}')

    for entry in gen['zones'].values():      # the countries of several zones added up first, from the values as they came
        rounded(entry)

    if mean_of is not None:
        found = {code: {mean_of: got['means']} for code, got in fetched.items() if got and got.get('means')}
        gen['day_mean'] = {'day': mean_of, 'zones': zone_means(found, mean_of, utcnow().isoformat(), sources)}
    return gen


def fetch_flows(base, deadline=None, now=None):
    """The flow of each corridor and the net flow of each pair. `now` is the
    instant they are of: the time of the run or, for backfill_archive.py, the
    end of a past day. In the first hours of a delivery day `day_mean` has the
    day before's means of the corridors, {'day', 'corridors'}, for the
    archive (see fetch_generation())."""
    if deadline is None:
        deadline = time.monotonic() + TOTAL_BUDGET_S
    now = now or utcnow()
    start, end = asked_window(now)
    mean_of = mean_day(now)

    flows = {
        'updated': now.isoformat(),
        'source': 'ENTSO-E Transparency Platform',
        'corridors': {},
        'net': {},
    }

    jobs = []
    for frm, to in FLOW_CORRIDORS:
        for link in flow_links(frm, to):
            from_eic = LINK_ZONES.get(link[0], '')
            to_eic = LINK_ZONES.get(link[1], '')
            if not from_eic or not to_eic:
                continue
            params = urllib.parse.urlencode({
                'securityToken': API_KEY,
                'documentType': 'A11',
                'in_Domain': to_eic,
                'out_Domain': from_eic,
                'periodStart': start,
                'periodEnd': end,
            })
            name = f'{frm}→{to}' + ('' if link == (frm, to) else f' ({link[0]}→{link[1]})')
            jobs.append((((frm, to), link), name, f'{base}?{params}'))
    fetched = fetch_all('Flow', jobs, lambda text: latest_flow(text, now, mean_of),
                        lambda got: (f"{got['latest']['mw']} MW, {len(got['values'])} points today, "
                                     f"{_data_of(got, now)}"), deadline)

    for frm, to in FLOW_CORRIDORS:       # same order as before, so the file keeps its corridor order
        parts = [fetched.get(((frm, to), link)) for link in flow_links(frm, to)]
        if not all(parts):
            if any(parts):
                print(f'  {frm}→{to}: only some of its links answered — not put together from part of the border')
            continue
        got = parts[0] if len(parts) == 1 else sum_flows(parts, now)
        if got:
            key = f'{frm}→{to}'
            flows['corridors'][key] = {
                'from': frm,
                'to': to,
                'latest': got['latest'],
                'values': got['values'],
                DATA_TIME: got[DATA_TIME],
                **licence_of(frm, to),
            }

    flows['net'] = net_flows(flows['corridors'])
    if mean_of is not None:
        fetched_at, means = utcnow().isoformat(), {}
        for frm, to in FLOW_CORRIDORS:
            parts = [fetched.get(((frm, to), link)) for link in flow_links(frm, to)]
            entry = corridor_mean([(part or {}).get('day') for part in parts], frm, to, fetched_at)
            if entry:
                means[f'{frm}→{to}'] = entry
        flows['day_mean'] = {'day': mean_of, 'corridors': means}
    return flows


# The licence of the flows. Physical flows (12.1.G) are on ENTSO-E's "List of data available for free re-use"
# (version of 18 October 2023, item 18), under CC BY 4.0, but the list leaves out "data provided by
# interconnectors Interconnexion France-Angleterre (interconnector between France and the United Kingdom) and
# Nemo Link (interconnector between Belgium and the United Kingdom)". The flow ENTSO-E gives for the whole of
# France-Great Britain is the sum of IFA, IFA2 and ElecLink (seen on 18 Nov 2026: 3067 MW at most, IFA up to
# 1019 of it), so it includes IFA's data and is not CC BY 4.0 as a whole. By the rule decided on 15 Nov 2026
# for ENTSO-E data outside that list, it stays in the file, with its source, and out of everything paid: its
# two corridors and its net flow say so (`license` source-terms and `license_note`), in the file and in the
# day means of the archive. The feed publishes no flow of Belgium-Great Britain (Nemo Link).
NOT_CC_BY_PAIRS = {
    'FR-GB': ('Not under CC BY 4.0: the flow of the France-Great Britain border includes data provided by the '
              'interconnector IFA (Interconnexion France-Angleterre), which ENTSO-E\'s list of data available for '
              'free re-use leaves out. The terms of the source apply.'),
}


def licence_of(frm, to):
    """What a corridor or a net flow between `frm` and `to` says of its licence: nothing for the flows under
    CC BY 4.0, `license` and `license_note` for a pair of NOT_CC_BY_PAIRS."""
    note = NOT_CC_BY_PAIRS.get('-'.join(sorted([frm, to])))
    return {'license': 'source-terms', 'license_note': note} if note else {}


def mark_licences(corridors):
    """Put the licence of NOT_CC_BY_PAIRS on the corridors of a file (a kept one too). Returns them."""
    for entry in corridors.values():
        if isinstance(entry, dict) and entry.get('from') and entry.get('to'):
            entry.update(licence_of(entry['from'], entry['to']))
    return corridors


def net_flows(corridors):
    """The `net` block: the net flow of each pair of zones, from the two
    corridors of the pair as they are in the file.

    A pair is as old as the older of its two corridors, in the time its data
    are for (data_time) and in the time they were obtained (fetched_at), and is
    marked carried_over when either of them was kept from an earlier run, so
    the number never looks fresher than what it was worked out from.

    A pair with neither of its corridors in the file is left out: it used to
    be written as a net flow of 0 MW, with no time, and the site showed that
    as a measurement (NO-SE, LT-SE, IT-ME and AL-MK, for which ENTSO-E has no
    data between the zones the feed asks for). A pair with one corridor is
    worked out from it, as before: the other direction counts as zero."""
    net = {}
    for frm, to in FLOW_CORRIDORS:
        pair = '-'.join(sorted([frm, to]))
        if pair in net:
            continue
        both = [corridors.get(f'{frm}→{to}'), corridors.get(f'{to}→{frm}')]
        if not any(both):
            continue
        fwd, rev = [(c or {}).get('latest', {}).get('mw', 0) for c in both]
        balance = fwd - rev
        entry = {
            'from': frm if balance >= 0 else to,
            'to': to if balance >= 0 else frm,
            'net_mw': abs(round(balance)),
        }
        data_time = carry_over.oldest(c.get(DATA_TIME) for c in both if c)
        if data_time:
            entry[DATA_TIME] = data_time
        fetched_at = carry_over.oldest(c.get(FETCHED_AT) for c in both if c)
        if fetched_at:
            entry[FETCHED_AT] = fetched_at
            if any(c and c.get(CARRIED_OVER) for c in both):
                entry[CARRIED_OVER] = True
        entry.update(licence_of(frm, to))
        net[pair] = entry
    return net


def fetch_omip(deadline=None):
    """Fetch OMIP settlement prices by scraping omip.pt."""
    print('Fetching OMIP forward curves...')

    def time_left():
        # Per-request timeout: 30 s, or whatever is left of the run's budget.
        return 30 if deadline is None else min(30, deadline - time.monotonic())

    headers = {
        'Accept': 'text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8',
        'Accept-Language': 'en-US,en;q=0.9',
        'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/125.0.0.0 Safari/537.36',
        'Cache-Control': 'no-cache',
    }

    urls = [
        'https://www.omip.pt/en',
        'https://www.omip.pt/en/plazo-hoy',
        'https://www.omip.pt/en/dados-mercado',
    ]

    html = None
    for url in urls:
        if time_left() <= 0:
            print('  Out of time')
            break
        print(f'  Trying: {url}')
        try:
            req = urllib.request.Request(url, headers=headers)
            with urllib.request.urlopen(req, timeout=time_left()) as r:
                html = r.read().decode('utf-8')
            if html and 'Settlement Price' in html:
                print(f'  Got HTML with settlement data ({len(html)} bytes)')
                break
            elif html:
                print(f'  Got HTML but no settlement data ({len(html)} bytes)')
                html = None
        except Exception as e:
            print(f'  Failed: {e}')

    if not html:
        for url in urls[:1]:
            if time_left() <= 0:
                break
            print(f'  Retry: {url}')
            try:
                req = urllib.request.Request(url, headers=headers)
                with urllib.request.urlopen(req, timeout=time_left()) as r:
                    html = r.read().decode('utf-8')
                if html and 'Settlement Price' in html:
                    print(f'  Got HTML with settlement data')
                    break
            except Exception as e:
                print(f'  Failed: {e}')

    if not html:
        print('  Could not reach omip.pt or no settlement data found')
        return None

    contracts = []
    today = datetime.now(timezone.utc).strftime('%Y-%m-%d')

    import re

    clean = re.sub(r'<[^>]+>', ' ', html)
    clean = re.sub(r'\s+', ' ', clean)
    clean = clean.replace('&middot;', '·').replace('&#183;', '·').replace('•', '·').replace('‧', '·')

    SEP = r'[\s·\-–—|/,;]+'

    # Pattern 1: label_hint € price Eur/MWh Settlement Price for <desc> Contract
    matches = re.findall(
        rf'([\w/\.\-]+(?:\s+[\w/\.\-]+){{0,2}})\s+€\s*(-?[\d.,]+){SEP}Eur/MWh{SEP}Settlement\s+Price\s+for\s+(.*?)\s+Contract',
        clean, re.IGNORECASE
    )

    # Pattern 2: ordem invertida
    if not matches:
        rev_matches = re.findall(
            rf'Settlement\s+Price\s+for\s+(.*?)\s+Contract.*?€\s*(-?[\d.,]+)',
            clean, re.IGNORECASE
        )
        matches = [('', price, desc) for desc, price in rev_matches]

    # Pattern 3: € perto de Settlement Price within 300 chars
    if not matches:
        for m in re.finditer(r'€\s*(-?[\d.,]+)', clean):
            price_str = m.group(1)
            context = clean[m.start():min(len(clean), m.start() + 300)]
            sm = re.search(r'Settlement\s+Price\s+for\s+(.*?)\s+Contract', context, re.IGNORECASE)
            if sm:
                matches.append(('', price_str, sm.group(1)))

    # Pattern 4: FTB blocks fallback
    if not matches:
        ftb_matches = re.findall(rf'FTB{SEP}([\w\s/\-]+?){SEP}€\s*(-?[\d.,]+)', clean)
        for label, price_str in ftb_matches:
            matches.append((label.strip(), price_str, f'Spain Power Base Futures {label.strip()}'))

    print(f'  Found {len(matches)} raw matches')

    for label_hint, price_str, desc in matches:
        try:
            price = float(price_str.replace(',', '.'))
        except ValueError:
            continue
        if price == 0:
            continue

        # Parse zone
        zone = 'SPEL'
        if re.search(r'Portugal|PTEL', desc, re.I): zone = 'PTEL'
        elif re.search(r'Germany|DEEL', desc, re.I): zone = 'DEEL'
        elif re.search(r'France|FREL', desc, re.I): zone = 'FREL'
        elif re.search(r'Gas|PVB', desc, re.I): zone = 'PVB'

        # Parse profile
        profile = 'base'
        if 'Peak' in desc: profile = 'peak'
        elif 'Solar' in desc: profile = 'solar'

        # Parse product type — mais específico primeiro
        product = 'unknown'
        if re.search(r'PPA\s*10', desc): product = 'PPA10Y'
        elif re.search(r'PPA\s*5', desc): product = 'PPA5Y'
        elif re.search(r'PPA\s*3', desc): product = 'PPA3Y'
        elif re.search(r'Year|YR-\d{2}', desc): product = 'year'
        elif re.search(r'Quarter|Q\d-\d{2}', desc): product = 'quarter'
        elif re.search(r'Semester|Season', desc): product = 'semester'
        elif re.search(r'Month|M\s+\w+-\d{2}', desc): product = 'month'
        elif re.search(r'\bBOM\b|\bBoM\b|Balance.of.Month', desc): product = 'bom'
        elif 'Weekend' in desc: product = 'weekend'
        elif 'Weekday' in desc: product = 'weekday'
        elif re.search(r'\bWeek\b|Wk\d+', desc): product = 'week'
        elif 'Day' in desc: product = 'day'

        # Extract label — label_hint primeiro (tem período real), depois desc
        label = ''
        for _src in [label_hint, desc]:
            lm = re.search(r'((?:Jan|Feb|Mar|Apr|May|Jun|Jul|Aug|Sep|Oct|Nov|Dec)-\d{2})', _src, re.I)
            if lm: label = lm.group(1); break
            lm = re.search(r'(Q[1-4]-\d{2})', _src)
            if lm: label = lm.group(1); break
            lm = re.search(r'(YR-\d{2})', _src, re.I)
            if lm: label = lm.group(1); break
            lm = re.search(r'((?:Win|Sum|Spr|Aut)-\d{2})', _src, re.I)
            if lm: label = lm.group(1); break
            lm = re.search(r'(WkDs\d+-\d{2})', _src, re.I)
            if lm: label = lm.group(1); break
            lm = re.search(r'(Wk\d+-\d{2})', _src, re.I)
            if lm: label = lm.group(1); break
            lm = re.search(r'(PPA\s*[\d/]+)', _src)
            if lm: label = lm.group(1); break

        # Deduplicate
        dup = False
        for c in contracts:
            if c['zone'] == zone and c['product'] == product and c['label'] == label and c['profile'] == profile:
                dup = True
                break
        if dup:
            continue

        contracts.append({
            'zone': zone,
            'profile': profile,
            'product': product,
            'label': label,
            'price': round(price, 2),
            'desc': desc.strip(),
        })

    # No debug file any more: data/omip-debug.txt put excerpts of OMIP's page in the public repository (until
    # 26 Nov 2026). What a run parsed is in its log.
    if not contracts:
        print(f'  No contracts parsed (HTML of {len(html)} characters; "Settlement Price" in it: '
              f'{"Settlement Price" in clean})')
        return None

    print(f'  → {len(contracts)} contracts parsed')

    date_match = re.search(r'for date (\d{4}-\d{2}-\d{2})', html)
    data_date = date_match.group(1) if date_match else today

    return {
        'updated': datetime.now(timezone.utc).isoformat(),
        'source': 'OMIP',
        'latest': {
            'date': data_date,
            'contracts': contracts,
        },
    }


def archive_snapshot(dataset, payload, day=None):
    """Write today's snapshot to data/archive/<dataset>-YYYY-MM-DD.json.

    Rolling 5-year history for the date filters on the Overview map (prices;
    generation, from which the frontend derives carbon intensity and renewable
    share) and on the Grid Monitor map (flows). Overwritten on every fetch.

    The date is the UTC day or, with `day`, that day: every snapshot is
    named after the delivery day it is in, which between 23:00 and midnight
    UTC (22:00 in summer) is already the next day. The prices were the first;
    the generation and the flows followed with the means of a day (see "The
    mean of a day"), so that the last instant of a day in course is never
    written over the means of the day before.
    """
    os.makedirs('data/archive', exist_ok=True)
    today_str = (day or utcnow()).strftime('%Y-%m-%d')
    archive_path = f'data/archive/{dataset}-{today_str}.json'
    try:
        write_json(archive_path, payload, separators=(',', ':'))
        print(f'Archived to {archive_path}')
    except OSError as e:
        print(f'  Warning: could not write archive: {e}')


def refresh_archive_index():
    """Prune the archive and rebuild data/archive_index.json."""
    os.makedirs('data/archive', exist_ok=True)

    # ── Unified cleanup: delete archive files older than ~5 years (1830 days).
    # Applies to spot-prices-*.json, generation-mix-*.json and cross-border-flows-*.json.
    try:
        cutoff = (utcnow() - timedelta(days=1830)).strftime('%Y-%m-%d')
        removed = 0
        for fname in os.listdir('data/archive'):
            if not fname.endswith('.json'):
                continue
            # Extract YYYY-MM-DD from any known prefix
            date_part = None
            for prefix in ('spot-prices-', 'generation-mix-', 'cross-border-flows-'):
                if fname.startswith(prefix):
                    date_part = fname[len(prefix):-len('.json')]
                    break
            if date_part and len(date_part) == 10 and date_part < cutoff:
                os.remove(os.path.join('data/archive', fname))
                removed += 1
        if removed:
            print(f'Cleaned up {removed} archive file(s) older than ~5 years')
    except OSError as e:
        print(f'  Warning: archive cleanup failed: {e}')

    # ── Build archive index — one source of truth for which dates are
    # actually available per dataset. Frontend date pickers fetch this index
    # to know what to allow / disallow / snap to. Avoids the situation where
    # a date is within the 5-year window but the file was never written
    # (failed fetch, gap in backfill, etc.).
    try:
        from collections import defaultdict
        index = defaultdict(list)
        for fname in os.listdir('data/archive'):
            if not fname.endswith('.json'):
                continue
            for prefix in ('spot-prices-', 'generation-mix-', 'cross-border-flows-'):
                if fname.startswith(prefix):
                    date_part = fname[len(prefix):-len('.json')]
                    if len(date_part) == 10:
                        # dataset key without trailing dash
                        index[prefix[:-1]].append(date_part)
                    break
        # Sort each dataset's date list ascending (chronological)
        index_sorted = {k: sorted(v) for k, v in index.items()}
        index_payload = {
            'updated': utcnow().isoformat(),
            'datasets': index_sorted,
        }
        write_json('data/archive_index.json', index_payload, separators=(',', ':'))
        counts = ', '.join(f'{k}={len(v)}' for k, v in index_sorted.items())
        print(f'Wrote archive_index.json ({counts})')
    except OSError as e:
        print(f'  Warning: archive index write failed: {e}')


def update_forward_curves(deadline=None):
    """Scrape OMIP and write data/forward-curves.json (kept as it is when the
    scrape returns nothing)."""
    try:
        omip = fetch_omip(deadline)
        omip_count = len(omip['latest']['contracts']) if omip and omip.get('latest') else 0

        existing_fc = {}
        if os.path.exists('data/forward-curves.json'):
            try:
                with open('data/forward-curves.json') as f:
                    existing_fc = json.load(f)
            except Exception:
                pass

        if omip_count > 0:
            omip['history'] = existing_fc.get('history', [])
            today_str = datetime.now(timezone.utc).strftime('%Y-%m-%d')
            if not any(h.get('date') == today_str for h in omip['history']):
                year_prices = {}
                for c in omip['latest']['contracts']:
                    if c.get('product') == 'year' and c.get('profile') == 'base':
                        year_prices[c['zone']] = c['price']
                if year_prices:
                    omip['history'].append({'date': today_str, **year_prices})
                    omip['history'] = omip['history'][-365:]

            write_json('data/forward-curves.json', omip, separators=(',', ':'))
            print(f'Saved forward-curves.json ({omip_count} contracts, {len(omip["history"])} history points)')
        elif existing_fc:
            print(f'OMIP scraper returned no data, keeping existing forward-curves.json')
    except Exception as e:
        print(f'  OMIP update failed: {type(e).__name__}: {e}')


# Zones whose generation ENTSO-E has stopped publishing, with no notice of its
# own: generation-mix.json says so, in a block `missing` after `zones`, for as
# long as the zone is not in the file. When ENTSO-E publishes it again, the
# zone comes back and the note goes away, by themselves.
MISSING_GENERATION = {
    'MK': {
        'since': '2026-12-11',
        'note': ('Note of EUPowerData (no notice from the source): ENTSO-E has published no actual generation per '
                 'production type for North Macedonia since 11 Dec 2026 (the last hour it has is 23:00 to 24:00 on '
                 '10 Dec, Brussels time; seen on 14 Dec 2026, asking every 15 minutes since). North Macedonia is '
                 'left out of this file until ENTSO-E publishes it again, and then comes back by itself.'),
    },
}


def missing_generation(zones):
    """The `missing` block of generation-mix.json: the zones of
    MISSING_GENERATION that are not in `zones`; None when there are none."""
    found = {code: dict(entry) for code, entry in MISSING_GENERATION.items() if code not in zones}
    return found or None


def publish(doc, key, path, order, dataset):
    """Write one of the three files and its archive snapshot: the entries this
    run obtained plus the ones kept from before, for as long as the file's rule
    allows (see carry_over.py).

    Returns how many entries came from this run. With none, nothing is written:
    the published file, its `updated` included, stays exactly as it was."""
    fresh = doc[key]
    name = os.path.basename(path)
    if not fresh:
        print(f'Nothing obtained in this run: {name} is left exactly as it was')
        return 0

    rule = carry_over.RULES[path]
    entries, kept, dropped = carry_over.merge(fresh, load_json(path), key, order, doc['updated'], rule)
    doc[key] = entries
    if key == 'corridors':
        mark_licences(entries)               # a corridor kept from before this rule too
        doc['net'] = net_flows(entries)      # over what the file shows, kept corridors included
    if dataset == 'generation-mix':
        doc.pop('missing', None)
        missing = missing_generation(entries)
        if missing:
            doc['missing'] = missing
    write_json(path, doc, separators=(',', ':'))
    print(f'Saved {name} ({len(entries)} {key}: {len(fresh)} from this run, '
          f'{len(kept)} {rule.kept})')
    if kept:
        print('  Kept, not obtained in this run: ' + ', '.join(f'{n} (from {t})' for n, t in kept))
    if dropped:
        print(f'  Left out, {rule.dropped}: ' + ', '.join(f'{n} ({t})' for n, t in dropped))

    # The archive follows what is published. The zones fetch_gb.py fills in
    # were never part of it, and stay out.
    snapshot = doc
    if key == 'zones':
        snapshot = dict(doc, zones={n: e for n, e in entries.items() if n not in ELEXON_ZONES})
        if dataset == 'spot-prices':
            snapshot['zones'] = for_the_archive(snapshot['zones'])
    # Filed under the delivery day they are of (the generation and the flows: the day in course).
    archive_snapshot(dataset, snapshot, carry_over.delivery_day(doc['updated']))
    return len(fresh)


def keep_price_intervals(found, day):
    """Keep the day's prices at the market's own resolution (price_intervals.py),
    from which the hours of negative, zero and low prices are counted. After
    spot-prices.json is published, and never the reason a run fails."""
    try:
        import price_intervals
        count = price_intervals.save(found, day, utcnow())
        if count:
            print(f'Kept the prices of {day:%d %b} at the market\'s resolution for {count} zones ({price_intervals.PATH})')
    except Exception as e:  # noqa: BLE001
        print(f'  Prices at the market\'s resolution not kept: {type(e).__name__}: {e}')


def keep_wind_solar(found, sources=None):
    """Keep the day's series of solar and wind that the generation answers had
    (wind_solar_actual.py), with the zones that came from Energinet. After the
    generation mix is published, and never the reason a run fails."""
    try:
        import wind_solar_actual
        count = wind_solar_actual.save(found, utcnow(), sources=sources)
        if count:
            print(f'Kept the wind and solar series of the day for {count} zones ({wind_solar_actual.PATH})')
    except Exception as e:  # noqa: BLE001
        print(f'  Wind and solar series not kept: {type(e).__name__}: {e}')


# When a run gets nothing from ENTSO-E (it refuses every request: HTTP 401, 403, 429 or 5xx; or does not answer),
# the files are left as they are and the run ends with a warning, not a failure: such refusals pass by themselves
# (26 Nov 2026 at 18:07 and 27 Nov at 22:52, HTTP 403 to every request, the next run had data again), and a failed
# run sends an e-mail. It fails only when the last data from ENTSO-E are older than this, so that a wrong token or
# a long block does not go unseen.
NO_DATA_ALERT_AFTER = timedelta(hours=2)
ENTSOE_FILES = ('data/spot-prices.json', 'data/generation-mix.json', 'data/cross-border-flows.json')


def last_entsoe_data(paths=ENTSOE_FILES):
    """When the last run that got data from ENTSO-E got them: the latest `updated` of the three files (a file none of
    whose entries a run obtained is not rewritten, so its `updated` stays that of its last data). None if unknown."""
    times = [carry_over.parse_time((load_json(path) or {}).get('updated')) for path in paths]
    times = [t for t in times if t is not None]
    return max(times) if times else None


def nothing_from_entsoe(reason, now=None, paths=ENTSOE_FILES):
    """The exit code of a run that got nothing from ENTSO-E: 0, with a warning, while the last data are at most
    NO_DATA_ALERT_AFTER old; 1, with an error, when they are older or cannot be told."""
    now = now or utcnow()
    last = last_entsoe_data(paths)
    if last is not None and last > now + timedelta(minutes=10):
        last = None                      # a time in the future (a wrong clock, an edit by hand): it cannot be told
    if last is not None and now - last <= NO_DATA_ALERT_AFTER:
        minutes = int((now - last).total_seconds() // 60)
        print(f'::warning::{reason}. The files are left as they were: the last data from ENTSO-E are of '
              f'{last:%Y-%m-%d %H:%M} UTC, {minutes} minutes ago (the run fails only when they are over '
              f'{int(NO_DATA_ALERT_AFTER.total_seconds() // 3600)} hours old)')
        return 0
    age = f'{(now - last).total_seconds() / 3600:.1f} hours old' if last is not None else 'of an unknown time'
    print(f'::error::{reason}, and the last data from ENTSO-E are {age}: over '
          f'{int(NO_DATA_ALERT_AFTER.total_seconds() // 3600)} hours without data')
    return 1


def write_status(status, run_started):
    """status.json: the run's outcome plus, for each of the three files as they
    are published now, how many entries it has, how many of them this run
    obtained and how many are from earlier runs."""
    # When Energinet and the late means were last asked, after the counts: a run
    # that did not ask keeps the blocks it had.
    previous = load_json('data/status.json') or {}
    kept = {name: status.pop(name, None) or previous.get(name) for name in (ENERGINET_STATE, LATE_MEANS_STATE)}
    counts = carry_over.published_counts(run_started)
    for existing in ('prices_zones', 'generation_zones', 'flow_corridors'):
        status[existing] = counts[existing]
    status['run_started'] = run_started.isoformat()
    status.update(counts)
    status.update({name: block for name, block in kept.items() if block})
    write_json('data/status.json', status, indent=2)


def main():
    try:
        sys.stdout.reconfigure(line_buffering=True)   # show progress while running
    except (AttributeError, ValueError):
        pass

    if not API_KEY:
        print('ERROR: ENTSOE_API_KEY not set')
        return 1

    started = time.monotonic()
    run_started = utcnow()
    run_deadline = started + TOTAL_BUDGET_S
    os.makedirs('data', exist_ok=True)

    # OMIP is a different site: fetch it alongside ENTSO-E, so neither waits for
    # the other. The thread writes forward-curves.json itself when it is done.
    omip_thread = threading.Thread(target=update_forward_curves, args=(run_deadline,), daemon=True)
    omip_thread.start()

    def wait_for_omip():
        omip_thread.join(max(0.0, run_deadline + GRACE_S - time.monotonic()))
        if omip_thread.is_alive():
            print('OMIP did not finish within the time budget — forward-curves.json left as it was')

    print('Finding working ENTSO-E endpoint...')
    base = find_working_endpoint(run_deadline)
    if not base:
        print('ERROR: ENTSO-E is refusing the API key — nothing was asked for')
        write_status({'status': 'error', 'time': utcnow().isoformat()}, run_started)
        wait_for_omip()
        return nothing_from_entsoe('ENTSO-E refused the API key (HTTP 401 or 429) - nothing was asked for')

    print(f'\nUsing endpoint: {base}\n')

    # Each dataset gets a share of the time still left, in proportion to its
    # number of requests. One that finishes early leaves its time to the next.
    requests_left = [len(ZONES), len(GEN_COUNTRIES) + 6, sum(len(flow_links(*pair)) for pair in FLOW_CORRIDORS)]

    def next_deadline():
        now = time.monotonic()
        share = requests_left[0] / sum(requests_left)
        requests_left.pop(0)
        return now + max(0.0, run_deadline - now) * share

    # Every file is written as soon as its dataset is done, so a run that is
    # cut short keeps whatever it had already fetched. A zone or corridor that
    # did not answer keeps what was published before, for a while (see carry_over.py).
    print('Fetching day-ahead prices...')
    intervals = {}
    prices = fetch_prices(base, next_deadline(), intervals)
    print(f"  → {len(prices['zones'])} zones\n")
    zone_count = publish(prices, 'zones', 'data/spot-prices.json', PRICE_ORDER, 'spot-prices')
    if zone_count > 0:
        refresh_archive_index()
    keep_price_intervals(intervals, carry_over.delivery_day(prices['updated']))

    print('\nFetching generation mix...')
    wind_solar = {}
    energinet_state = (load_json('data/status.json') or {}).get(ENERGINET_STATE) or {}
    gen = fetch_generation(base, next_deadline(), wind_solar, energinet_state=energinet_state)
    energinet_state = gen.pop('energinet_state', energinet_state)
    gen_means = gen.pop('day_mean', None)
    wind_solar_sources = gen.pop('wind_solar_sources', None)
    print(f"  → {len(gen['zones'])} zones\n")
    gen_count = publish(gen, 'zones', 'data/generation-mix.json', GEN_ORDER, 'generation-mix')
    if gen_means and gen_means['zones']:
        archive_day_means('generation-mix', gen_means['day'], gen_means['zones'], utcnow().isoformat())
    if gen_count > 0:
        refresh_archive_index()
    keep_wind_solar(wind_solar, wind_solar_sources)

    print('\nFetching cross-border flows...')
    flows = fetch_flows(base, next_deadline())
    flow_means = flows.pop('day_mean', None)
    print(f"  → {len(flows['corridors'])} corridors\n")
    flow_count = publish(flows, 'corridors', 'data/cross-border-flows.json', FLOW_ORDER, 'cross-border-flows')
    if flow_means and flow_means['corridors']:
        archive_day_means('cross-border-flows', flow_means['day'], flow_means['corridors'], utcnow().isoformat())

    late_state = (load_json('data/status.json') or {}).get(LATE_MEANS_STATE)
    if gen_count > 0:                        # only while ENTSO-E answers
        print()
        late_state = complete_late_means(base, utcnow(), late_state, run_deadline)
    # Also when a dataset came back empty: the cleanup and the index do not depend on it.
    refresh_archive_index()

    wait_for_omip()

    write_status({'status': 'ok', 'endpoint': base, 'time': utcnow().isoformat(),
                  **({ENERGINET_STATE: energinet_state} if energinet_state else {}),
                  **({LATE_MEANS_STATE: late_state} if late_state else {})}, run_started)

    print(f'\nDone in {time.monotonic() - started:.0f}s')
    # With nothing at all from ENTSO-E: a warning, and a failure only after NO_DATA_ALERT_AFTER without data.
    if zone_count or gen_count or flow_count:
        return 0
    return nothing_from_entsoe('ENTSO-E gave nothing in this run (every request refused or unanswered)')


if __name__ == '__main__':
    sys.exit(main())
