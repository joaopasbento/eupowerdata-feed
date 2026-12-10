#!/usr/bin/env python3
"""fetch_transfer_capacity.py - the day-ahead forecast capacity of each border.

Writes data/transfer-capacity.json: for each corridor of the Grid Monitor that
ENTSO-E publishes it for, and in each direction, the forecast cross-zonal
capacity of the delivery day in course and of the next one, interval by
interval, in MW. The site divides the flow of cross-border-flows.json by it to
show how much of a border is in use.

The source is ENTSO-E item 11.1.A, "forecasted cross-zonal capacity",
day-ahead (documentType A61, contract_MarketAgreement.Type A01). It is item 8.1
of ENTSO-E's "List of data available for free re-use" (version of 18 October
2023), so the block is under CC BY 4.0 and says how to credit it. The two
directions of a border are two requests, as for the flows.

Which corridors. Only those that answered in a test of every corridor of the
flows, for 18 Nov 2026 (asked on 10 Dec 2026): CORRIDORS below, 52 of the 104,
France-Great Britain left out for its licence (GB_LEFT_OUT). The borders
inside the flow-based regions (Core: France-Germany, Germany-Austria,
Germany-Poland, Austria-Hungary and the others of Central Europe; Nordic:
Norway, Sweden, Finland, Denmark with its neighbours to the north, the Baltic
states, Slovenia-Croatia) have no capacity of their own and get no answer, and
neither do Norway-Great Britain and North Macedonia-Albania: they are left out,
and the site shows their flow without a percentage. No value is ever written
by hand here: a border ENTSO-E has nothing for is not in the file.

Each corridor is asked for the zones its flow is asked for (fetch_entsoe.py,
flow_links), so the capacity and the flow are of the same border: Italy's
northern borders by its North zone, Italy-Montenegro by the Centre-South zone
the cable lands in, Germany-Denmark by DK1.

When. The day-ahead capacity is published the day before, ahead of the
day-ahead market (SDAC closes at 12:00 Brussels time). From 12:00 Brussels
time a corridor that does not yet have the next day is asked for, once: today
and tomorrow in one request. Before 12:00, only a corridor without today is
asked for. A corridor asked for and not given what it lacked is asked again
an hour later, not before. So each corridor is asked for once a day, unless
ENTSO-E fails to answer.

A request that fails keeps what was published (the feed's rule for kept
values, carry_over.py): the corridor keeps its days, with the time they were
obtained and the mark carried_over. Days before today are taken out; a
corridor left with none is dropped. A run that obtains nothing and has nothing
to take out leaves the file exactly as it was.

    {updated, data_time, timezone,
     forecast_capacity: {license, source, attribution,
       corridors: {"PT→ES": {from, to, out_domain, in_domain,
           days: {"2026-11-18": {start, step_minutes, mw: [...]}},
           data_time, fetched_at[, carried_over]}},
       asked: {"PT→ES": time}}}

`start` is the first instant of the delivery day (midnight on the market's
clock, in UTC) and `mw` has one value for each interval of `step_minutes`
from there on, as ENTSO-E gives them (60 minutes on most borders, 15 between
Spain and France and between Germany and Denmark). Serbia-Kosovo is 0 MW
each way: ENTSO-E's figure, published as it is; null where it has none.
The interval a moment falls in is floor((moment - start) / step_minutes).
`data_time` is the start of the last interval that has a value; `asked` the
time each corridor was last asked for.
"""

import os
import sys
from datetime import datetime, timedelta, timezone
from xml.etree import ElementTree as ET

import carry_over
from feed_common import (
    CC_BY, DATA_TIME, FETCHED_AT, HOURLY, Budget, entsoe_answer, entsoe_ask, http_get, iso, latest,
    load_json, carry, parse_time, period_intervals, write_json_if_changed,
)
from fetch_entsoe import LINK_ZONES, flow_links

OUT_PATH = 'data/transfer-capacity.json'
BLOCK = 'forecast_capacity'
BUDGET_S = float(os.environ.get('TRANSFER_CAPACITY_BUDGET_SECONDS', '60'))
SOURCE = ('ENTSO-E Transparency Platform: forecasted cross-zonal capacity, day-ahead '
          '(Regulation (EU) No 543/2013, Article 11.1.a; documentType A61, contract A01)')
ATTRIBUTION = 'Source: ENTSO-E Transparency Platform (transparency.entsoe.eu), licensed under CC BY 4.0'
PUBLISHED_FROM = 12          # the hour, on the market's clock, from which tomorrow's capacity is asked for

# The corridors of the flows that ENTSO-E gave a day-ahead capacity for, in both
# directions, in the test of 10 Dec 2026 (for 18 Nov 2026), in the order of the flows.
# France-Great Britain answered too, but is left out: see GB_LEFT_OUT.
CORRIDORS = [
    ('PT', 'ES'), ('ES', 'PT'), ('ES', 'FR'), ('FR', 'ES'),
    ('DE', 'NL'), ('NL', 'DE'), ('FR', 'IT'), ('IT', 'FR'), ('NL', 'BE'), ('BE', 'NL'),
    ('DE', 'DK'), ('DK', 'DE'),
    ('RO', 'BG'), ('BG', 'RO'), ('BG', 'GR'), ('GR', 'BG'),
    ('SI', 'IT'), ('IT', 'SI'), ('RS', 'HU'), ('HU', 'RS'), ('RS', 'RO'), ('RO', 'RS'),
    ('RS', 'BG'), ('BG', 'RS'), ('ME', 'IT'), ('IT', 'ME'),
    ('MK', 'BG'), ('BG', 'MK'), ('MK', 'GR'), ('GR', 'MK'), ('AL', 'GR'), ('GR', 'AL'),
    ('HR', 'RS'), ('RS', 'HR'), ('HR', 'BA'), ('BA', 'HR'), ('RS', 'BA'), ('BA', 'RS'),
    ('RS', 'ME'), ('ME', 'RS'), ('RS', 'MK'), ('MK', 'RS'), ('RS', 'XK'), ('XK', 'RS'),
    ('BA', 'ME'), ('ME', 'BA'), ('ME', 'AL'), ('AL', 'ME'), ('MK', 'XK'), ('XK', 'MK'),
    ('AL', 'XK'), ('XK', 'AL'),
]

# France-Great Britain is three cables: IFA, IFA2 and ElecLink. The capacity ENTSO-E
# gives for the whole border is their sum (3028 MW on 18 Nov 2026: 1000 of IFA, 1014
# of IFA2, 1014 of ElecLink), and ENTSO-E's list of data free to reuse leaves out
# "data provided by interconnectors Interconnexion France-Angleterre [...] and Nemo
# Link". The border's figure is not CC BY 4.0 as a whole, so it is not in this block.
# Norway-Great Britain (North Sea Link) has no forecast capacity at all.
GB_LEFT_OUT = [('FR', 'GB'), ('GB', 'FR')]


def name_of(frm, to):
    """A corridor's key, as in cross-border-flows.json."""
    return f'{frm}→{to}'


def zones_of(frm, to):
    """(out_Domain, in_Domain) a corridor is asked for: the zones of its flow."""
    links = flow_links(frm, to)
    if len(links) != 1:
        raise ValueError(f'{frm}→{to} is asked for as {len(links)} borders; a capacity is of one')
    a, b = links[0]
    return LINK_ZONES[a], LINK_ZONES[b]


def _days(now):
    """(today, tomorrow) on the market's clock."""
    today = carry_over.delivery_day(now)
    return today, today + timedelta(days=1)


def wanted_day(now):
    """The day a corridor must have by now: tomorrow from PUBLISHED_FROM, today before."""
    today, tomorrow = _days(now)
    return tomorrow if now.astimezone(carry_over.MARKET_TZ).hour >= PUBLISHED_FROM else today


def plan(previous, now):
    """The (name, label, params) requests of this run."""
    today, tomorrow = _days(now)
    wanted = wanted_day(now).isoformat()
    corridors, asked = _corridors(previous), _asked(previous)
    start, end = carry_over.day_bounds(today)[0], carry_over.day_bounds(tomorrow)[1]
    jobs = []
    for frm, to in CORRIDORS:
        name = name_of(frm, to)
        entry = corridors.get(name) or {}
        if wanted in (entry.get('days') or {}) and not entry.get('carried_over'):
            continue
        last = parse_time(asked.get(name))
        if last is not None and timedelta(0) <= now - last < HOURLY:
            continue
        out_domain, in_domain = zones_of(frm, to)
        jobs.append((name, f'{name} A61', {
            'documentType': 'A61', 'contract_MarketAgreement.Type': 'A01',
            'out_Domain': out_domain, 'in_Domain': in_domain,
            'periodStart': start.strftime('%Y%m%d%H%M'), 'periodEnd': end.strftime('%Y%m%d%H%M'),
        }))
    return jobs


def read_capacity(xml, out_domain, in_domain):
    """{delivery day: {start, step_minutes, mw}} of an A61 answer, for the
    series of the direction asked for. A day is built on the intervals of its
    own clock: an interval the answer has no value for is null."""
    root = ET.fromstring(xml)
    values, steps = {}, {}
    for series in root.findall('.//{*}TimeSeries'):
        if (series.findtext('{*}out_Domain.mRID') or '').strip() != out_domain:
            continue
        if (series.findtext('{*}in_Domain.mRID') or '').strip() != in_domain:
            continue
        variable = (series.findtext('{*}curveType') or 'A03').strip() == 'A03'
        for period in series.findall('{*}Period'):
            intervals = list(period_intervals(period, 'quantity', variable))
            if len(intervals) >= 2:
                step = intervals[1][0] - intervals[0][0]
            elif intervals:
                end = parse_time(period.findtext('{*}timeInterval/{*}end'))
                step = (end - intervals[0][0]) if end else None
            else:
                continue
            if not step:
                continue
            for moment, value in intervals:
                day = carry_over.delivery_day(moment)
                steps.setdefault(day, step)
                if steps[day] != step:
                    continue                    # a day is of one step; a second resolution is left out
                values.setdefault(day, {})[moment] = value
    days = {}
    for day, found in values.items():
        step = steps[day]
        start, end = carry_over.day_bounds(day)
        count = int((end - start) / step)
        mw = [found.get(start + step * i) for i in range(count)]
        mw = [None if v is None else (int(v) if float(v).is_integer() else v) for v in mw]
        if any(v is not None for v in mw):
            days[day.isoformat()] = {'start': iso(start), 'step_minutes': int(step.total_seconds() // 60), 'mw': mw}
    return days


def last_time(days):
    """The start of the last interval with a value, over some days, as ISO."""
    best = None
    for day in days.values():
        start = parse_time(day.get('start'))
        step = timedelta(minutes=day.get('step_minutes') or 0)
        for i, value in enumerate(day.get('mw') or []):
            if value is not None and start is not None and step:
                moment = start + step * i
                best = moment if best is None or moment > best else best
    return iso(best) if best else None


def _corridors(doc):
    found = ((doc or {}).get(BLOCK) or {}).get('corridors')
    return {k: v for k, v in found.items() if isinstance(v, dict)} if isinstance(found, dict) else {}


def _asked(doc):
    found = ((doc or {}).get(BLOCK) or {}).get('asked')
    return dict(found) if isinstance(found, dict) else {}


def _current(entry, today):
    """A published entry with the days before today taken out, or None when none is left."""
    days = {d: v for d, v in (entry.get('days') or {}).items() if d >= today.isoformat()}
    if not days:
        return None
    return {**entry, 'days': days, DATA_TIME: last_time(days)}


def main(now=None, get=http_get, budget=None, interval=0.25):
    now = now or datetime.now(timezone.utc)
    stamp = iso(now)
    today, tomorrow = _days(now)
    previous = load_json(OUT_PATH)
    jobs = plan(previous, now)
    print(f'Transfer capacity: {len(jobs)} requests (corridors without {wanted_day(now)}), '
          f'days {today} and {tomorrow}')
    answers = {}
    if jobs:
        answers = {key: entsoe_answer(response)
                   for key, response in entsoe_ask(jobs, budget or Budget(BUDGET_S), get=get, interval=interval,
                                                   label='Transfer capacity').items()}

    before = {}
    for name, entry in _corridors(previous).items():
        current = _current(entry, today)
        if current is not None:
            before[name] = current

    asked = {name: when for name, when in _asked(previous).items()
             if name in {name_of(*pair) for pair in CORRIDORS}}
    obtained, failed = {}, set()
    for frm, to in CORRIDORS:
        name = name_of(frm, to)
        if name not in answers:
            continue                                               # not due, or no time for it
        answer = answers[name]
        asked[name] = stamp
        if answer.problem is not None:
            print(f'  {name}: {answer.problem}')
            failed.add(name)
            continue
        out_domain, in_domain = zones_of(frm, to)
        days = {}
        for document in answer.documents:
            try:
                days.update(read_capacity(document, out_domain, in_domain))
            except ET.ParseError:
                pass
        days = {d: v for d, v in days.items() if d in (today.isoformat(), tomorrow.isoformat())}
        if not days:
            print(f'  {name}: no capacity for {today} or {tomorrow}')
            if name in before:
                failed.add(name)
            continue
        merged = {**(before.get(name) or {}).get('days', {}), **days}
        obtained[name] = {'from': frm, 'to': to, 'out_domain': out_domain, 'in_domain': in_domain,
                          'days': dict(sorted(merged.items())), DATA_TIME: last_time(merged)}
        print(f"  {name}: {', '.join(sorted(days))}")

    corridors, held, _dropped = carry(before, obtained, failed, stamp, lambda name, entry: True)
    if held:
        print('  Kept, not obtained in this run: ' + ', '.join(held))
    order = [name_of(*pair) for pair in CORRIDORS]
    corridors = {name: corridors[name] for name in order if name in corridors}
    if not corridors and not _corridors(previous):
        print(f'Nothing to publish: {OUT_PATH} is left as it was')
        return 1 if jobs else 0

    doc = {
        'updated': stamp,
        DATA_TIME: latest(entry.get(DATA_TIME) for entry in corridors.values()),
        'timezone': 'Europe/Brussels',
        BLOCK: {
            'license': CC_BY,
            'source': SOURCE,
            'attribution': ATTRIBUTION,
            'corridors': corridors,
            'asked': {name: asked[name] for name in order if name in asked},
        },
    }
    if not jobs and _corridors(previous) == corridors:
        print(f'Nothing to ask for and no day to take out: {OUT_PATH} is left exactly as it was')
        return 0
    write_json_if_changed(OUT_PATH, doc, separators=(',', ':'))
    print(f'Wrote {OUT_PATH}: {len(corridors)} corridors ({len(obtained)} from this run)')
    return 0


if __name__ == '__main__':
    sys.exit(main())
