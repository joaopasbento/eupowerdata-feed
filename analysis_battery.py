"""analysis_battery.py - what a battery could have earned in the day-ahead market, day by day.

A simple, comparable yardstick for the Pro plan: the price spread of each delivery day and the most a
1 MW battery of 1, 2 or 4 hours could have earned on that day's day-ahead prices, if it had known them in
advance (they are known the day before, at the auction). It is an upper bound, not a forecast: no
intraday or balancing markets, no fees, no degradation, no forecast error. Its value is in comparing
zones, years and durations on the same footing.

The rules, the same for every zone and day:

  - The battery starts the day empty and ends it empty, so that days do not depend on one another.
  - It charges or discharges whole intervals of the day at full power (1 MW), or stays idle; it never
    does both in the same interval.
  - At most one cycle a day: it charges at most H hours' worth (K = H * 60 / step_minutes intervals),
    and it only discharges what it has charged before (at every moment the intervals discharged so far
    are no more than those charged so far), so it discharges exactly as many intervals as it charged.
  - Round-trip efficiency 85 %, applied on discharge: revenue = 0.85 x sum(price x MWh discharged)
    - sum(price x MWh charged). Negative prices pay the battery to charge.

The optimum is found exactly, by dynamic programming over the intervals of the day with the state
(intervals charged so far, intervals held = charged - discharged): O(n * K^2) a day, a few milliseconds
for an hourly day and some more for a quarter-hourly one. One pass with the largest K answers the three
durations, since the states that charged at most K' intervals are never influenced by the larger limit.

A day is computed at the resolution the price history has for it (60 or 15 minutes), never a mix: from
1 October 2025 most zones are by the quarter-hour, which lets the battery pick shorter, sharper peaks, so
the revenue of the same prices can be a little higher at 15 minutes. The monthly and yearly rows say how
many of their days were of each kind.

Recomputing twelve years of quarter-hours in pure Python on every daily run would be wasteful, so
`build` reuses the daily rows of the zone's previous file for the days older than REUSE_DAYS before the
last day, when the previous file was made with the same method and its row has the same date and
step_minutes; the newer days, where the price history may still be corrected, are always recomputed.
The monthly and yearly totals are added up from the rounded daily values, so a run that reuses rows and
one that recomputes everything write the same file.
"""

from datetime import date, timedelta

from analysis_common import frame, rounded, table

ANALYSIS = 'battery'
DURATIONS = (1, 2, 4)
EFFICIENCY = 0.85
REUSE_DAYS = 40
SUMMARY_DAYS = 365

METHOD = (
    'Theoretical day-ahead revenue of a 1 MW battery of 1, 2 and 4 hours, with the day\'s prices known in '
    'advance (perfect foresight). Each delivery day (Europe/Brussels) on its own: the battery starts and ends '
    'the day empty, charges or discharges whole intervals at 1 MW (or stays idle), charges at most its '
    'duration\'s worth (one cycle a day) and only discharges what it charged before. Round-trip efficiency '
    '85 %, applied on discharge: revenue = 0.85 x sum(price x MWh discharged) - sum(price x MWh charged). '
    'Solved exactly by dynamic programming, at the resolution of the day in the price history (60 or 15 '
    'minutes, never mixed). No fees, intraday or balancing markets, or degradation: an upper bound for '
    'comparison. spread = highest minus lowest price of the day (EUR/MWh); revenues in EUR/MW, per day in '
    'the daily table and summed over the days in the monthly and yearly tables; mean_spread is the mean of '
    'the daily spreads.'
)

DAILY_FIELDS = ['date', 'step_minutes', 'spread', 'revenue_1h', 'revenue_2h', 'revenue_4h']
PERIOD_FIELDS = ['days', 'days_hourly', 'days_quarter', 'revenue_1h', 'revenue_2h', 'revenue_4h', 'mean_spread']
RANKING_FIELDS = ['period', 'duration_h', 'rank', 'zone', 'revenue', 'days']


def revenues(prices, step_minutes, durations=DURATIONS, efficiency=EFFICIENCY):
    """{duration_h: best revenue in EUR/MW} of one day's prices, exactly.

    best[c][h] is the best cash so far (in price units, before multiplying by the MWh of an interval)
    with c intervals charged and h of them still held. Each interval the battery idles, charges (c+1,
    h+1, pays the price) or discharges (h-1, earns efficiency x price). The answer for a limit of K
    intervals is the best state that ends empty (h = 0) having charged at most K."""
    energy = step_minutes / 60
    limits = {d: int(d * 60 // step_minutes) for d in durations}
    kmax = max(limits.values())
    unreachable = float('-inf')
    best = [[unreachable] * (c + 1) for c in range(kmax + 1)]
    best[0][0] = 0.0
    for price in prices:
        buy, sell = -price, efficiency * price
        new = [row[:] for row in best]
        for c in range(1, kmax + 1):
            before, now, row = best[c - 1], best[c], new[c]
            for h in range(1, c + 1):           # charge: from (c-1, h-1)
                value = before[h - 1] + buy
                if value > row[h]:
                    row[h] = value
            for h in range(c):                  # discharge: from (c, h+1)
                value = now[h + 1] + sell
                if value > row[h]:
                    row[h] = value
        best = new
    return {d: energy * max(best[c][0] for c in range(k + 1)) for d, k in limits.items()}


def daily_row(day, block):
    prices = block['prices']
    step = block['step_minutes']
    found = revenues(prices, step)
    return [day.isoformat(), step, rounded(max(prices) - min(prices))] + [rounded(found[d]) for d in DURATIONS]


def _reusable(previous):
    """{date: daily row} of a previous file made with the same method."""
    if not previous or previous.get('method') != METHOD:
        return {}
    daily = (previous.get('tables') or {}).get('daily') or {}
    if daily.get('fields') != DAILY_FIELDS:
        return {}
    return {row[0]: row for row in daily.get('rows') or [] if len(row) == len(DAILY_FIELDS)}


def _period_rows(daily_rows, key):
    groups = {}
    for row in daily_rows:
        groups.setdefault(key(row[0]), []).append(row)
    rows = []
    for name in sorted(groups):
        group = groups[name]
        hourly = sum(1 for row in group if row[1] == 60)
        rows.append([name, len(group), hourly, len(group) - hourly]
                    + [rounded(sum(row[3 + i] for row in group)) for i in range(len(DURATIONS))]
                    + [rounded(sum(row[2] for row in group) / len(group))])
    return rows


def build(zone, days, now, sources, previous=None):
    """The battery file of a zone. `days` = [(date, block)] as analysis_common.price_days gives them;
    `previous` = the zone's file as last written (or None), whose older daily rows are reused."""
    if not days:
        return frame(ANALYSIS, zone, METHOD, list(sources), {
            'daily': table(DAILY_FIELDS, []), 'monthly': table(['month'] + PERIOD_FIELDS, []),
            'yearly': table(['year'] + PERIOD_FIELDS, [])}, None, None, now)
    last = days[-1][0]
    cutoff = last - timedelta(days=REUSE_DAYS)
    kept = _reusable(previous)
    daily = []
    for day, block in days:
        row = kept.get(day.isoformat()) if day < cutoff else None
        if row is None or row[1] != block['step_minutes']:
            row = daily_row(day, block)
        daily.append(list(row))
    return frame(ANALYSIS, zone, METHOD, list(sources), {
        'daily': table(DAILY_FIELDS, daily),
        'monthly': table(['month'] + PERIOD_FIELDS, _period_rows(daily, lambda d: d[:7])),
        'yearly': table(['year'] + PERIOD_FIELDS, _period_rows(daily, lambda d: d[:4])),
    }, days[0][0], last, now)


def summary(docs, now):
    """The zones ranked by battery revenue, for each duration: over each zone's own last 365 days (ending
    on the last day of its history) and over the current calendar year (of `now`). `docs` = the zones'
    battery files (a list, or a dict by zone). A zone with no day in a period is left out of it."""
    docs = [doc for doc in (docs.values() if isinstance(docs, dict) else docs) if doc and doc.get('last_day')]
    year = str(now.year)
    totals = {'last_12_months': [], year: []}
    first, last, sources = None, None, []
    for doc in docs:
        daily = doc['tables']['daily']
        index = {name: i for i, name in enumerate(daily['fields'])}
        rows = daily['rows']
        end = doc['last_day']
        start = (date.fromisoformat(end) - timedelta(days=SUMMARY_DAYS - 1)).isoformat()
        for period, chosen in (('last_12_months', [r for r in rows if start <= r[index['date']] <= end]),
                               (year, [r for r in rows if r[index['date']][:4] == year])):
            if not chosen:
                continue
            for d in DURATIONS:
                totals[period].append((d, doc['zone'], rounded(sum(r[index[f'revenue_{d}h']] for r in chosen)),
                                       len(chosen)))
            low, high = chosen[0][index['date']], chosen[-1][index['date']]
            first = low if first is None or low < first else first
            last = high if last is None or high > last else last
        for source in doc.get('sources') or []:
            if source not in sources:
                sources.append(source)
    rows = []
    for period in ('last_12_months', year):
        for d in DURATIONS:
            ranked = sorted((t for t in totals[period] if t[0] == d), key=lambda t: (-t[2], t[1]))
            rows += [[period, d, rank, zone, revenue, count]
                     for rank, (_, zone, revenue, count) in enumerate(ranked, 1)]
    method = (METHOD + ' Ranking: the sum of the daily revenues over each zone\'s own last 365 days, ending on '
              'the last day of its history (period last_12_months), and over the calendar year to date '
              '(period = the year); rank 1 = highest revenue; days = the days summed.')
    return frame(ANALYSIS, 'all', method, sources, {'ranking': table(RANKING_FIELDS, rows)}, first, last, now)
