"""analysis_negative.py - how often, how long and at what time of day the day-ahead price was negative.

For each zone, from its price history:

  - per delivery day, the hours with a negative price (below 0 EUR/MWh) and the hours at exactly zero.
    An interval weighs its length: an hour 1, a quarter-hour 0.25, so hourly and quarter-hourly days add
    up on the same scale;
  - per month and per year, those hours and the longest run of consecutive intervals with a negative
    price, and with a price at or below zero (zero is where the market clears when renewables have
    nowhere else to go, so "negative or zero" shows the same oversupply a little more broadly). A run
    goes on across midnight when the next delivery day's first interval starts where the run ended (a
    missing day breaks it), and it counts for the month and year in which it started, whole, even when
    it ends in the next one. Its start and end are moments in UTC, the end being the end of its last
    interval;
  - per year, a matrix of the negative hours by hour of the day and month, the hour on the zone's own
    clock (analysis_common.ZONE_TZ: Portugal an hour behind the rest), which shows the solar midday
    pattern where the zone's people would read it. The month (and year) is the delivery day's, so that
    each column adds up to the month's negative_h. On the day the clocks go back, the repeated local hour
    counts twice in its row; on the day they go forward, the skipped hour has nothing.

Days keep their resolution (60 or 15 minutes, never mixed); the monthly and yearly rows say how many
days were of each kind. The whole history is recomputed on every run: it is a single pass, so `previous`
is accepted for a uniform interface with the other analyses but not used.
"""

from datetime import timezone

from analysis_common import frame, hours, intervals, local, rounded, table

ANALYSIS = 'negative_prices'

METHOD = (
    'Hours of the day-ahead price below 0 EUR/MWh (negative_h) and at exactly 0 (zero_h), per delivery day '
    '(Europe/Brussels), each interval weighted by its length (an hour 1, a quarter-hour 0.25), at the '
    'resolution of the day in the price history (60 or 15 minutes, never mixed). Monthly and yearly: the '
    'sums, and the longest run of consecutive intervals below 0 (longest_negative) and at or below 0 '
    '(longest_nonpositive), in hours, with its start and end in UTC (end = end of the last interval); a run '
    'continues across midnight when the next day\'s first interval starts where it ended, and counts for '
    'the month and year it started in. Matrix: negative hours by hour of the day on the zone\'s own clock '
    '(hour_local, 0-23) and by month of the delivery day (m01-m12), one block of 24 rows for each year of the history.'
)

DAILY_FIELDS = ['date', 'step_minutes', 'negative_h', 'zero_h']
PERIOD_FIELDS = ['days', 'days_hourly', 'days_quarter', 'negative_h', 'zero_h',
                 'longest_negative_h', 'longest_negative_start', 'longest_negative_end',
                 'longest_nonpositive_h', 'longest_nonpositive_start', 'longest_nonpositive_end']
MATRIX_FIELDS = ['year', 'hour_local'] + [f'm{m:02d}' for m in range(1, 13)]


def _iso(moment):
    return moment.astimezone(timezone.utc).isoformat()


class _Runs:
    """The runs of consecutive intervals that pass a test, in time order: each run is
    [start, end, hours, delivery day of its first interval]."""

    def __init__(self, test):
        self.test, self.runs, self.open = test, [], None

    def add(self, day, start, step, price):
        if not self.test(price):
            self.open = None
            return
        if self.open is not None and self.open[1] == start:
            self.open[1] = start + step
            self.open[2] += hours(step)
        else:
            self.open = [start, start + step, hours(step), day]
            self.runs.append(self.open)

    def longest(self, key):
        """{period: the longest run that started in it} (the earliest of equal ones)."""
        found = {}
        for run in self.runs:
            name = key(run[3])
            if name not in found or run[2] > found[name][2]:
                found[name] = run
        return found


def build(zone, days, now, sources, previous=None):
    """The negative-prices file of a zone. `days` = [(date, block)] as analysis_common.price_days gives
    them; `previous` is ignored (see the module's docstring)."""
    negative, nonpositive = _Runs(lambda p: p < 0), _Runs(lambda p: p <= 0)
    daily, matrix = [], {}
    for day, block in days:
        neg = zero = 0.0
        cells = matrix.setdefault(day.year, [[0.0] * 12 for _ in range(24)])
        for start, step, price in intervals(block):
            length = hours(step)
            if price < 0:
                neg += length
                cells[local(start, zone).hour][day.month - 1] += length
            elif price == 0:
                zero += length
            negative.add(day, start, step, price)
            nonpositive.add(day, start, step, price)
        daily.append([day.isoformat(), block['step_minutes'], rounded(neg), rounded(zero)])

    def periods(key):
        groups = {}
        for row in daily:
            groups.setdefault(key(row[0]), []).append(row)
        longest_neg = negative.longest(lambda d: key(d.isoformat()))
        longest_nonpos = nonpositive.longest(lambda d: key(d.isoformat()))
        rows = []
        for name in sorted(groups):
            group = groups[name]
            hourly = sum(1 for row in group if row[1] == 60)
            row = [name, len(group), hourly, len(group) - hourly,
                   rounded(sum(r[2] for r in group)), rounded(sum(r[3] for r in group))]
            for found in (longest_neg.get(name), longest_nonpos.get(name)):
                row += ([rounded(found[2]), _iso(found[0]), _iso(found[1])] if found else [0.0, None, None])
            rows.append(row)
        return rows

    matrix_rows = [[str(year), hour] + [rounded(v) for v in matrix[year][hour]]
                   for year in sorted(matrix) for hour in range(24)]
    return frame(ANALYSIS, zone, METHOD, list(sources), {
        'daily': table(DAILY_FIELDS, daily),
        'monthly': table(['month'] + PERIOD_FIELDS, periods(lambda d: d[:7])),
        'yearly': table(['year'] + PERIOD_FIELDS, periods(lambda d: d[:4])),
        'matrix': table(MATRIX_FIELDS, matrix_rows),
    }, days[0][0] if days else None, days[-1][0] if days else None, now)
