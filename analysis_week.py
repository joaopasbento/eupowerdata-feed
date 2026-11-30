"""analysis_week.py - the last complete week of a zone, for the weekly report.

The weekly report talks about weeks as the zone's people live them: Monday 00:00 to Sunday 24:00 on the
zone's own clock (analysis_common.ZONE_TZ). For most zones that is the market's clock too, but Portugal
is an hour behind Brussels, so its week starts with the last hour of a Sunday delivery day and ends with
the first hour of a Monday one. Every interval of the price history is therefore put in the local day of
its local start time, and a local day is complete when the intervals in it cover it whole (23, 24 or 25
hours). A week is complete when its seven local days are; the last complete week is the latest one.
A local day can hold intervals of two resolutions (in Portugal, the day of the move to quarter-hours):
everything here is weighted by time, so that does not bias anything.

Of the last complete week, of the week before and of the same ISO week a year earlier:

    mean                 time-weighted mean price (EUR/MWh)
    min, max             lowest and highest price of an interval
    peak_mean            time-weighted mean of 08:00-20:00 local, Monday to Friday
    mean_daily_spread    mean over the 7 local days of each day's highest minus lowest price
    negative_h           hours with a price below 0

and a comparison of the last week with the other two: the differences, and the percentage change where
it means something (a positive base; never for min, which is often near or below zero). A week that is
not complete in the history has its row with the dates but no values.

It only looks at a few weeks, so it is recomputed whole every run: `previous` is accepted for a uniform
interface with the other analyses but not used.
"""

from datetime import date, datetime, time, timedelta, timezone

from analysis_common import frame, hours, intervals, rounded, table, zone_tz

ANALYSIS = 'week'
PEAK_HOURS = (8, 20)
METRICS = ['mean', 'min', 'max', 'peak_mean', 'mean_daily_spread', 'negative_h']
PCT_METRICS = {'mean', 'max', 'peak_mean', 'mean_daily_spread', 'negative_h'}

METHOD = (
    'The last complete week of the zone, Monday to Sunday on the zone\'s own clock (Europe/Lisbon for '
    'Portugal, an hour behind the others): every interval of the day-ahead price history goes in the local '
    'day of its local start, and a week is complete when its seven local days are fully priced. mean = '
    'time-weighted mean price; min and max of the intervals; peak_mean = time-weighted mean from 08:00 to '
    '20:00 local, Monday to Friday; mean_daily_spread = mean over the seven local days of the day\'s highest '
    'minus lowest price; negative_h = hours below 0 EUR/MWh. Compared with the week before and with the same '
    'ISO week of the previous year: delta = last minus the other; pct = that difference as a percentage of '
    'the other, only where the other is positive (never for min). Prices in EUR/MWh, hours in h.'
)

WEEK_FIELDS = ['period', 'iso_week', 'start', 'end'] + METRICS
COMPARISON_FIELDS = ['metric', 'last', 'previous', 'delta_previous', 'last_year', 'delta_last_year',
                     'pct_previous', 'pct_last_year']


def local_days(zone, days):
    """{local date: [(local start, length in h, price)]} of the whole history."""
    tz = zone_tz(zone)
    found = {}
    for _, block in days:
        for start, step, price in intervals(block):
            moment = start.astimezone(tz)
            found.setdefault(moment.date(), []).append((moment, hours(step), price))
    return found


def day_hours(day, tz):
    """How long a local day is (23, 24 or 25 hours)."""
    start = datetime.combine(day, time(), tz).astimezone(timezone.utc)
    end = datetime.combine(day + timedelta(days=1), time(), tz).astimezone(timezone.utc)
    return (end - start).total_seconds() / 3600


def week_stats(monday, by_day, tz):
    """The metrics of the week starting on a local Monday, or None if one of its days is incomplete."""
    week = [monday + timedelta(days=i) for i in range(7)]
    for day in week:
        if abs(sum(length for _, length, _ in by_day.get(day, ())) - day_hours(day, tz)) > 1e-9:
            return None
    values = [item for day in week for item in by_day[day]]
    total = sum(length for _, length, _ in values)
    peak = [(length, price) for moment, length, price in values
            if moment.weekday() < 5 and PEAK_HOURS[0] <= moment.hour < PEAK_HOURS[1]]
    spreads = [max(p for _, _, p in by_day[day]) - min(p for _, _, p in by_day[day]) for day in week]
    return {
        'mean': rounded(sum(length * price for _, length, price in values) / total),
        'min': rounded(min(price for _, _, price in values)),
        'max': rounded(max(price for _, _, price in values)),
        'peak_mean': rounded(sum(l * p for l, p in peak) / sum(l for l, _ in peak)) if peak else None,
        'mean_daily_spread': rounded(sum(spreads) / 7),
        'negative_h': rounded(sum((length for _, length, price in values if price < 0), 0.0)),
    }


def last_complete_monday(by_day, tz):
    """The local Monday of the latest complete week, or None."""
    if not by_day:
        return None
    monday = max(by_day) - timedelta(days=max(by_day).weekday())
    first = min(by_day)
    while monday >= first:
        if week_stats(monday, by_day, tz) is not None:
            return monday
        monday -= timedelta(days=7)
    return None


def _week_row(period, monday, by_day, tz):
    if monday is None:
        return [period, None, None, None] + [None] * len(METRICS)
    year, week, _ = monday.isocalendar()
    stats = week_stats(monday, by_day, tz) or {}
    return ([period, f'{year}-W{week:02d}', monday.isoformat(), (monday + timedelta(days=6)).isoformat()]
            + [stats.get(m) for m in METRICS])


def _delta(last, other):
    return None if last is None or other is None else rounded(last - other)


def _pct(metric, last, other):
    if metric not in PCT_METRICS or last is None or other is None or other <= 0:
        return None
    return rounded(100 * (last - other) / other)


def build(zone, days, now, sources, previous=None):
    """The week file of a zone. `days` = [(date, block)] as analysis_common.price_days gives them;
    `previous` is ignored (see the module's docstring)."""
    tz = zone_tz(zone)
    by_day = local_days(zone, days)
    monday = last_complete_monday(by_day, tz)
    rows = []
    if monday is not None:
        year, week, _ = monday.isocalendar()
        try:
            last_year = date.fromisocalendar(year - 1, week, 1)
        except ValueError:                      # week 53 in a year that has none
            last_year = None
        rows = [_week_row('last', monday, by_day, tz),
                _week_row('previous', monday - timedelta(days=7), by_day, tz),
                _week_row('last_year', last_year, by_day, tz)]
    comparison = []
    if rows:
        values = {row[0]: dict(zip(WEEK_FIELDS, row)) for row in rows}
        for metric in METRICS:
            last, prev, ago = (values[p][metric] for p in ('last', 'previous', 'last_year'))
            comparison.append([metric, last, prev, _delta(last, prev), ago, _delta(last, ago),
                               _pct(metric, last, prev), _pct(metric, last, ago)])
    return frame(ANALYSIS, zone, METHOD, list(sources), {
        'weeks': table(WEEK_FIELDS, rows),
        'comparison': table(COMPARISON_FIELDS, comparison),
    }, days[0][0] if days else None, days[-1][0] if days else None, now)
