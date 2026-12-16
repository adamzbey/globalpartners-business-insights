"""US federal holidays, calculated in plain Python (no extra library needed in AWS Glue).

The source date_dim.csv only covers 2023, but orders run from 2020 to 2024.
So the pipeline builds its own date dimension and uses these rules for every year.
Names match the ones used in the source date_dim.csv.
"""
from datetime import date, timedelta


def _nth_weekday(year, month, weekday, n):
    """n-th weekday (Mon=0) of a month. n=-1 means the last one."""
    if n > 0:
        d = date(year, month, 1)
        d += timedelta(days=(weekday - d.weekday()) % 7)
        return d + timedelta(weeks=n - 1)
    nxt = date(year + (month == 12), month % 12 + 1, 1)
    d = nxt - timedelta(days=1)
    return d - timedelta(days=(d.weekday() - weekday) % 7)


def _observed(d):
    """Federal rule: Saturday holiday -> Friday, Sunday holiday -> Monday."""
    if d.weekday() == 5:
        return d - timedelta(days=1)
    if d.weekday() == 6:
        return d + timedelta(days=1)
    return d


def us_federal_holidays(year):
    """Return {date: holiday_name} for one year, including 'Observed' days."""
    fixed = {
        date(year, 1, 1): "New Year's Day",
        date(year, 6, 19): "Juneteenth",
        date(year, 7, 4): "Indep. Day",
        date(year, 11, 11): "Veterans Day",
        date(year, 12, 25): "Christmas",
    }
    out = {}
    for d, name in fixed.items():
        out[d] = name
        obs = _observed(d)
        if obs != d and obs.year == year:
            out[obs] = name + " Observed"
    out[_nth_weekday(year, 1, 0, 3)] = "Martin Luther King Jr."
    out[_nth_weekday(year, 2, 0, 3)] = "Washington's Birthday"
    out[_nth_weekday(year, 5, 0, -1)] = "Memorial Day"
    out[_nth_weekday(year, 9, 0, 1)] = "Labor Day"
    out[_nth_weekday(year, 10, 0, 2)] = "Columbus Day"
    out[_nth_weekday(year, 11, 3, 4)] = "Thanksgiving Day"
    if year < 2021:  # Juneteenth became a federal holiday in 2021
        out = {d: n for d, n in out.items() if not n.startswith("Juneteenth")}
    return out


def holidays_between(start, end):
    out = {}
    for y in range(start.year, end.year + 1):
        out.update({d: n for d, n in us_federal_holidays(y).items() if start <= d <= end})
    return out
