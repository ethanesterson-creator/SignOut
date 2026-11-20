"""Overnight bunk cover, kept free of Streamlit so it can be tested.

At a camp that turns this on, counselors who are covering a bunk for the night sign
in at the head counselor cabin: they pick their bunk and type their code. The office
then sees, on Who's Out, who is covering every bunk that night and which bunks have
nobody.

Each sign-in is one row on the 'bunk_cover' tab. Nothing is ever deleted by the app.
If a counselor picks again the same night, their latest pick is the one that counts,
so a wrong tap is fixed by picking the right bunk.
"""
from datetime import timedelta

HEADERS = ["id", "timestamp", "night", "name", "bunk"]

# A camp "night" runs from noon to the next noon. A counselor who signs in at 1 AM is
# still covering the night that started the evening before.
NIGHT_CUTOFF_HOUR = 12


def camp_night(now, cutoff_hour: int = NIGHT_CUTOFF_HOUR):
    """The calendar date a moment belongs to, as a camp night. Before the cutoff hour
    it still belongs to the previous date."""
    d = now.date()
    return d if now.hour >= cutoff_hour else d - timedelta(days=1)


def cover_for_night(rows, night_iso: str) -> dict:
    """Who is covering each bunk on one night.

    rows is a list of dicts with name, bunk, night and timestamp. Returns
    {bunk: [(name, timestamp), ...]}, earliest sign-in first. A person who picked more
    than once that night appears only under their latest bunk.
    """
    latest = {}
    for r in rows:
        if str(r.get("night", "")).strip() != night_iso:
            continue
        name = str(r.get("name", "")).strip()
        bunk = str(r.get("bunk", "")).strip()
        if not name or not bunk:
            continue
        stamp = str(r.get("timestamp", ""))
        if name not in latest or stamp >= latest[name][1]:
            latest[name] = (bunk, stamp)
    by_bunk = {}
    for name, (bunk, stamp) in latest.items():
        by_bunk.setdefault(bunk, []).append((name, stamp))
    for bunk in by_bunk:
        by_bunk[bunk].sort(key=lambda p: (p[1], p[0]))
    return by_bunk


def bunk_order(configured, cover: dict) -> list:
    """The camp's bunks in their own order, then any bunk that has cover on the sheet
    but is no longer in the camp's list (so nobody's sign-in silently disappears)."""
    order = list(configured)
    order += sorted(b for b in cover if b not in order)
    return order


def uncovered(configured, cover: dict) -> list:
    """The configured bunks that have nobody covering them."""
    return [b for b in configured if not cover.get(b)]
