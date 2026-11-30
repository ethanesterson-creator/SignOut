"""Tests for bunkcover (overnight bunk cover) and its camp_config settings.

Run:  python tests/test_bunkcover.py   (or pytest)
"""
import os
import sys
from datetime import datetime

import pytz

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import bunkcover as bc  # noqa: E402
import camp_config as cc  # noqa: E402

TZ = pytz.timezone("US/Eastern")


def _at(day, hour, minute=0):
    return TZ.localize(datetime(2026, 7, day, hour, minute))


def test_camp_night_rolls_over_at_noon():
    assert bc.camp_night(_at(10, 21)).isoformat() == "2026-07-10"   # 9 PM
    assert bc.camp_night(_at(11, 1)).isoformat() == "2026-07-10"    # 1 AM still that night
    assert bc.camp_night(_at(11, 11, 59)).isoformat() == "2026-07-10"
    assert bc.camp_night(_at(11, 12)).isoformat() == "2026-07-11"   # noon starts the next night


def _row(name, bunk, night="2026-07-10", stamp="2026-07-10T21:00:00-04:00"):
    return {"name": name, "bunk": bunk, "night": night, "timestamp": stamp}


def test_cover_groups_by_bunk_and_ignores_other_nights():
    rows = [
        _row("Ethan", "Bunk 3"),
        _row("Sam", "Bunk 3", stamp="2026-07-10T21:05:00-04:00"),
        _row("Dana", "Bunk 5"),
        _row("Old", "Bunk 3", night="2026-07-09"),
    ]
    cover = bc.cover_for_night(rows, "2026-07-10")
    assert [n for n, _ in cover["Bunk 3"]] == ["Ethan", "Sam"]
    assert [n for n, _ in cover["Bunk 5"]] == ["Dana"]
    assert "Old" not in {n for v in cover.values() for n, _ in v}


def test_latest_pick_wins_for_one_person():
    rows = [
        _row("Ethan", "Bunk 3", stamp="2026-07-10T21:00:00-04:00"),
        _row("Ethan", "Bunk 4", stamp="2026-07-10T21:02:00-04:00"),
    ]
    cover = bc.cover_for_night(rows, "2026-07-10")
    assert "Bunk 3" not in cover
    assert [n for n, _ in cover["Bunk 4"]] == ["Ethan"]


def test_blank_rows_are_ignored():
    rows = [_row("", "Bunk 1"), _row("Ethan", ""), {"night": "2026-07-10"}]
    assert bc.cover_for_night(rows, "2026-07-10") == {}


def test_uncovered_and_order():
    cover = bc.cover_for_night([_row("Ethan", "Bunk 3"), _row("Zed", "Old Bunk")], "2026-07-10")
    configured = ["Bunk 1", "Bunk 2", "Bunk 3"]
    assert bc.uncovered(configured, cover) == ["Bunk 1", "Bunk 2"]
    assert bc.bunk_order(configured, cover) == ["Bunk 1", "Bunk 2", "Bunk 3", "Old Bunk"]


def test_config_defaults_are_off():
    d = cc.load({})
    assert d.bunk_cover is False and d.bunks == ()


def test_config_reads_settings():
    on = cc.load({"bunk_cover": True, "bunks": ["Bunk 1", " Bunk 2 ", ""]})
    assert on.bunk_cover is True and on.bunks == ("Bunk 1", "Bunk 2")


def test_board_page_is_renamed_only_where_bunk_cover_is_on():
    assert cc.load({}).board_page_name == "Who's Out"
    on = cc.load({"bunk_cover": True, "bunks": ["Bunk 1"]})
    assert on.board_page_name == "Office Board"
    named = cc.load({"bunk_cover": True, "bunks": ["Bunk 1"], "board_page_name": "Camp Board"})
    assert named.board_page_name == "Camp Board"


def test_config_requires_bunks_when_on():
    try:
        cc.load({"bunk_cover": True})
    except cc.ConfigError as e:
        assert "bunks" in str(e)
    else:
        raise AssertionError("bunk_cover without bunks should be a ConfigError")


if __name__ == "__main__":
    fns = [v for k, v in sorted(globals().items()) if k.startswith("test_") and callable(v)]
    for fn in fns:
        fn()
        print("ok", fn.__name__)
    print(f"{len(fns)} passed")
