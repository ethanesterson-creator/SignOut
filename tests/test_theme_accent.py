"""The text on a camp's accent colour must be readable: white on dark accents, dark on light ones.

Run:  python tests/test_theme_accent.py   (or pytest)
"""
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import theme  # noqa: E402


def test_dark_accent_gets_white_ink():
    assert theme._ink_for(theme._rgb("#5E327C")) == (255, 255, 255)   # Pembroke purple


def test_light_accent_keeps_dark_ink():
    ink = theme._ink_for(theme._rgb("#3EA5D8"))                       # Young Judaea sky blue
    assert ink != (255, 255, 255) and sum(ink) < 200


if __name__ == "__main__":
    for name, fn in sorted(globals().items()):
        if name.startswith("test_"):
            fn()
            print("ok", name)
