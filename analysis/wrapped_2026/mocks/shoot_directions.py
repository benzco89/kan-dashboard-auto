#!/usr/bin/env python3
"""צילומים של directions.html: כל כיוון × מסך × אדם ב-1080×1920, ועמוד ההשוואה לכל אדם.
הכול נכתב ל-mocks/out/directions/ (לא בגיט: שמות אנשים וכריכות). הקבצים נקראים לפי המקום ברשימה
(p00 = הראשון ב-people.js, כמו ב-shoot.py), ו-index.txt אומר מי זה מי.
בלי --people מצולמות הדוגמאות של העמוד (people/examples.js, לא בגיט).

צריך שרת על התיקייה (.claude/launch.json: wrapped-mocks, פורט 8437) ו-Chrome.

    python analysis/wrapped_2026/mocks/shoot_directions.py
    python analysis/wrapped_2026/mocks/shoot_directions.py --people "<שם>,<שם>" --dirs A
    python analysis/wrapped_2026/mocks/shoot_directions.py --motion   # גם בלי static, אחרי שהכניסה נגמרת

יוצא עם 1 אם הייתה שגיאת קונסול.
"""
import argparse
import os
import sys
from urllib.parse import quote

from playwright.sync_api import sync_playwright

if hasattr(sys.stdout, 'reconfigure'):
    sys.stdout.reconfigure(encoding='utf-8', errors='replace')

HERE = os.path.dirname(os.path.abspath(__file__))
OUT = os.path.join(HERE, 'out', 'directions')
BASE = 'http://127.0.0.1:8437/directions.html'

ap = argparse.ArgumentParser()
ap.add_argument('--people', default='')
ap.add_argument('--dirs', default='ABC')
ap.add_argument('--screens', default='open,views')
ap.add_argument('--motion', action='store_true')
ap.add_argument('--no-overview', action='store_true')
args = ap.parse_args()
os.makedirs(OUT, exist_ok=True)
errors = []


def watch(page, tag):
    page.on('console', lambda m: m.type == 'error' and errors.append(f'{tag}: {m.text}'))
    page.on('pageerror', lambda e: errors.append(f'{tag}: {e}'))


with sync_playwright() as pw:
    b = pw.chromium.launch(channel='chrome')
    big = b.new_context(viewport={'width': 1080, 'height': 1920}, device_scale_factor=1)
    pg = big.new_page()
    watch(pg, 'solo')
    pg.goto(BASE + '?static')
    pg.wait_for_selector('body[data-ready]')
    keys = pg.evaluate('P.people.map(p=>p.key)')
    people = [w.strip() for w in args.people.split(',') if w.strip()] or pg.evaluate('EXK')
    slug = {k: f'p{keys.index(k):02d}' for k in people}
    with open(os.path.join(OUT, 'index.txt'), 'w', encoding='utf-8') as f:
        f.writelines(f'{slug[k]}\t{k}\n' for k in people)
    for who in people:
        for d in args.dirs:
            for s in args.screens.split(','):
                for motion in ([False, True] if args.motion else [False]):
                    url = f'{BASE}?solo={d}&s={s}&p={quote(who)}' + ('' if motion else '&static')
                    pg.goto(url)
                    pg.wait_for_selector('body[data-ready]')
                    pg.wait_for_timeout(3600 if motion else 400)
                    name = f'{d}-{s}-{slug[who]}{"-motion" if motion else ""}.png'
                    pg.screenshot(path=os.path.join(OUT, name))
                    print(name)
    if not args.no_overview:
        wide = b.new_context(viewport={'width': 1900, 'height': 1200}, device_scale_factor=1)
        op = wide.new_page()
        watch(op, 'overview')
        for who in people:
            op.goto(f'{BASE}?p={quote(who)}&static')
            op.wait_for_selector('body[data-ready]')
            op.wait_for_timeout(900)
            name = f'overview-{slug[who]}.png'
            op.screenshot(path=os.path.join(OUT, name), full_page=True)
            print(name)
    b.close()

print('\n'.join(errors) if errors else 'no console errors')
print('->', OUT)
sys.exit(1 if errors else 0)
