#!/usr/bin/env python3
"""צילומי בדיקה של ה-Wrapped: כל מסך של person.html בגודל טלפון, הכרטיס לשיתוף ב-1080×1920,
והתמונה הכללית (share-general.html). הכול נכתב ל-mocks/out/, שלא נכנס לגיט (שמות של אנשים,
וכריכות שהזכויות עליהן לא שלנו).

צריך שרת על התיקייה (ב-.claude/launch.json: wrapped-mocks, פורט 8437) ו-Chrome מותקן.

    python analysis/wrapped_2026/mocks/shoot.py                      # שלושת הראשונים ברשימה
    python analysis/wrapped_2026/mocks/shoot.py --people "שם א,שם ב"  # אנשים מסוימים
    python analysis/wrapped_2026/mocks/shoot.py --general             # רק התמונה הכללית
    python analysis/wrapped_2026/mocks/shoot.py --motion              # גם ריצה בלי static: האנימציה מגיעה למצב הסופי?

מדפיס כל שגיאת קונסול. יוצא עם 1 אם הייתה שגיאה.
"""
import argparse
import os
import sys
from urllib.parse import quote

from playwright.sync_api import sync_playwright

if hasattr(sys.stdout, 'reconfigure'):
    sys.stdout.reconfigure(encoding='utf-8', errors='replace')

HERE = os.path.dirname(os.path.abspath(__file__))
OUT = os.path.join(HERE, 'out')
BASE = 'http://127.0.0.1:8437/'

ap = argparse.ArgumentParser()
ap.add_argument('--people', default='')
ap.add_argument('--n', type=int, default=3)
ap.add_argument('--general', action='store_true')
ap.add_argument('--motion', action='store_true')
args = ap.parse_args()
os.makedirs(OUT, exist_ok=True)
errors = []


def watch(page, tag):
    page.on('console', lambda m: m.type == 'error' and errors.append(f'{tag}: {m.text}'))
    page.on('pageerror', lambda e: errors.append(f'{tag}: {e}'))


with sync_playwright() as pw:
    b = pw.chromium.launch(channel='chrome')
    phone = b.new_context(viewport={'width': 375, 'height': 812}, device_scale_factor=2)
    big = b.new_context(viewport={'width': 1080, 'height': 1920}, device_scale_factor=1)

    if not args.general:
        pg = phone.new_page()
        watch(pg, 'list')
        pg.goto(BASE + 'person.html?static')
        keys = pg.evaluate('P.people.map(p=>p.key)')
        who = [k.strip() for k in args.people.split(',') if k.strip()] or keys[:args.n]
        for k in who:
            i = keys.index(k)
            tag = f'p{i:02d}'
            print(tag, k)
            pg = phone.new_page()
            watch(pg, tag)
            url = BASE + 'person.html?p=' + quote(k)
            pg.goto(url + '&static')
            pg.evaluate('document.fonts.ready')
            n = pg.evaluate('document.querySelectorAll(".scr").length')
            ids = pg.evaluate('[...document.querySelectorAll(".scr")].map(s=>s.dataset.id)')
            for c in range(1, n + 1):
                for r in (['1', '0'] if ids[c - 1] == 'quiz' else ['']):
                    pg.goto(url + f'&c={c}&static' + (f'&r={r}' if r else ''))
                    pg.evaluate('document.fonts.ready')
                    pg.wait_for_timeout(350)
                    name = f'{tag}-{c:02d}-{ids[c - 1]}{"-r" + r if r else ""}.png'
                    pg.locator('#stage').screenshot(path=os.path.join(OUT, name))
            if args.motion:
                # בלי static: מחכים שהשעון יגיע לסוף הפעימות, ובודקים שהמספרים הגיעו לערך הסופי
                for c, sid in enumerate(ids, 1):
                    if sid in ('open', 'share', 'quiz'):
                        continue
                    pg.goto(url + f'&c={c}&mute')
                    pg.wait_for_timeout(6200)
                    bad = pg.evaluate('''[...document.querySelectorAll('.scr.on [data-to]')].filter(n=>{
                        const v=+n.dataset.to, f=n.dataset.f==='M'?(v>=1e6?(v/1e6).toFixed(v>=1e8?0:1)+'M':v>=1e4?Math.round(v/1e3)+'K':Math.round(v).toLocaleString('en-US')):Math.round(v).toLocaleString('en-US');
                        return n.textContent!==f}).map(n=>n.textContent)''')
                    hidden = pg.evaluate("document.querySelectorAll('.scr.on .x:not(.in), .scr.on .ln:not(.in)').length")
                    on = pg.evaluate("document.querySelector('.scr.on').dataset.id")
                    print(f'  motion c={c} {sid}: on={on} numbers off={bad} unrevealed={hidden}')
                    pg.locator('#stage').screenshot(path=os.path.join(OUT, f'{tag}-{c:02d}-{sid}-motion.png'))
            cp = big.new_page()
            watch(cp, tag + '-card')
            cp.goto(url + '&card')
            cp.wait_for_selector('body[data-ready]')
            cp.locator('#card').screenshot(path=os.path.join(OUT, f'{tag}-card.png'))
            cp.close()
            pg.close()

    if os.path.exists(os.path.join(HERE, 'share-general.html')) and (args.general or not args.people):
        shoot_general = True
    else:
        shoot_general = False
    gp = big.new_page() if shoot_general else None
    if gp:
        watch(gp, 'general')
        gp.goto(BASE + 'share-general.html')
        gp.wait_for_selector('body[data-ready]')
        gp.locator('#card').screenshot(path=os.path.join(OUT, 'general-1080x1920.png'))
        sq = b.new_context(viewport={'width': 1080, 'height': 1080}).new_page()
        watch(sq, 'general-sq')
        sq.goto(BASE + 'share-general.html?sq')
        sq.wait_for_selector('body[data-ready]')
        sq.locator('#card').screenshot(path=os.path.join(OUT, 'general-1080x1080.png'))
    b.close()

print('\n'.join(errors) if errors else 'no console errors')
print('->', OUT)
sys.exit(1 if errors else 0)
