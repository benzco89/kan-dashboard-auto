#!/usr/bin/env python3
"""צילומים ובדיקות של desk.html (הסיכום של דסק הסושיאל), כמו shoot_story.py.

כל מסך (1 עד 8) במצב הסופי (&static) בשני גדלים: 1080×1920, וטלפון 390×844 (is_mobile, has_touch).
ואז מעבר תנועה (&mute, בערך 5 שניות אחרי הכניסה) לכל מסך. הכול ל-mocks/out/desk/ (לא בגיט).

צריך שרת על התיקייה (פורט 8437) ו-Chrome.

    python analysis/wrapped_2026/mocks/shoot_desk.py
    python analysis/wrapped_2026/mocks/shoot_desk.py --screens 2,7 --no-motion
    python analysis/wrapped_2026/mocks/shoot_desk.py --extra sel=2026-09-30 --screens 7

יוצא עם 1 אם: שגיאת קונסול או שגיאת עמוד, בקשה שחזרה עם 400 ומעלה, טקסט שיוצא מהמסך או נוגע בטקסט אחר,
טקסט שנחתך, מילה אסורה (יחיד, "פריט", השוואות), מספר על המסך שלא שווה למה שיש ב-DESK, או בעיה בכרטיס (מסך 8).
"""
import argparse
import os
import re
import sys

from playwright.sync_api import sync_playwright

if hasattr(sys.stdout, 'reconfigure'):
    sys.stdout.reconfigure(encoding='utf-8', errors='replace')

HERE = os.path.dirname(os.path.abspath(__file__))
OUT = os.path.join(HERE, 'out', 'desk')
BASE = 'http://localhost:8437/desk.html'
BANNED = re.compile(r'שלך|השם שלך|פריט|בכאן כולה|כתב טיפוסי|מקום \d|דירוג')

ap = argparse.ArgumentParser()
ap.add_argument('--screens', default='1,2,3,4,5,6,7,8')
ap.add_argument('--no-motion', action='store_true')
ap.add_argument('--motion-ms', type=int, default=5000)
ap.add_argument('--extra', default='')
args = ap.parse_args()
os.makedirs(OUT, exist_ok=True)
screens = [s.strip() for s in args.screens.split(',') if s.strip()]
extra = ('&' + args.extra) if args.extra else ''
tag = ('-' + re.sub(r'[^\w-]+', '_', args.extra)) if args.extra else ''

# כל צומת טקסט שנראה במסך הפעיל (ובכרום: הסימן של כאן). לכל אחד המלבנים של השורות שלו, מכווצים מעט מלמעלה ומלמטה
# (המלבן של גופן כולל רווח מעל ומתחת לאותיות). שני טקסטים מאותו בלוק לא נבדקים זה מול זה (שורות של אותה פסקה).
# בודקים: בתוך המסך, בלי חפיפה בין בלוקים, ובלי טקסט שנחתך (nowrap + overflow hidden שגולש).
LAYOUT = r'''(()=>{const st=document.getElementById('stage').getBoundingClientRect(), sec=document.querySelector('.scr.on'), out=[];
  const vis=el=>{for(let e=el;e&&e!==document.body;e=e.parentElement){const cs=getComputedStyle(e);if(cs.display==='none'||cs.visibility==='hidden'||+cs.opacity<.05)return false}return true};
  const blockOf=el=>{for(let e=el;e;e=e.parentElement){if(!/^inline/.test(getComputedStyle(e).display))return e}return null};
  const items=[];
  for(const root of [sec,document.querySelector('.chrome')]){const tw=document.createTreeWalker(root,NodeFilter.SHOW_TEXT);let n;
    while((n=tw.nextNode())){if(!n.textContent.trim())continue;const el=n.parentElement;if(!vis(el))continue;
      const r=document.createRange();r.selectNodeContents(n);const blk=blockOf(el);
      for(const x of r.getClientRects()){if(!x.width||!x.height)continue;const sh=x.height*.16;
        items.push({t:n.textContent.trim().slice(0,22),blk,l:x.left,r:x.right,t0:x.top+sh,b:x.bottom-sh})}}}
  for(const it of items)if(it.l<st.left-1||it.r>st.right+1||it.t0<st.top-1||it.b>st.bottom+1)out.push('outside the screen: '+it.t);
  for(let i=0;i<items.length;i++)for(let j=i+1;j<items.length;j++){const a=items[i],b=items[j];if(a.blk===b.blk)continue;
    if(a.l<b.r-1&&b.l<a.r-1&&a.t0<b.b-1&&b.t0<a.b-1)out.push('overlap: "'+a.t+'" / "'+b.t+'"')}
  sec.querySelectorAll('*').forEach(e=>{const cs=getComputedStyle(e);if(!vis(e))return;
    if(cs.whiteSpace==='nowrap'&&cs.overflow==='hidden'&&e.scrollWidth>e.clientWidth+2)out.push('cut: '+(e.textContent||'').trim().slice(0,24));
    if(cs.overflowY==='hidden'&&!/scr|mesh|ach|stage/.test(e.className)&&e.scrollHeight>e.clientHeight+2&&e.textContent.trim())out.push('cut (height): '+(e.textContent||'').trim().slice(0,24))});
  return {out:[...new Set(out)],text:sec.innerText+' '+document.querySelector('.chrome').innerText}})()'''

with sync_playwright() as pw:
    b = pw.chromium.launch(channel='chrome')
    errors, problems = [], []
    contexts = {
        '1080': b.new_context(viewport={'width': 1080, 'height': 1920}, device_scale_factor=1),
        '390': b.new_context(viewport={'width': 390, 'height': 844}, device_scale_factor=2, is_mobile=True, has_touch=True),
    }
    pages = {}
    for k, ctx in contexts.items():
        pg = ctx.new_page()
        pg.on('console', lambda m, k=k: m.type == 'error' and errors.append(f'[{k}] console: {m.text}'))
        pg.on('pageerror', lambda e, k=k: errors.append(f'[{k}] page error: {e}'))
        pg.on('response', lambda r, k=k: r.status >= 400 and errors.append(f'[{k}] HTTP {r.status} {r.url}'))
        pages[k] = pg

    pg = pages['1080']
    pg.goto(BASE + '?static')
    pg.wait_for_selector('body[data-ready]')
    D = pg.evaluate('window.DESK')
    if not D:
        print('desk/desk.js is missing (run make_desk.py)')
        sys.exit(1)
    fn = lambda n: f'{n:,}'

    def expected(c):
        """מספרים שחייבים להופיע במסך, ישר מ-DESK"""
        if c == '1':
            v = D['views']
            return [fn(D['items']), f'{v / 1e9:.2f}' if v >= 1e9 else None]
        if c == '2':
            return [w['word'] for w in D['words']] + [fn(w['n']) for w in D['words']]
        if c == '3':
            return [D['openers'][0][0], fn(D['openers'][0][1])]
        if c == '4':
            return [fn(v) for v in D['race_total'].values()] + list(D['race_total'].keys())
        if c == '5':
            return [fn(D['world_count']), fn(D['israel_count']), D['israel'][0]['name']]
        if c == '6':
            a = D['ach']
            return [fn(a['streak']['days']), fn(a['night']['n']), fn(a['million']['n']), fn(a['almost']['missing'])]
        if c == '7':
            p = D['city_peak']
            return [fn(p['n']), f"{int(p['date'][8:10])}.{int(p['date'][5:7])}"]
        if c == '8':
            return [fn(D['items']), fn(D['ach']['streak']['days'])]
        return []

    for size, pg in pages.items():
        for c in screens:
            url = f'{BASE}?c={c}&static{extra}'
            pg.goto(url)
            pg.wait_for_selector('body[data-ready]')
            pg.wait_for_timeout(350)
            name = f's{c}-{size}{tag}.png'
            pg.screenshot(path=os.path.join(OUT, name))
            if pg.evaluate('document.body.dataset.ready') == 'err':
                problems.append(f's{c} [{size}]: the page failed to build')
                continue
            res = pg.evaluate(LAYOUT)
            bad = list(res['out'])
            text = res['text']
            if c == '8':
                card = pg.evaluate('window.__card') or {}
                bad += [f'card: {x}' for x in card.get('fails', ['not drawn'])]
                text += ' ' + card.get('text', '')
            m = BANNED.search(text)
            if m:
                bad.append(f'banned wording on screen: "{m.group(0)}"')
            for want in expected(c):
                if want and want not in text:
                    bad.append(f'missing from screen: {want}')
            if bad:
                problems.append(f's{c} [{size}]: ' + ' | '.join(bad))
            print(name, 'ok' if not bad else f'{len(bad)} problem(s)')

    if not args.no_motion:
        pg = pages['1080']
        for c in screens:
            pg.goto(f'{BASE}?c={c}&mute{extra}')
            pg.wait_for_selector('body[data-ready]')
            pg.wait_for_timeout(args.motion_ms)
            name = f's{c}-motion{tag}.png'
            pg.screenshot(path=os.path.join(OUT, name))
            print(name)
    b.close()

print('\n'.join(errors) if errors else 'no console/page/HTTP errors')
print('\n'.join(problems) if problems else 'no layout, wording or number problems')
print('->', OUT)
sys.exit(1 if errors or problems else 0)
