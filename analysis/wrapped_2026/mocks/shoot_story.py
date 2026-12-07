#!/usr/bin/env python3
"""צילומים של story.html ב-1080×1920: כל מסך, לכל אדם, במצב הסופי (static), ואם רוצים גם באמצע התנועה.
הכול נכתב ל-mocks/out/story/ (לא בגיט: שמות וכריכות). הקבצים נקראים לפי המקום ב-people.js (p00 = הראשון),
ו-index.txt אומר מי זה מי. בלי --people נבחרים מהנתונים עצמם (כדי שלא יהיו שמות בקובץ הזה):
הכי הרבה פוסטים, הכי מעט, האמצעי, החודש הכי גבוה, והשם הכי ארוך.

צריך שרת על התיקייה (.claude/launch.json: wrapped-mocks, פורט 8437) ו-Chrome.

    python analysis/wrapped_2026/mocks/shoot_story.py
    python analysis/wrapped_2026/mocks/shoot_story.py --people "<שם>,<שם>" --screens 2
    python analysis/wrapped_2026/mocks/shoot_story.py --all --screens 2      # כל 72, לבדיקת גלישה
    python analysis/wrapped_2026/mocks/shoot_story.py --motion             # גם רגע באמצע הנפילה

יוצא עם 1 אם הייתה שגיאת קונסול, או אם משהו במסך 2 גולש או נוגע בטקסט.
"""
import argparse
import os
import sys
from urllib.parse import quote

from playwright.sync_api import sync_playwright

if hasattr(sys.stdout, 'reconfigure'):
    sys.stdout.reconfigure(encoding='utf-8', errors='replace')

HERE = os.path.dirname(os.path.abspath(__file__))
OUT = os.path.join(HERE, 'out', 'story')
BASE = 'http://127.0.0.1:8437/story.html'

ap = argparse.ArgumentParser()
ap.add_argument('--people', default='')
ap.add_argument('--all', action='store_true')
ap.add_argument('--screens', default='1,2')
ap.add_argument('--extra', default='', help='more query, e.g. "copy=1" or "bg=horizon"')
ap.add_argument('--motion', action='store_true')
args = ap.parse_args()
os.makedirs(OUT, exist_ok=True)
errors, problems = [], []

PICK = '''(()=>{const ps=P.people, by=f=>[...ps].sort(f)[0].key, s=[...ps].sort((a,b)=>a.items-b.items);
  return [...new Set([by((a,b)=>b.items-a.items), by((a,b)=>a.items-b.items), s[Math.floor(s.length/2)].key,
    by((a,b)=>Math.max(...b.by_month)-Math.max(...a.by_month)), by((a,b)=>(b.name||b.key).length-(a.name||a.key).length)])]})()'''

# מסך 2: שום דבר לא גולש מהמסך, הטקסטים לא נוגעים זה בזה, והנקודות לא עולות על המספר
CHECK = '''(()=>{const st=document.getElementById('stage').getBoundingClientRect(), sec=document.querySelector('.scr.on'), out=[];
  const r=s=>{const e=sec.querySelector(s);return e?e.getBoundingClientRect():null};
  const parts=['.lead','.proof','.found','.big','.sky'].map(s=>[s,r(s)]).filter(x=>x[1]);
  for(const [s,b] of parts){if(b.left<st.left-1||b.right>st.right+1||b.bottom>st.bottom+1)out.push(s+' outside the screen')}
  for(let i=1;i<parts.length;i++){if(parts[i][1].top<parts[i-1][1].bottom-1)out.push(parts[i][0]+' overlaps '+parts[i-1][0])}
  const p=sec.querySelector('.proof p');if(p&&p.scrollHeight>p.clientHeight+2)out.push('caption clipped');
  const big=r('.big'), num=r('.num'), unit=r('.unit');if(num&&unit&&unit.left<st.left)out.push('unit off screen');
  const sc=sec.querySelector('.sky').getBoundingClientRect(), l=window.__sky;
  if(l&&big&&sc.top+(l.ch-l.rows*l.pitch)<big.bottom-1)out.push('dots reach the number');
  const sp=[...sec.querySelectorAll('.mons>span')].map(e=>e.getBoundingClientRect());
  for(let i=1;i<sp.length;i++)if(sp[i].right>sp[i-1].left+1&&sp[i].top<sp[i-1].bottom)out.push('month labels touch '+i);
  const key=r('.key'), dec=sp[11];if(key&&dec&&key.left<dec.right&&key.top<dec.bottom)out.push('key touches december note');
  return out})()'''

with sync_playwright() as pw:
    b = pw.chromium.launch(channel='chrome')
    ctx = b.new_context(viewport={'width': 1080, 'height': 1920}, device_scale_factor=1)
    pg = ctx.new_page()
    pg.on('console', lambda m: m.type == 'error' and errors.append(f'{pg.url}: {m.text}'))
    pg.on('pageerror', lambda e: errors.append(f'{pg.url}: {e}'))
    pg.goto(BASE + '?static')
    pg.wait_for_selector('body[data-ready]')
    keys = pg.evaluate('P.people.map(p=>p.key)')
    people = keys if args.all else ([w.strip() for w in args.people.split(',') if w.strip()] or pg.evaluate(PICK))
    slug = {k: f'p{keys.index(k):02d}' for k in people}
    with open(os.path.join(OUT, 'index.txt'), 'a', encoding='utf-8') as f:
        f.writelines(f'{slug[k]}\t{k}\n' for k in people)
    extra = ('&' + args.extra) if args.extra else ''
    tag = ('-' + args.extra.replace('=', '_').replace('&', '-')) if args.extra else ''
    for who in people:
        for c in args.screens.split(','):
            for motion in ([False, True] if args.motion else [False]):
                url = f'{BASE}?p={quote(who)}&c={c}{extra}' + ('&mute' if motion else '&static')
                pg.goto(url)
                pg.wait_for_selector('body[data-ready]')
                pg.wait_for_timeout(4300 if motion else 250)
                name = f'{slug[who]}-s{c}{tag}{"-motion" if motion else ""}.png'
                pg.screenshot(path=os.path.join(OUT, name))
                if c == '2' and not motion:
                    bad = pg.evaluate(CHECK)
                    if bad:
                        problems.append(f'{slug[who]} {who}: {", ".join(bad)}')
                print(name)
    b.close()

print('\n'.join(errors) if errors else 'no console errors')
print('\n'.join(problems) if problems else 'no layout problems')
print('->', OUT)
sys.exit(1 if errors or problems else 0)
