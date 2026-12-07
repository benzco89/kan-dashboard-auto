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
    python analysis/wrapped_2026/mocks/shoot_story.py --screens 2 --extra g=rows   # גרסה אחרת של הגרף (g=cal|rows|cols, וגם x=weeks|none)
    python analysis/wrapped_2026/mocks/shoot_story.py --all --screens 4 --extra r=1  # החידה אחרי התשובה (r=1 נכון, r=0 טעות, r=a בלי הקשה)
    python analysis/wrapped_2026/mocks/shoot_story.py --all --screens 5            # הקהל (--extra hero=talk|like|share|follow לסצנה אחרת)
    python analysis/wrapped_2026/mocks/shoot_story.py --all --screens 6            # הרשת שלך (--extra net=facebook|instagram|tiktok|youtube)

יוצא עם 1 אם הייתה שגיאת קונסול, או אם משהו במסך 2, 3, 4, 5 או 6 גולש או נוגע בטקסט.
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
ap.add_argument('--idx', default='', help='people by index, e.g. 0,60,49,1 (no names on the command line)')
ap.add_argument('--screens', default='1,2,3')
ap.add_argument('--extra', default='', help='more query, e.g. "copy=1" or "bg=horizon"')
ap.add_argument('--motion', action='store_true')
args = ap.parse_args()
os.makedirs(OUT, exist_ok=True)
errors, problems = [], []

PICK = '''(()=>{const ps=P.people, by=f=>[...ps].sort(f)[0].key, s=[...ps].sort((a,b)=>a.items-b.items);
  return [...new Set([by((a,b)=>b.items-a.items), by((a,b)=>a.items-b.items), s[Math.floor(s.length/2)].key,
    by((a,b)=>Math.max(...b.by_month)-Math.max(...a.by_month)), by((a,b)=>(b.name||b.key).length-(a.name||a.key).length)])]})()'''

# מסך 2: שום דבר לא גולש מהמסך, הטקסטים לא נוגעים זה בזה, הנקודות לא עולות על הטקסט, והתוויות של הגרף לא נוגעות זו בזו
CHECK = '''(()=>{const st=document.getElementById('stage').getBoundingClientRect(), sec=document.querySelector('.scr.on'), out=[];
  const r=s=>{const e=sec.querySelector(s);return e?e.getBoundingClientRect():null};
  const parts=['.l1','.big','.l3','.xtra','.sky'].map(s=>[s,r(s)]).filter(x=>x[1]);
  for(const [s,b] of parts){if(b.left<st.left-1||b.right>st.right+1||b.bottom>st.bottom+1)out.push(s+' outside the screen')}
  for(let i=1;i<parts.length;i++){if(parts[i][1].top<parts[i-1][1].bottom-1)out.push(parts[i][0]+' overlaps '+parts[i-1][0])}
  const sc=r('.sky'), l=window.__sky, above=parts.filter(x=>x[0]!=='.sky').pop();
  if(l&&above&&sc.top+l.dotsTop<above[1].bottom-1)out.push('dots reach the text');
  if(l&&l.over)out.push('calendar taller than its box');
  const labs=[...sec.querySelectorAll('.lab>span'),sec.querySelector('.sky .key')].filter(Boolean).map(e=>[e.className.split(' ')[0]+(e.textContent||'').slice(0,6),e.getBoundingClientRect()]);
  for(const [n,b] of labs)if(b.left<st.left-1||b.right>st.right+1||b.bottom>st.bottom+1)out.push(n+' outside the screen');
  for(let i=0;i<labs.length;i++)for(let j=i+1;j<labs.length;j++){const a=labs[i][1],b=labs[j][1];
    if(a.left<b.right-1&&b.left<a.right-1&&a.top<b.bottom-1&&b.top<a.bottom-1)out.push(labs[i][0]+' touches '+labs[j][0])}
  return out})()'''

# מסך 3: הבלוקים לא נוגעים זה בזה ולא גולשים, שם המקום נכנס ברוחב, והאצטדיונים נכנסים בקופסה שלהם
CHECK3 = '''(()=>{const st=document.getElementById('stage').getBoundingClientRect(), sec=document.querySelector('.scr.on'), out=[];
  const parts=['.q','.vnum','.unit','.typ','.bowls','.fill','.ven','.times','.vdesc'].map(s=>[s,sec.querySelector(s)]).filter(x=>x[1]).map(([s,e])=>[s,e.getBoundingClientRect()]);
  for(const [s,b] of parts){if(b.left<st.left-1||b.right>st.right+1||b.top<st.top||b.bottom>st.bottom+1)out.push(s+' outside the screen')}
  for(let i=1;i<parts.length;i++){if(parts[i][1].top<parts[i-1][1].bottom-1)out.push(parts[i][0]+' overlaps '+parts[i-1][0])}
  const v=sec.querySelector('.ven');if(v&&v.scrollWidth>v.clientWidth+2)out.push('venue name too wide');
  if(window.__views&&window.__views.over)out.push('stadiums do not fit');
  if(!sec.querySelector('.bowls'))out.push('no venue fits');
  return out})()'''

# מסך 4: החידה. הבלוקים בתוך המסך ולא נוגעים זה בזה, כל כרטיס בתוך המסך, הכיתוב מקוצר ולא נוגע בשורת התאריך,
# שורת התאריך והרשתות נכנסת ברוחב, המספר נכנס, ופסק הדין נכנס בשורה שלו. כרטיס בלי כריכה מדווח (לא נכשל).
CHECK4 = '''(()=>{const st=document.getElementById('stage').getBoundingClientRect(), sec=document.querySelector('.scr.on'), out=[];
  if(!sec||!sec.classList.contains('Q'))return ['not the quiz screen'];
  const parts=['.kick','.qh','.opts','.foot'].map(s=>[s,sec.querySelector(s)]).filter(x=>x[1]).map(([s,e])=>[s,e.getBoundingClientRect()]);
  for(const [s,b] of parts){if(b.left<st.left-1||b.right>st.right+1||b.top<st.top||b.bottom>st.bottom+1)out.push(s+' outside the screen')}
  for(let i=1;i<parts.length;i++){if(parts[i][1].top<parts[i-1][1].bottom-1)out.push(parts[i][0]+' overlaps '+parts[i-1][0])}
  const cards=[...sec.querySelectorAll('.opt')];if(cards.length<2)out.push('only '+cards.length+' options');
  cards.forEach((c,j)=>{const b=c.getBoundingClientRect(), n='card '+(j+1);
    if(b.left<st.left-1||b.right>st.right+1||b.bottom>st.bottom+1)out.push(n+' outside the screen');
    const cap=c.querySelector('.cap'), meta=c.querySelector('.meta'), vr=c.querySelector('.vrow'), cv=c.querySelector('.cvw');
    if(cap.getBoundingClientRect().bottom>meta.getBoundingClientRect().top+1)out.push(n+' caption runs into the date');
    if(meta.scrollWidth>meta.clientWidth+2)out.push(n+' date/networks too wide');
    if(vr.scrollWidth>vr.clientWidth+2||vr.getBoundingClientRect().bottom>b.bottom+1)out.push(n+' views do not fit');
    if(cv.getBoundingClientRect().bottom>b.bottom+1)out.push(n+' cover taller than the card');
    for(const t of c.querySelectorAll('.tag')){const r=t.getBoundingClientRect();if(getComputedStyle(t).opacity>0&&(r.top<st.top||r.left<st.left-1))out.push(n+' tag outside')}
    if(c.querySelector('.cv.tx'))out.push('(note) '+n+' has no cover')});
  const v=sec.querySelector('.verdict.on');if(v&&v.scrollWidth>v.clientWidth+2)out.push('verdict too wide');
  return out})()'''

# מסך 5: הקהל. הטקסט והצ'יפים בתוך המסך ולא נוגעים זה בזה, המספר נכנס ברוחב, שורת ההסבר עד שלוש שורות,
# יש מספיק מקום לסצנה, הסצנה לא עולה על הטקסט, ובתגובות הערימה מתחת לטקסט.
CHECK5 = '''(()=>{const st=document.getElementById('stage').getBoundingClientRect(), sec=document.querySelector('.scr.on'), out=[];
  if(!sec||!sec.classList.contains('A'))return ['not the audience screen'];
  const u=st.width/100, R=e=>e.getBoundingClientRect(), inside=(n,b)=>{if(b.left<st.left-1||b.right>st.right+1||b.top<st.top||b.bottom>st.bottom+1)out.push(n+' outside the screen')};
  const parts=['.lead','.hnum','.hunit','.hline'].map(s=>[s,sec.querySelector(s)]).filter(x=>x[1]).map(([s,e])=>[s,R(e)]);
  for(const [s,b] of parts)inside(s,b);
  for(let i=1;i<parts.length;i++){if(parts[i][1].top<parts[i-1][1].bottom-1)out.push(parts[i][0]+' overlaps '+parts[i-1][0])}
  const n=sec.querySelector('.hnum');if(R(n).width>st.width*.9+1)out.push('number too wide');
  const hl=sec.querySelector('.hline'), lh=parseFloat(getComputedStyle(hl).lineHeight);if(R(hl).height>lh*3.2)out.push('explanation longer than 3 lines');
  const textB=Math.max(...parts.map(x=>x[1].bottom));
  const chips=[...sec.querySelectorAll('.chip')].map((e,i)=>['chip '+(i+1),R(e)]);
  for(const [c,b] of chips){inside(c,b);if(b.top<textB+2*u)out.push(c+' runs into the text')}
  for(let i=0;i<chips.length;i++)for(let j=i+1;j<chips.length;j++){const a=chips[i][1],b=chips[j][1];
    if(a.left<b.right-1&&b.left<a.right-1&&a.top<b.bottom-1&&b.top<a.bottom-1)out.push(chips[i][0]+' touches '+chips[j][0])}
  const lg=sec.querySelector('.legend');if(lg){const b=R(lg);inside('legend',b);if(b.top<textB)out.push('legend runs into the text');
    for(const [c,cb] of chips)if(b.bottom>cb.top+1&&b.top<cb.bottom)out.push('legend touches '+c)}
  const a=window.__aud||{};if(a.over)out.push('scene taller than its box');if(a.zone<35)out.push('scene box only '+a.zone+'cqw');
  if(a.top!=null&&a.top*u+st.top<textB-1)out.push('bubbles reach the text');
  if(!a.n)out.push('empty scene');
  return out})()'''

# מסך 6: הרשת שלך. הטקסט בתוך המסך ולא נוגע בעצמו, שם הרשת נכנס ברוחב, השורה עד שלוש שורות, הכדורים מתחת לטקסט,
# הכיתובים שמתחת לכדורים לא נוגעים זה בזה ולא בצ'יפים, והצ'יפים לא נוגעים זה בזה.
CHECK6 = '''(()=>{const st=document.getElementById('stage').getBoundingClientRect(), sec=document.querySelector('.scr.on'), out=[];
  if(!sec||!sec.classList.contains('N'))return ['not the network screen'];
  const u=st.width/100, R=e=>e.getBoundingClientRect(), touch=(a,b)=>a.left<b.right-1&&b.left<a.right-1&&a.top<b.bottom-1&&b.top<a.bottom-1,
    inside=(n,b)=>{if(b.left<st.left-1||b.right>st.right+1||b.top<st.top||b.bottom>st.bottom+1)out.push(n+' outside the screen')};
  const parts=['.lead','.nname','.nline'].map(s=>[s,sec.querySelector(s)]).filter(x=>x[1]).map(([s,e])=>[s,R(e)]);
  for(const [s,b] of parts)inside(s,b);
  for(let i=1;i<parts.length;i++){if(parts[i][1].top<parts[i-1][1].bottom-1)out.push(parts[i][0]+' overlaps '+parts[i-1][0])}
  if(R(sec.querySelector('.nname')).width>st.width*.92+1)out.push('network name too wide');
  const nl=sec.querySelector('.nline');if(R(nl).height>parseFloat(getComputedStyle(nl).lineHeight)*3.2)out.push('line longer than 3 lines');
  const textB=Math.max(...parts.map(x=>x[1].bottom)), a=window.__net||{};
  if(a.orbTop*u+st.top<textB+1*u)out.push('orbs reach the text');if(a.R<11)out.push('orbs only '+a.R+'cqw');
  const caps=[...sec.querySelectorAll('.ocap')].map((e,i)=>['caption '+(i+1),R(e)]);
  for(const [c,b] of caps){inside(c,b);if(b.top<a.orbBottom*u+st.top)out.push(c+' runs into its orb')}
  if(caps.length===2&&touch(caps[0][1],caps[1][1]))out.push('captions touch');
  const chips=[...sec.querySelectorAll('.chip')].map((e,i)=>['chip '+(i+1),R(e)]);
  for(const [c,b] of chips){inside(c,b);for(const [d,cb] of caps)if(touch(b,cb)||b.top<cb.bottom+1*u&&b.bottom>cb.top)out.push(c+' touches '+d)}
  for(let i=0;i<chips.length;i++)for(let j=i+1;j<chips.length;j++)if(touch(chips[i][1],chips[j][1]))out.push(chips[i][0]+' touches '+chips[j][0]);
  return out})()'''

# רגע באמצע התנועה, לכל מסך (ברירת מחדל 4300ms, באמצע הנפילה של מסך 2); במסך 5 הקהל עדיין מתאסף ב-2300, ובמסך 6 הנוזל עוד עולה ב-2900
MOTION_AT = {'5': 2300, '6': 2900}

with sync_playwright() as pw:
    b = pw.chromium.launch(channel='chrome')
    ctx = b.new_context(viewport={'width': 1080, 'height': 1920}, device_scale_factor=1)
    pg = ctx.new_page()
    pg.on('console', lambda m: m.type == 'error' and errors.append(f'{pg.url}: {m.text}'))
    pg.on('pageerror', lambda e: errors.append(f'{pg.url}: {e}'))
    pg.goto(BASE + '?static')
    pg.wait_for_selector('body[data-ready]')
    keys = pg.evaluate('P.people.map(p=>p.key)')
    people = keys if args.all else [keys[int(i)] for i in args.idx.split(',')] if args.idx else ([w.strip() for w in args.people.split(',') if w.strip()] or pg.evaluate(PICK))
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
                pg.wait_for_timeout(MOTION_AT.get(c, 4300) if motion else 250)
                name = f'{slug[who]}-s{c}{tag}{"-motion" if motion else ""}.png'
                pg.screenshot(path=os.path.join(OUT, name))
                if c in ('2', '3', '4', '5', '6') and not motion:
                    bad = pg.evaluate({'2': CHECK, '3': CHECK3, '4': CHECK4, '5': CHECK5, '6': CHECK6}[c])
                    notes = [x for x in bad if x.startswith('(note)')]
                    bad = [x for x in bad if not x.startswith('(note)')]
                    if notes:
                        print(f'  {slug[who]}: {", ".join(notes)}')
                    if bad:
                        problems.append(f'{slug[who]} {who}: {", ".join(bad)}')
                print(name)
    b.close()

print('\n'.join(errors) if errors else 'no console errors')
print('\n'.join(problems) if problems else 'no layout problems')
print('->', OUT)
sys.exit(1 if errors or problems else 0)
