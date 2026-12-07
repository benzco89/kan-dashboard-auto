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
    python analysis/wrapped_2026/mocks/shoot_story.py --all --screens 6            # איפה בלטת (--extra net=facebook|instagram|tiktok|youtube, או nf=0 לסדר קבוע)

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

# מסך 6: איפה בלטת (מסך בית של טלפון). הכותרת, המשפט והטלפון בתוך המסך ולא נוגעים זה בזה; המשפט עד שלוש שורות; הטלפון
# מספיק גדול. בתוך הטלפון: שום תווית או מספר לא יוצאים מהמסך שלו ולא נוגעים זה בזה. האייקון שקפץ והתג שלו בתוך המסך של
# הסיפור (מותר להם לצאת מהטלפון), לא מכסים אייקון, שם או מספר של רשת אחרת ולא נוגעים בווידג'טים; "בכאן כולה" בתוך מסך
# הטלפון, מתחת לאייקון, ולא נוגע בשום טקסט. המספרים שעל המסך הם המספרים שבנתונים. בלי רשת בולטת: שום אייקון לא קופץ.
# הרשת הבולטת ראשונה מימין והשאר בסדר הקבוע (?nf=0: כולן בסדר הקבוע); הבדיקה משווה לסדר שהמסך הכריז עליו.
CHECK6 = '''(()=>{const st=document.getElementById('stage').getBoundingClientRect(), sec=document.querySelector('.scr.on'), out=[];
  if(!sec||!sec.classList.contains('N'))return ['not the network screen'];
  const u=st.width/100, R=e=>e.getBoundingClientRect(), $=s=>sec.querySelector(s), $$=s=>[...sec.querySelectorAll(s)], a=window.__net||{},
    touch=(x,y,m=1)=>x.left<y.right-m&&y.left<x.right-m&&x.top<y.bottom-m&&y.top<x.bottom-m,
    inside=(n,b,box=st,w='the screen')=>{if(b.left<box.left-1||b.right>box.right+1||b.top<box.top-1||b.bottom>box.bottom+1)out.push(n+' outside '+w)},
    shown=e=>+getComputedStyle(e).opacity>.05, name=e=>e.className.split(' ')[0]+' "'+(e.textContent||'').trim().slice(0,10)+'"';
  // המספרים מחושבים כאן שוב מהנתונים עצמם, לא ממה שהמסך חישב
  const pp=P.people.find(x=>x.key===new URLSearchParams(location.search).get('p'))||P.people[0], K=W.facts.share_views,
    sh=n=>pp.views?100*(pp.views_by_net[n]||0)/pp.views:0, pct=v=>v>0&&v<.5?'<1%':Math.round(v)+'%';
  const head=R($('.nhead')), line=$('.nline'), lb=R(line), ph=R($('.ph')), scr=R($('.ph-scr')), bug=R(document.getElementById('bug'));
  inside('heading',head);inside('sentence',lb);inside('phone',ph);
  if(head.top<bug.bottom)out.push('heading under the logo');if(head.width>st.width*.92+1)out.push('heading too wide');
  if(lb.height>parseFloat(getComputedStyle(line).lineHeight)*3.2)out.push('sentence longer than 3 lines');
  if(ph.top<head.bottom+2*u)out.push('phone runs into the heading');if(ph.bottom>lb.top-2*u)out.push('phone runs into the sentence');
  if(ph.width<50*u)out.push('phone only '+(ph.width/u).toFixed(1)+'cqw');
  // בתוך הטלפון
  const q=scr.width/94.2, texts=$$('.ph .lb,.ph .shr,.ph .sb .tm,.ph .sb .st,.ph .srch,.ph .cal>*').filter(shown).map(e=>[name(e),R(e)]);
  for(const [n,b] of texts)inside(n,b,scr,'the phone screen');
  for(let i=0;i<texts.length;i++)for(let j=i+1;j<texts.length;j++)if(touch(texts[i][1],texts[j][1]))out.push(texts[i][0]+' touches '+texts[j][0]);
  for(const e of $$('.ph .lb'))if(R(e).width>21.5*q)out.push(name(e)+' wider than its column');
  const nets=$$('.ph .net'), hot=$('.ph .net.hot'), pill=$('.ph .pill'), others=nets.filter(e=>e!==hot);
  if(nets.length!==4)out.push(nets.length+' network icons');
  const parts=others.flatMap(e=>[['icon '+e.dataset.n,R(e.querySelector('.ic'))],['name '+e.dataset.n,R(e.querySelector('.lb'))]])
    .concat($$('.ph .shr').map(e=>['share '+e.dataset.n,R(e)]));
  const wds=$$('.ph .wd').map((e,i)=>['widget '+(i+1),R(e)]), row=$$('.ph .g0 .cell:not(.net)').map(e=>['app',R(e)]);
  for(const e of $$('.ph .shr')){const v=e.textContent.trim(), n=e.dataset.n;if(v!==pct(sh(n)))out.push('share of '+n+' says '+v+', the data says '+pct(sh(n)))}
  for(const e of others)if(((pp.by_net[e.dataset.n]||0)>0)!==!!$('.ph .shr[data-n="'+e.dataset.n+'"]'))out.push('share of '+e.dataset.n+' shown/hidden against the data');
  if(a.fall){if(hot||$('.ph .bdg'))out.push('fallback with a popped icon');if($$('.ph .shr').length<2)out.push('fallback without shares')}
  else{if(!hot)return out.concat('no popped icon');
    const hi=R(hot.querySelector('.ic')), bd=R(hot.querySelector('.bdg')), bt=hot.querySelector('.bdg').textContent.trim();
    inside('popped icon',hi);inside('badge',bd);
    if(hot.dataset.n!==a.net)out.push('popped '+hot.dataset.n+' but the network is '+a.net);
    if(bt!==pct(sh(a.net)))out.push('badge says '+bt+', the data says '+pct(sh(a.net)));
    if(hi.width<1.6*14.4*q)out.push('popped icon is not bigger');if(!touch(bd,hi,0))out.push('badge is not on the popped icon');
    for(const [n,b] of parts.concat(wds,row)){if(touch(hi,b,0))out.push('popped icon covers '+n);if(touch(bd,b,0))out.push('badge covers '+n)}
    if(hi.top<head.bottom+1*u||bd.top<head.bottom+1*u)out.push('popped icon reaches the heading');
    if(!pill)out.push('no "all of Kan" pill');
    else{const pt=pill.textContent.replace(/\\s+/g,' ').trim();if(!pt.endsWith(' '+pct(K[a.net])))out.push('pill says "'+pt+'", Kan is '+pct(K[a.net]));
      if(R(pill).top<hi.bottom)out.push('pill touches the popped icon')}}
  // הסדר בשורה, מימין לשמאל, הוא הסדר שהמסך הכריז עליו (הרשת הבולטת ראשונה)
  const mid=e=>{const b=R(e.querySelector('.ic'));return b.left+b.right}, seen=[...nets].sort((x,y)=>mid(y)-mid(x)).map(e=>e.dataset.n).join(' ');
  if(a.order&&seen!==a.order.join(' '))out.push('icons in the order '+seen+', expected '+a.order.join(' '));
  if(pill){const pb=R(pill);inside('pill',pb,scr,'the phone screen');for(const [n,b] of parts.concat(wds,row))if(touch(pb,b,0))out.push('pill covers '+n)}
  const sent=line.textContent;if(!sent.includes(pct(sh(a.net))))out.push('the sentence does not carry '+pct(sh(a.net)));
  if(!a.fall&&!sent.includes(pct(K[a.net])))out.push('the sentence does not carry Kan '+pct(K[a.net]));
  return out})()'''

# רגע באמצע התנועה, לכל מסך (ברירת מחדל 4300ms, באמצע הנפילה של מסך 2); במסך 5 הקהל עדיין מתאסף ב-2300,
# ובמסך 6 האייקון כבר קפץ והתג עוד סופר ב-3000
MOTION_AT = {'5': 2300, '6': 3000}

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
