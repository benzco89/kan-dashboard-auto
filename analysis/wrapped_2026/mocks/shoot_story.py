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
    python analysis/wrapped_2026/mocks/shoot_story.py --all --screens 7            # ונחזור להתחלה (--extra nocv=1 בלי כריכה, rm=1 "פחות תנועה")

יוצא עם 1 אם הייתה שגיאת קונסול, או אם משהו במסך 2, 3, 4, 5, 6 או 7 גולש או נוגע בטקסט (במסכים 6 ו-7: גם אם מה שכתוב
על המסך לא תואם לנתונים).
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
ap.add_argument('--programs', action='store_true', help='the programme summaries (people/programs.js); screen 4 is the top 5')
ap.add_argument('--desks', action='store_true', help='the foreign and Arab desks (people/desks.js); screen 5 is the words of the year')
ap.add_argument('--site', action='store_true', help='the news desk on the site (people/site.js, make_site.py)')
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
  if(!sec.querySelector('.bowls')&&P.kind!=='site')out.push('no venue fits');   // באתר כתבה טיפוסית קטנה מכל עיר ברשימה: במקום זה, היום הכי עמוס
  const td=sec.querySelector('.tday');if(td){const b=td.getBoundingClientRect(), t=sec.querySelector('.typ').getBoundingClientRect();
    if(b.bottom>st.bottom+1)out.push('busiest day outside the screen');if(b.top<t.bottom-1)out.push('busiest day overlaps the line above')}
  return out})()'''

# מסך 4: החידה. הבלוקים בתוך המסך ולא נוגעים זה בזה, כל כרטיס בתוך המסך, הכיתוב מקוצר ולא נוגע בשורת התאריך,
# שורת התאריך והרשתות נכנסת ברוחב, המספר נכנס, ופסק הדין נכנס בשורה שלו. כרטיס בלי כריכה מדווח (לא נכשל).
CHECK4 = '''(()=>{const st=document.getElementById('stage').getBoundingClientRect(), sec=document.querySelector('.scr.on'), out=[];
  if(!sec||!sec.classList.contains('Q'))return ['not the quiz screen'];
  const parts=['.kick','.qh','.opts','.foot','.fnote5'].map(s=>[s,sec.querySelector(s)]).filter(x=>x[1]).map(([s,e])=>[s,e.getBoundingClientRect()]);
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
  if(/כאן כולה|כתב טיפוסי|מכתב /.test(sec.textContent))out.push('a comparison is on the screen');   // בן, 8.12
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
  if(nets.length!==((P.people[0].views_by_net.x||0)>0?5:4))out.push(nets.length+' network icons');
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
    // בן (8.12): בלי השוואות, אז אין גלולה של "בכאן כולה"
    if(pill)out.push('an "all of Kan" pill is back')}
  // הסדר בשורה, מימין לשמאל, הוא הסדר שהמסך הכריז עליו (הרשת הבולטת ראשונה)
  const mid=e=>{const b=R(e.querySelector('.ic'));return b.left+b.right}, seen=[...nets].sort((x,y)=>mid(y)-mid(x)).map(e=>e.dataset.n).join(' ');
  if(a.order&&seen!==a.order.join(' '))out.push('icons in the order '+seen+', expected '+a.order.join(' '));
  if(pill){const pb=R(pill);inside('pill',pb,scr,'the phone screen');for(const [n,b] of parts.concat(wds,row))if(touch(pb,b,0))out.push('pill covers '+n)}
  const sent=line.textContent;if(!sent.includes(pct(sh(a.net))))out.push('the sentence does not carry '+pct(sh(a.net)));
  if(/כאן כולה|כתב טיפוסי/.test(sec.textContent))out.push('a comparison is on the screen');
  return out})()'''

# מסך 7: ונחזור להתחלה. הכול מחושב כאן שוב מהנתונים, לא ממה שהמסך חישב: התאריך המוצג (עם "ב־" ונקודתיים; בלי "ב־" למי שהפוסט
# שלו הוחלף; עם נקודה למי שהתחיל מאוחר), הנוסח של השורה שמעליו לפי המצב (רגיל / הוחלף / מאוחר), "ומאז" (הפוסטים מהתאריך המוצג,
# לפי by_day), הימים ושורת הקצב למי שהתחיל מ-1 במרץ, והרשת והצפיות של הפוסט. כריכה: כשיש קובץ היא מוצגת ביחס האמיתי שלה, בלי
# חיתוך; כשאין, כרטיס טקסט (מדווח, לא נכשל). הכותרת: מתוך הכיתוב של הפוסט, בלי קישורים, @ או אמוג'י, עד שלוש שורות (ארבע בכרטיס
# טקסט), ולא גולשת. מי שהפוסט שלו הוחלף: "הפוסט הראשון" לא מופיע. אף פעם לא "פריט", "הצטרפת" או "חדש". ושום דבר לא גולש או נוגע.
CHECK7 = r'''(async()=>{const st=document.getElementById('stage').getBoundingClientRect(), sec=document.querySelector('.scr.on'), out=[];
  if(!sec||!sec.classList.contains('F'))return ['not the first-post screen'];
  const u=st.width/100, R=e=>e.getBoundingClientRect(), $=s=>sec.querySelector(s), a=window.__first||{}, qs=new URLSearchParams(location.search),
    tx=e=>e?(e.textContent||'').replace(/[\u200b\u200e\u200f\u202a-\u202e\u2066-\u2069]/g,'').replace(/\s+/g,' ').trim():null,
    op=e=>{let o=1;for(let x=e;x&&x!==sec;x=x.parentElement)o*=+getComputedStyle(x).opacity;return o}, n=v=>v.toLocaleString('en-US');
  // מהנתונים
  const pp=P.people.find(x=>x.key===qs.get('p'))||P.people[0], f=pp.first, day=s=>Date.UTC(+s.slice(0,4),+s.slice(5,7)-1,+s.slice(8,10))/864e5,
    MON=['ינואר','פברואר','מרץ','אפריל','מאי','יוני','יולי','אוגוסט','ספטמבר','אוקטובר','נובמבר','דצמבר'], NET={facebook:'פייסבוק',instagram:'אינסטגרם',tiktok:'טיקטוק',youtube:'יוטיוב'},
    mmdd=f.date.slice(5,7)+f.date.slice(8,10), since=Object.entries(pp.by_day).reduce((s,[k,v])=>s+(k>=mmdd?v:0),0), span=day(W.facts.period_to)-day(f.date),
    sw=!!f.swapped, late=f.date.slice(5)>='03-01', rate=span?since/span:0, pace=!late?'':rate>=1.1?'יותר מפוסט ביום':rate>=1?'פוסט ביום, בממוצע':rate>=.9?'כמעט פוסט ביום':'';
  if(!sw&&(pp.x?since>pp.items||pp.items-since>pp.x.tweets:since!==pp.items))out.push('the first post is not on the first day ('+since+' of '+pp.items+')');
  // הנוסח
  const you=P.kind==='program'||P.kind==='desk'?'שלכם':'שלך', want1=sw?`מהפוסטים הראשונים ${you} השנה,`:late?`הפוסט הראשון ${you} השנה עלה רק`:`הפוסט הראשון ${you} השנה עלה`;
  if(tx($('.fl1'))!==want1)out.push('line 1 says "'+tx($('.fl1'))+'"');
  const own=['.fh','.fl1','.fd','.fb'].map(s=>tx($(s))||'').join(' | ');
  if(sw&&/הפוסט הראשון/.test(own))out.push('swapped, but the screen says "the first post"');
  if(/פריט/.test(tx(sec)))out.push('"פריט" on the screen');if(/הצטרפ|חדש/.test(own))out.push('"joined/new" in the copy');
  // התאריך: מה שרואים בגלגלים, מימין לשמאל, והחלקים צמודים
  const vis=s=>[...sec.querySelectorAll(s)].filter(e=>getComputedStyle(e).visibility!=='hidden'), dI=vis('.fdw .fri'), mI=vis('.fmw .fri'), pre=$('.fpre'), col=$('.fcol');
  const got=(pre?tx(pre):'')+(dI.length===1?tx(dI[0]):'?')+' '+(mI.length===1?tx(mI[0]):'?')+tx(col), want=(sw?'':'ב־')+(+f.date.slice(8,10))+' ב'+MON[+f.date.slice(5,7)-1]+(late&&!sw?'.':':');
  if(got!==want)out.push('date says "'+got+'", the data says "'+want+'"');
  if(dI.length===1&&mI.length===1){const seq=[pre,dI[0],mI[0],col].filter(Boolean).map(R);
    for(let i=1;i<seq.length;i++){const gap=seq[i-1].left-seq[i].right;if(gap<-1||gap>(seq.length-i===2?6:1.6)*u)out.push('date part '+i+' is '+(gap/u).toFixed(1)+'cqw from the one before')}
    if(seq[0].right>st.right-2*u||seq[seq.length-1].left<st.left+2*u)out.push('date too wide')}
  // "ומאז"
  const s1=$('.fs1'), s2=$('.fs2'), pc=$('.fpace');
  if(tx($('.fnum'))!==n(since))out.push('since says '+tx($('.fnum'))+', the data says '+n(since));
  if(tx(s2)!==(late?'':'ומאז: ')+n(since)+' פוסטים.')out.push('since line says "'+tx(s2)+'"');
  if(late?tx(s1)!=='ומאז, ב־'+span+' ימים:':!!s1)out.push('days line says "'+tx(s1)+'", expected '+(late?span+' days':'none'));
  if((pc?tx(pc):'')!==pace)out.push('pace says "'+(pc?tx(pc):'')+'", expected "'+pace+'"');
  if(a.cumOK===false)out.push('the running count does not end on the total');
  // הכרטיס: כריכה ביחס האמיתי שלה, או כרטיס טקסט
  const key=f.network+'_'+f.id, has=!!(window.IMG_OK||{})[key]&&qs.get('nocv')!=='1', im=$('.fim'), pic=$('.fpic'), ttl=$('.ftitle')||$('.ftt'), cv=$('.fcv');
  if(has){if(!pic||!getComputedStyle(pic).backgroundImage.includes(key))out.push('the cover exists but is not shown');
    else{const g=new Image();g.src='img/'+key+'.jpg';await g.decode();const ar=g.naturalWidth/g.naturalHeight, dr=im.offsetWidth/im.offsetHeight;
      if(Math.abs(dr/ar-1)>.015)out.push('cover drawn at '+dr.toFixed(3)+', the file is '+ar.toFixed(3));
      if(im.offsetWidth<28*u||im.offsetHeight<22*u)out.push('cover only '+(im.offsetWidth/u).toFixed(0)+'x'+(im.offsetHeight/u).toFixed(0)+'cqw');
      if(getComputedStyle(pic).filter==='none')out.push('the cover does not look old')}}
  else{if(!im.classList.contains('tx')||$('.ftitle'))out.push('no cover, but not the text card');out.push('(note) no cover'+(qs.get('nocv')==='1'?' (forced)':''))}
  // הכותרת (מתוך הכיתוב, בלי להמציא), הרשת והצפיות
  const t=tx(ttl)||'', lh=parseFloat(getComputedStyle(ttl).lineHeight), nz=s=>s.replace(/[^\p{L}\p{N}]+/gu,''), raw=nz(f.text||''), tn=nz(t.replace(/…$/,''));
  if(!t)out.push('no title');
  if(/https?:|www\.|[@#]\S|\p{Extended_Pictographic}/u.test(t))out.push('link, handle or emoji in the title');
  if(ttl.offsetHeight>lh*(ttl.classList.contains('ftt')?4.2:3.2)||ttl.scrollHeight>ttl.clientHeight+1||ttl.scrollWidth>ttl.clientWidth+1)out.push('title too long for its box');
  if(t&&!raw.includes(tn.slice(0,12)))out.push('the title does not come from the post');else if(t&&!raw.includes(tn))out.push('(note) title is not one run of the post text: "'+t+'"');
  if(t.endsWith('…'))out.push('(note) title cut after "'+t.slice(-26,-1)+'"');
  if(tx($('.fmeta .ch'))!==NET[f.network])out.push('network says '+tx($('.fmeta .ch')));
  if(tx($('.fmeta b'))!==n(f.views))out.push('views say '+tx($('.fmeta b'))+', the data says '+n(f.views));
  // הפריסה: בתוך המסך, מתחת ללוגו, בסדר מלמעלה למטה, בלי נגיעות, והכול נראה
  const bug=R(document.getElementById('bug')), parts=[['heading','.fh'],['line 1','.fl1'],['date','.fd'],['card','.fcv'],['caption','.fcap'],['since','.fb']].map(([k,s])=>[k,$(s)]);
  for(const [k,e] of parts){const b=R(e);if(b.left<st.left+1.5*u||b.right>st.right-1.5*u||b.bottom>st.bottom-2*u)out.push(k+' outside the screen');if(op(e)<.99)out.push(k+' not fully shown')}
  for(const e of [ttl,$('.fmeta'),s1,s2,pc].filter(Boolean))if(op(e)<.99)out.push(e.className.split(' ')[0]+' not fully shown');
  if(R(parts[0][1]).top<bug.bottom)out.push('heading under the logo');
  for(let i=1;i<parts.length;i++){const up=R(parts[i-1][1]), b=R(parts[i][1]);if(b.top<up.bottom-(parts[i][0]==='caption'?.6*u:1))out.push(parts[i][0]+' overlaps '+parts[i-1][0])}
  const cb=R(cv);if(Math.abs((cb.left+cb.right)/2-(st.left+st.right)/2)>1.5*u)out.push('card off centre');
  if((a.frames||0)<3&&!a.rm)out.push('(note) only '+(a.frames||0)+' covers in the pile');
  return out})()'''

# מסך המילים (דסקים): כל השורות בתוך המסך, מילה שלא נחתכת, שורה מהפוסט בכל אחת, המספר לא נוגע במילה, וההערה מתחת לרשימה
CHECKW = '''(()=>{const st=document.getElementById('stage').getBoundingClientRect(), sec=document.querySelector('.scr.on'), out=[], R=e=>e.getBoundingClientRect();
  const rows=[...sec.querySelectorAll('.wr')];if(rows.length<6)out.push('only '+rows.length+' rows');
  for(const [i,w] of rows.entries()){const b=R(w);if(b.top<st.top||b.bottom>st.bottom+1)out.push('row '+(i+1)+' outside the screen');
    const wd=w.querySelector('.wd'), ln=w.querySelector('.ln'), wn=w.querySelector('.wn'), wt=w.querySelector('.wt');
    if(wd.scrollWidth>wd.clientWidth+1)out.push('word '+(i+1)+' cut');
    if(!ln.textContent.trim())out.push('row '+(i+1)+' has no line');
    if(R(wt).left<R(wn).right-1)out.push('count touches word in row '+(i+1))}
  const q=sec.querySelector('.qq'), n=sec.querySelector('.fnoteW');
  if(rows.length&&R(q).bottom>R(rows[0]).top+1)out.push('heading overlaps the list');
  if(n&&rows.length&&R(n).top<R(rows[rows.length-1]).bottom-1)out.push('note overlaps the list');
  if(n&&R(n).bottom>st.bottom+1)out.push('note outside the screen');
  return out})()'''
# מסכי האתר (עדכונים שוטפים, מקורות, סיום): כל רכיב בתוך המסך, שום טקסט לא גולש לרוחב, ורכיבים ברצף לא עולים זה על זה
CHECKS = '''(()=>{const st=document.getElementById('stage').getBoundingClientRect(), sec=document.querySelector('.scr.on'), out=[], R=e=>e.getBoundingClientRect();
  const box=sec.querySelector('.qw,.enw'), kids=[...box.children];
  for(const e of sec.querySelectorAll('.e')){const b=R(e);if(b.top<st.top-1||b.bottom>st.bottom+1||b.left<st.left-1||b.right>st.right+1)out.push((e.className.split(' ')[0])+' outside the screen');
    if(e.scrollWidth>e.clientWidth+2)out.push(e.className.split(' ')[0]+' text too wide')}
  for(let i=1;i<kids.length;i++){const a=R(kids[i-1]), b=R(kids[i]);if(b.height&&a.height&&b.top<a.bottom-1)out.push(kids[i].className.split(' ')[0]+' overlaps '+kids[i-1].className.split(' ')[0])}
  for(const l of sec.querySelectorAll('.lvr,.srr')){const k=[...l.children];for(let i=1;i<k.length;i++){const a=R(k[i-1]),b=R(k[i]);if(a.top<b.bottom&&b.top<a.bottom&&a.left<b.right-1&&b.left<a.right-1&&k[i].tagName!=='SPAN'||0)out.push('row parts touch')}}
  return out})()'''
BYID = {'count': CHECK, 'views': CHECK3, 'quiz': CHECK4, 'top5': CHECK4, 'aud': CHECK5, 'net': CHECK6, 'first': CHECK7, 'words': CHECKW,
        'live': CHECKS, 'src': CHECKS, 'end': CHECKS}

# רגע באמצע התנועה, לכל מסך (ברירת מחדל 4300ms, באמצע הנפילה של מסך 2); במסך 5 הקהל עדיין מתאסף ב-2300,
# במסך 6 האייקון כבר קפץ והתג עוד סופר ב-3000, ובמסך 7 המונה באמצע הגלילה אחורה והערימה מתקלפת ב-2400
MOTION_AT = {'5': 2300, '6': 3000, '7': 2400}

with sync_playwright() as pw:
    b = pw.chromium.launch(channel='chrome')
    ctx = b.new_context(viewport={'width': 1080, 'height': 1920}, device_scale_factor=1)
    pg = ctx.new_page()
    pg.on('console', lambda m: m.type == 'error' and errors.append(f'{pg.url}: {m.text}'))
    pg.on('pageerror', lambda e: errors.append(f'{pg.url}: {e}'))
    SET = '&set=programs' if args.programs else '&set=desks' if args.desks else '&set=site' if args.site else ''
    pg.goto(BASE + '?static' + SET)
    pg.wait_for_selector('body[data-ready]')
    keys = pg.evaluate('P.people.map(p=>p.key)')
    people = keys if args.all else [keys[int(i)] for i in args.idx.split(',')] if args.idx else ([w.strip() for w in args.people.split(',') if w.strip()] or pg.evaluate(PICK))
    slug = {k: f'{"g" if args.programs else "d" if args.desks else "s" if args.site else "p"}{keys.index(k):02d}' for k in people}
    with open(os.path.join(OUT, 'index.txt'), 'a', encoding='utf-8') as f:
        f.writelines(f'{slug[k]}\t{k}\n' for k in people)
    extra = (('&' + args.extra) if args.extra else '') + SET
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
                sid = pg.evaluate("document.querySelector('.scr.on').dataset.id")   # הבדיקה לפי המסך עצמו, לא לפי המספר (בדסק נוסף מסך)
                if sid in BYID and not motion:
                    bad = pg.evaluate(BYID[sid])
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
