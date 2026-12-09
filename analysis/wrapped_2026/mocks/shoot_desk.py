#!/usr/bin/env python3
"""צילומים ובדיקות של desk.html (הסיכום של דסק הסושיאל), כמו shoot_story.py.

כל מסך (1 עד 10) במצב הסופי (&static) בשני גדלים: 1080×1920, וטלפון 390×844 (is_mobile, has_touch).
ואז מעבר תנועה (&mute, בערך 5 שניות אחרי הכניסה) לכל מסך. הכול ל-mocks/out/desk/ (לא בגיט).

צריך שרת על התיקייה (פורט 8437) ו-Chrome.

    python analysis/wrapped_2026/mocks/shoot_desk.py
    python analysis/wrapped_2026/mocks/shoot_desk.py --screens 2,7 --no-motion
    python analysis/wrapped_2026/mocks/shoot_desk.py --extra sel=2026-09-30 --screens 7
    python analysis/wrapped_2026/mocks/shoot_desk.py --pal a,b,c --strip --motion-screens 6,7

--pal a|b|c|a,b,c|all: מערכות הצבע החלופיות (?pal=). קבצים עם סיומת -pal_<x>. ריק = המראה הרגיל.
--strip: לכל פלטה, פס של 10 המסכים (1080, מוקטנים ל-360×640, שתי שורות של 5) ב-out/desk/pal_<x>_strip.jpg.
בריצה עם --pal נבדקת גם הניגודיות של כל טקסט על הרקע שלו (בערך: צבעי הרקע של כל ההורים, כולל שקיפות).

יוצא עם 1 אם: שגיאת קונסול או שגיאת עמוד, בקשה שחזרה עם 400 ומעלה, טקסט שיוצא מהמסך או נוגע בטקסט אחר,
טקסט שנחתך, מילה אסורה (יחיד, "פריט", השוואות), מספר על המסך שלא שווה למה שיש ב-DESK, או שמסך 9 (הפסיפס) לא צויר, או שאחת הצורות של התמונה לשיתוף (מסך 10) נכשלת בבדיקות של share-desk.html.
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
ap.add_argument('--screens', default='all')
ap.add_argument('--no-motion', action='store_true')
ap.add_argument('--motion-ms', type=int, default=5000)
ap.add_argument('--extra', default='')
ap.add_argument('--pal', default='')
ap.add_argument('--strip', action='store_true')
ap.add_argument('--motion-screens', default='')
ap.add_argument('--url', default=BASE, help='a built desk page, e.g. http://localhost:8437/out/site/<slug>/index.html')
ap.add_argument('--out', default='', help='subfolder of out/desk for this run')
args = ap.parse_args()
BASE = args.url
OUT = os.path.join(OUT, args.out) if args.out else OUT
pals = ['a', 'b', 'c'] if args.pal == 'all' else [x.strip() for x in args.pal.split(',') if x.strip()] or ['']
os.makedirs(OUT, exist_ok=True)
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
  // ניגודיות: צבע הטקסט (כולל שקיפות של ההורים) מול הרקע שנבנה מכל צבעי הרקע של ההורים, מהבמה ועד האלמנט
  const P=c=>{const m=c.match(/[\d.]+/g)||[0,0,0,0];return [+m[0],+m[1],+m[2],m[3]==null?1:+m[3]]};
  const over=(top,bot)=>[0,1,2].map(i=>top[i]*top[3]+bot[i]*(1-top[3])).concat(1);
  const lum=c=>{const f=v=>{v/=255;return v<=.03928?v/12.92:Math.pow((v+.055)/1.055,2.4)};return .2126*f(c[0])+.7152*f(c[1])+.0722*f(c[2])};
  const W0=st.width/100, seen=new Set();
  const tw2=document.createTreeWalker(sec,NodeFilter.SHOW_TEXT);let n2;
  while(document.body.classList.contains('pal')&&(n2=tw2.nextNode())){if(!n2.textContent.trim())continue;const el=n2.parentElement;if(seen.has(el)||!vis(el))continue;seen.add(el);
    const cs=getComputedStyle(el);let col=P(cs.color);if(col[3]<.05)continue;
    const chain=[];let op=1;for(let e=el;e;e=e.parentElement){const s=getComputedStyle(e);op*=+s.opacity;chain.push(P(s.backgroundColor));if(e.id==='stage')break}
    let bg=[0,0,0,1];for(const b of chain.reverse())if(b[3]>0)bg=over(b,bg);
    const fg=over([col[0],col[1],col[2],col[3]*op],bg), L1=lum(fg), L2=lum(bg), cr=(Math.max(L1,L2)+.05)/(Math.min(L1,L2)+.05);
    const fs=parseFloat(cs.fontSize)/W0, need=fs<4?3.8:3;
    if(cr<need)out.push(`low contrast ${cr.toFixed(2)} (need ${need}): `+n2.textContent.trim().slice(0,22))}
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
    pg.goto(BASE + '?static' + extra)   # --extra d=site: דסק החדשות באתר (desk_site/)
    pg.wait_for_selector('body[data-ready]')
    D = pg.evaluate('window.DESK')
    SOC = pg.evaluate('window.DESK_SOC||null')   # --extra d=all: הגרסה המשולבת, D הוא האתר
    if not D:
        print('desk/desk.js is missing (run make_desk.py)')
        sys.exit(1)
    fn = lambda n: f'{n:,}'
    # המסכים של הדסק הזה, מהדף עצמו (window.__ids): לדסק בלי מילים או בלי פסיפס אין את המסך, ובאתר יש מסכים משלו.
    # c הוא המספר בפועל; הבדיקות לפי שם המסך
    ACT = pg.evaluate('window.__ids')
    LOG = {str(k + 1): i for k, i in enumerate(ACT)}
    screens = list(LOG) if args.screens == 'all' else [s.strip() for s in args.screens.split(',') if s.strip() in LOG]

    def expected(c):
        """מספרים שחייבים להופיע במסך, ישר מ-DESK"""
        if c == 'open' and SOC:
            return [fn(SOC['items']), fn(D['items']), f"{SOC['views'] / 1e9:.2f}"]
        if c == 'wx':
            return [w['word'] for w in SOC['words']] + [w['word'] for w in D['words']]
        if c == 'ck':
            return [fn(max(D['hours']['pub'])), '21:00', '20:00']
        if c == 'pu':
            return [str(SOC['peak']['x']), str(D['peak']['x'])]
        if c == 'tp':
            return [f"{SOC['top']['views'] / 1e6:.1f}"]
        if c == 'rx':
            return [fn(v) for v in SOC['race_total'].values()] + [fn(v) for v in D['race_total'].values()]
        if c == 'share' and SOC:
            return [fn(SOC['items']), fn(D['items'])]
        if c == 'open':
            v = D['views']
            return [fn(D['items']), f'{v / 1e9:.2f}' if v >= 1e9 else None]
        if c == 'words':
            return [w['word'] for w in D['words']] + [fn(w['n']) for w in D['words']]
        if c == 'open3':
            return [D['openers'][0][0], fn(D['openers'][0][1])]
        if c == 'race':
            return [fn(v) for v in D['race_total'].values()] + list(D['race_total'].keys())
        if c == 'map':
            return [fn(D['world_count']), fn(D['israel_count']), D['israel'][0]['name']]
        if c == 'ach' and D.get('kind') == 'site':
            return [fn(D['ach']['night']['n']), str(D['live']['longest']['days']), str(D['records']['day']['x'])]
        if c == 'eve':
            return [fn(D['hours']['eve']), fn(D['hours']['pub'][20])]
        if c == 'live':
            return [fn(D['live']['pages'])]
        if c == 'life':
            return [f"{round(100 * D['life']['first2'])}%", fn(D['life']['alive90'])] + [fn(t['late']) for t in D['life']['tail']]
        if c == 'ach':
            a = D['ach']
            bm = a['million'].get('by_month') or [0]
            return [fn(a['streak']['days']), fn(a['night']['n']), fn(a['million']['n']), fn(a['almost']['missing']), fn(max(bm))] + (
                [fn(D['x']['tweets'])] if D.get('x') else [])
        if c == 'city':
            p = D['city_peak']
            return [fn(p['n']), f"{int(p['date'][8:10])}.{int(p['date'][5:7])}"]
        if c == 'swarm':
            return [f"{round(100 * x['views'] / D['views'])}%" for x in D['nets']]
        if c == 'mosaic':
            return [fn(D['items'])]
        if c == 'share':
            return [fn(D['items']), f"{D['views'] / 1e9:.2f}" if D['views'] >= 1e9 else None]
        return []

    for pal in pals:
      pq = f'&pal={pal}' if pal else ''
      ptag = tag + (f'-pal_{pal}' if pal else '')
      pk = f'pal {pal} ' if pal else ''
      for size, pg in pages.items():
        for c in screens:
            url = f'{BASE}?c={c}&static{extra}{pq}'
            pg.goto(url)
            pg.wait_for_selector('body[data-ready]')
            pg.wait_for_timeout(350)
            name = f's{c}-{size}{ptag}.png'
            pg.screenshot(path=os.path.join(OUT, name))
            if pg.evaluate('document.body.dataset.ready') == 'err':
                problems.append(f'{pk}s{c} [{size}]: the page failed to build')
                continue
            res = pg.evaluate(LAYOUT)
            bad = list(res['out'])
            text = res['text']
            lc = LOG[c]
            if lc == 'share':
                # התמונה לשיתוף: כל צורה בכל פלטה, הבדיקות של הדף עצמו (גלישה, חפיפה, ניגודיות, מילים אסורות)
                fr = next((f for f in pg.frames if 'share-desk' in f.url), None)
                if not fr:
                    bad.append('share frame missing')
                else:
                    fr.wait_for_selector('body[data-ready]')
                    for fm in fr.evaluate('window.__forms'):
                        for pl in fr.evaluate('window.__pals'):
                            r = fr.evaluate(f'window.__paint("{fm}","{pl}")')
                            bad += [f'share {fm}/{pl}: {x}' for x in r['out']]
                            text += ' ' + ' '.join(r['data']['shown'])
            if lc == 'mosaic':
                # הפסיפס: בודקים שהתמונות נטענו ושהקנבס צויר (לפחות אחד מכמה פיקסלים בתוך הלוגו לא כהה)
                px = pg.evaluate("(()=>{const c=document.querySelector('.scr.on canvas.ms');if(!c)return null;const x=c.getContext('2d');return Math.max(...[[.5,.2],[.15,.36],[.85,.36],[.5,.5]].map(([u,v])=>{const d=x.getImageData(c.width*u|0,c.height*v|0,1,1).data;return d[0]+d[1]+d[2]}))})()")
                if not px or px < 60:
                    bad.append(f'mosaic not drawn (pixel sum {px})')
            m = BANNED.search(text)
            if m:
                bad.append(f'banned wording on screen: "{m.group(0)}"')
            for want in expected(lc):
                if want and want not in text:
                    bad.append(f'missing from screen: {want}')
            if bad:
                problems.append(f'{pk}s{c} [{size}]: ' + ' | '.join(bad))
            print(name, 'ok' if not bad else f'{len(bad)} problem(s)')

      if not args.no_motion:
        pg = pages['1080']
        mscreens = [x.strip() for x in args.motion_screens.split(',') if x.strip()] or screens
        for c in mscreens:
            pg.goto(f'{BASE}?c={c}&mute{extra}{pq}')
            pg.wait_for_selector('body[data-ready]')
            pg.wait_for_timeout(args.motion_ms)
            name = f's{c}-motion{ptag}.png'
            pg.screenshot(path=os.path.join(OUT, name))
            print(name)

      if args.strip and pal:
        from PIL import Image
        W, H = 360, 640
        strip = Image.new('RGB', (W * 5 + 4 * 12, H * (-(-len(ACT) // 5)) + 12 * (-(-len(ACT) // 5) - 1)), (20, 20, 20))
        for k, c in enumerate([str(x) for x in range(1, len(ACT) + 1)]):
            f = os.path.join(OUT, f's{c}-1080{ptag}.png')
            if not os.path.exists(f):
                continue
            im = Image.open(f).convert('RGB').resize((W, H), Image.LANCZOS)
            # מימין לשמאל, כמו הסיפור עצמו
            strip.paste(im, ((4 - k % 5) * (W + 12), (k // 5) * (H + 12)))
        sp = os.path.join(OUT, f'pal_{pal}_strip.jpg')
        strip.save(sp, quality=88)
        print(sp)
    b.close()

print('\n'.join(errors) if errors else 'no console/page/HTTP errors')
print('\n'.join(problems) if problems else 'no layout, wording or number problems')
print('->', OUT)
sys.exit(1 if errors or problems else 0)
