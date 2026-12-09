"""כמה כבד כל מסך בטלפון: קצב פריימים ומה לוקח את הזמן, במעבד מואט (כמו טלפון ביניים).

    python perf_desk.py                         # דסק הסושיאל, כל המסכים, עם מוזיקה
    python perf_desk.py --extra d=site --screens 1,3,4
    python perf_desk.py --variant nograin       # אותו דבר בלי שכבה אחת, כדי לראות כמה היא עולה

בן (9.12): "כשפתחתי בטלפון שלי כמה מהקטעים ... קצת ריצד ולא זרם". הבדיקה הזו מודדת במקום לנחש:
לכל מסך 5 שניות של אנימציה, וזמן כל פריים (requestAnimationFrame), וכמה מהזמן הלך לסגנון, פריסה, סקריפט וציור.
המספרים מהדפדפן במחשב (גם מואט) לא שווים לטלפון, אבל ההשוואה בין גרסאות כן.
"""
import argparse, json, statistics
from playwright.sync_api import sync_playwright

ap = argparse.ArgumentParser()
ap.add_argument('--url', default='http://localhost:8437/desk.html')
ap.add_argument('--extra', default='')
ap.add_argument('--screens', default='all')
ap.add_argument('--cpu', type=float, default=4)
ap.add_argument('--secs', type=float, default=5)
ap.add_argument('--variant', default='base', help='base | mute | nomusic | nograin | noglass | nomesh | nobeat | none')
args = ap.parse_args()

CSS = {
    'nograin': '.grainC{display:none!important}',
    'noglass': '*{-webkit-backdrop-filter:none!important;backdrop-filter:none!important}',
    'nomesh': '.mesh{display:none!important}',
    'none': '.grainC,.mesh{display:none!important}*{-webkit-backdrop-filter:none!important;backdrop-filter:none!important}',
}

MEASURE = """async(ms)=>{const t=[];let last=performance.now();const end=last+ms;
  await new Promise(r=>{const f=n=>{t.push(n-last);last=n;n<end?requestAnimationFrame(f):r()};requestAnimationFrame(f)});
  return t}"""

with sync_playwright() as pw:
    br = pw.chromium.launch(channel='chrome', args=['--autoplay-policy=no-user-gesture-required'])
    ctx = br.new_context(viewport={'width': 390, 'height': 844}, device_scale_factor=3, is_mobile=True, has_touch=True)
    pg = ctx.new_page()
    if args.variant == 'nomusic':   # בלי להוריד את המוזיקה בכלל: כמה עולה ההורדה והפענוח שלה
        pg.route('**/*.mp3', lambda r: r.abort())
    cdp = ctx.new_cdp_session(pg)
    cdp.send('Performance.enable')
    extra = ('&' + args.extra) if args.extra else ''
    pg.goto(args.url + '?static' + extra)
    pg.wait_for_selector('body[data-ready]')
    ids = pg.evaluate("window.__ids||[...document.querySelectorAll('.scr')].map(e=>e.dataset.id||'?')")   # story.html: בלי __ids
    todo = range(1, len(ids) + 1) if args.screens == 'all' else [int(x) for x in args.screens.split(',')]
    cdp.send('Emulation.setCPUThrottlingRate', {'rate': args.cpu})
    rows = []
    for c in todo:
        q = f"?c={c}{extra}" + ('&mute' if args.variant in ('mute', 'nomusic') else '')
        pg.goto(args.url + q)
        pg.wait_for_selector('body[data-ready]')
        if args.variant in CSS:
            pg.add_style_tag(content=CSS[args.variant])
        if args.variant == 'nobeat':
            pg.evaluate("document.documentElement.style.setProperty=()=>{}")
        if args.variant not in ('mute', 'nomusic'):   # המוזיקה מתחילה בהקשה הראשונה. SND סגור בתוך הדף, אז מדליקים דרך כפתור הסאונד:
            try:                      # הקשה מכבה (הוא דלוק כברירת מחדל), השנייה מדליקה ומתחילה, בלי לעבור מסך
                pg.wait_for_selector('#snd:not([hidden])', timeout=15000)
                pg.click('#snd'); pg.click('#snd')
            except Exception:
                print('  (no music)')
        pg.wait_for_timeout(600)
        m0 = {m['name']: m['value'] for m in cdp.send('Performance.getMetrics')['metrics']}
        ft = pg.evaluate(MEASURE, int(args.secs * 1000))[1:]
        m1 = {m['name']: m['value'] for m in cdp.send('Performance.getMetrics')['metrics']}
        d = {k: (m1[k] - m0[k]) / args.secs * 100 for k in ('RecalcStyleDuration', 'LayoutDuration', 'ScriptDuration', 'TaskDuration')}
        fps = len(ft) / (sum(ft) / 1000)
        slow = sum(1 for x in ft if x > 34) / len(ft)
        rows.append((c, ids[c - 1], fps, statistics.quantiles(ft, n=20)[18], slow, d))
        print(f"{c:>2} {ids[c-1]:<7} fps {fps:5.1f}  p95 {rows[-1][3]:6.1f}ms  slow {slow:4.0%}  "
              f"style {d['RecalcStyleDuration']:4.1f}%  layout {d['LayoutDuration']:4.1f}%  script {d['ScriptDuration']:4.1f}%  busy {d['TaskDuration']:5.1f}%", flush=True)
    br.close()
    print(f"[{args.variant}] mean fps {statistics.mean(r[2] for r in rows):.1f}, worst {min(rows, key=lambda r: r[2])[1]} {min(r[2] for r in rows):.1f}")
