"""אתר הסיכום השנתי לכתבים: תיקייה לכל כתב, עם הנתונים שלו בלבד.

    python build_site.py 0 60 35 43 7 41      # לפי המיקום ב-people.js
    python build_site.py --all
    python build_site.py --desk               # רק הסיכומים מ-desk.html: דסק הסושיאל (desk-<קוד>/), דסק החדשות באתר (site-desk-<קוד>/)
                                              # והגרסה המשולבת של שניהם (all-desk-<קוד>/), עם share-desk.html ו-desk/, desk_site/
    python build_site.py --desks              # דסק החוץ ודסק הערבים (people/desks.js, make_people.py --desks): <id>-desk-<קוד>/, אותו story.html
    python build_site.py --programs --all     # הסיכומים של התוכניות (people/programs.js, make_people.py --programs); אותו story.html
    python build_site.py --hub                # רק דף אחד, לבן, עם כל מה שנבנה (hub-<קוד>/): הדסק, התוכניות והכתבים

כותב ל-out/site/ (לא בגיט):
  _s/                  מה שמשותף לכולם: פונטים, רקעים, מוזיקה, data.js מצומצם (facts בלבד), ערים ומקומות
  <slug>/index.html    הסטורי (story.html), עם נתיבים ל-../_s/
  <slug>/share-d.html  כרטיס השיתוף (מסך 8)
  <slug>/people/people.js   רק הכתב הזה, בלי rank_views, ועם qnames: שמות של אחרים שמופיעים בכיתובים שלו
                            (רק כדי להוריד קרדיטים מסוף כותרות; בלי זה כל 72 השמות היו יושבים בקובץ)
  <slug>/img/          רק הכריכות של הפוסטים שלו
  robots.txt, index.html ריק
  links.txt            שם -> קישור. מקומי בלבד.

ה-slug: שם באנגלית מ-people/aliases.json (או ה-handle) ואחריו קוד אקראי של 6 תווים.
הקודים נשמרים ב-out/site_slugs.json, כך שבנייה חוזרת לא משנה קישורים שכבר נשלחו.
הסקריפט עצמו לא מכיל שמות (הם רק ב-people/ וב-out/, מחוץ לגיט).
"""
import hashlib, json, re, secrets, shutil, string, sys, time
from pathlib import Path

HERE = Path(__file__).resolve().parent
OUT = HERE / 'out' / 'site'
SLUGS = HERE / 'out' / 'site_slugs.json'
HOST = 'https://shana2026.benzcohq.com'   # ה-subdomain של האירוע; להחליף כאן אם משנים

DESK_KEY = 'דסק הסושיאל'
SHARED_DIRS = ['fonts', 'gen', 'audio']
STAMP = time.strftime('%y%m%d%H%M%S')
SHARED_FILES = ['sound.js', 'venues.json', 'cities.json']
HEAD_EXTRA = ('<meta name="robots" content="noindex,nofollow">'
              '<meta name="referrer" content="no-referrer">')


def load_js(path, var):
    s = path.read_text(encoding='utf-8')
    return json.loads(s[s.index('{'):s.rstrip().rstrip(';').rindex('}') + 1])


# גיבוי גס כשאין לשם כתיב באנגלית ב-aliases.json. אפשר לתקן ביד ב-out/site_slugs.json (הקוד נשאר).
HE2L = dict(zip('אבגדהוזחטיכךלמםנןסעפףצץקרשת',
                ['a', 'b', 'g', 'd', 'h', 'o', 'z', 'h', 't', 'i', 'k', 'k', 'l', 'm', 'm', 'n', 'n', 's', 'a', 'p', 'f', 'tz', 'tz', 'k', 'r', 'sh', 't']))


def latin_slug(name, aliases):
    al = aliases.get(name) or []
    full = [a for a in al if not a.startswith('@') and re.fullmatch(r"[A-Za-z][A-Za-z .'\-]+", a)]
    handles = [a[1:] for a in al if a.startswith('@')]
    base = full[0] if full else (handles[0] if handles else ''.join(HE2L.get(c, c) for c in name))
    return re.sub(r'[^a-z0-9]+', '-', base.lower()).strip('-') or 'r'


def code(n=6):
    abc = string.ascii_lowercase + string.digits
    return ''.join(secrets.choice(abc) for _ in range(n))


def ver(p):
    """גרסה לפי התוכן, לקבצים שהשרת שומר בדפדפן יום שלם (max-age=86400). בלי זה הטלפון של בן (9.12) המשיך עם sound.js ישן
    ולא ראה את הפתיח של כאן, אף שהדף עצמו היה חדש."""
    return hashlib.md5(p.read_bytes()).hexdigest()[:8]


def versioned(text):
    """../_s/<קובץ> -> ../_s/<קובץ>?v=<hash>, לכל קובץ שכבר נבנה ב-out/site/_s (ולכן build_shared רץ לפני rewrite)."""
    def one(m):
        f = OUT / '_s' / m.group(1)
        return m.group(0) + (f'?v={ver(f)}' if f.is_file() else '')
    return re.sub(r'\.\./_s/([\w./-]+?\.(?:js|json|mp3|mp4|jpg|png|webp|woff2|otf|svg))(?![\w?])', one, text)


def rewrite(html):
    """נתיבים יחסיים למשאבים המשותפים -> ../_s/ . הנתיבים של people/, img/ ו-share-d.html נשארים בתיקייה של הכתב."""
    for d in SHARED_DIRS:
        html = re.sub(rf'(?<![\w/.]){d}/', f'../_s/{d}/', html)
    html = html.replace('src="data.js"', 'src="../_s/data.js"').replace('src="sound.js"', 'src="../_s/sound.js"')
    for f in ('venues.json', 'cities.json'):
        html = html.replace(f"fetch('{f}')", f"fetch('../_s/{f}')")
    html = html.replace('<meta charset="utf-8">', '<meta charset="utf-8">' + HEAD_EXTRA, 1)
    assert HEAD_EXTRA in html, 'meta charset not found'
    html = versioned(html)
    # הקבצים של כל דף (הנתונים של הכתב או הדסק): גרסה לפי זמן הבנייה, כי הם נכתבים אחרי הדף
    for a, b in (('src="img/available.js"', f'src="img/available.js?v={STAMP}"'), ("+'.js\"", f"+'.js?v={STAMP}\""),
                 ('src="desk/desk.js"', f'src="desk/desk.js?v={STAMP}"'), ("'+DDIR+'/desk.js\"", f"'+DDIR+'/desk.js?v={STAMP}\"")):
        html = html.replace(a, b)
    return html


def woff2_fonts():
    """fonts/*.otf -> *.woff2 next to them: the same font in about half the bytes (Ben 9.12: "the page took a few seconds")."""
    from fontTools.ttLib import TTFont
    for f in (HERE / 'fonts').glob('*.otf'):
        w = f.with_suffix('.woff2')
        if not w.exists() or w.stat().st_mtime < f.stat().st_mtime:
            t = TTFont(f)
            t.flavor = 'woff2'
            t.save(w)


def build_shared():
    s = OUT / '_s'
    s.mkdir(parents=True, exist_ok=True)
    woff2_fonts()
    for d in SHARED_DIRS:
        shutil.copytree(HERE / d, s / d, dirs_exist_ok=True)
    for f in SHARED_FILES:
        shutil.copy2(HERE / f, s / f)
    # sound.js מביא את המוזיקה בנתיב יחסי למסמך (התיקייה של הכתב), לא לסקריפט
    (s / 'sound.js').write_text(versioned((HERE / 'sound.js').read_text(encoding='utf-8').replace("'audio/", "'../_s/audio/")), encoding='utf-8')
    W = load_js(HERE / 'data.js', 'W')
    (s / 'data.js').write_text('window.W=' + json.dumps({'facts': W['facts']}, ensure_ascii=False) + ';', encoding='utf-8')
    (OUT / 'robots.txt').write_text('User-agent: *\nDisallow: /\n', encoding='utf-8')
    (OUT / 'index.html').write_text('<!DOCTYPE html><meta charset="utf-8"><meta name="robots" content="noindex"><title>כאן חדשות</title>', encoding='utf-8')


def hub(slugs):
    """דף אחד עם כל מה שנבנה עד עכשיו. כתובת עם קוד משלה, כמו כל השאר; מי שמחזיק אותה רואה את כל הקישורים."""
    built = {k: v for k, v in slugs.items() if k != '__hub__' and (OUT / v).is_dir()}
    if '__hub__' not in slugs:
        slugs['__hub__'] = f'hub-{code(8)}'
    isdesk = lambda k, v: k == DESK_KEY or re.match(r'[a-z]+-desk-', v)
    groups = [('הדסקים', [(k, v) for k, v in built.items() if isdesk(k, v)]),
              ('התוכניות', [(k.split(': ', 1)[1], v) for k, v in built.items() if k.startswith('תוכנית: ')]),
              ('כתבים (דוגמאות)', [(k, v) for k, v in built.items() if not isdesk(k, v) and not k.startswith('תוכנית: ')])]
    esc = lambda t: t.replace('&', '&amp;').replace('<', '&lt;')
    li = ''.join(f'<h2>{g} <span>{len(xs)}</span></h2><ul>' + ''.join(
        f'<li><a href="../{v}/">{esc(k)}</a></li>' for k, v in xs) + '</ul>' for g, xs in groups if xs)
    d = OUT / slugs['__hub__']
    d.mkdir(parents=True, exist_ok=True)
    (d / 'index.html').write_text(f'''<!DOCTYPE html><html lang="he" dir="rtl"><meta charset="utf-8">{HEAD_EXTRA}
<meta name="viewport" content="width=device-width,initial-scale=1"><title>סיכום 2026 · כל הקישורים</title>
<style>@font-face{{font-family:SimplerPro;src:url(../_s/fonts/SimplerPro_HLAR-Bold.otf);font-weight:700}}
@font-face{{font-family:SimplerPro;src:url(../_s/fonts/SimplerPro_HLAR-Black.otf);font-weight:900}}
body{{margin:0;background:#0e0608;color:#fff;font:700 18px/1.4 SimplerPro,sans-serif;padding:28px 20px 60px;max-width:560px;margin-inline:auto}}
h1{{font-weight:900;font-size:34px;margin:0 0 4px}}p{{opacity:.7;margin:0 0 22px;font-size:15px}}
h2{{font-weight:900;font-size:22px;margin:26px 0 10px;color:#ff6a3d}}h2 span{{opacity:.6;font-size:15px}}
ul{{list-style:none;margin:0;padding:0;display:grid;gap:8px}}a{{display:block;padding:12px 16px;border-radius:12px;background:rgba(255,255,255,.08);color:#fff;text-decoration:none}}
a:active{{background:rgba(255,106,61,.35)}}</style>
<h1>סיכום 2026</h1><p>כל מה שנבנה עד עכשיו. הדף לא מקושר מאף מקום; כל קישור כאן הוא הכתובת שנשלחת.</p>{li}</html>''', encoding='utf-8')
    print('hub', slugs['__hub__'], sum(len(x) for _, x in groups), 'links')


def main(args):
    if args == ['--hub']:
        slugs = json.loads(SLUGS.read_text(encoding='utf-8'))
        hub(slugs)
        SLUGS.write_text(json.dumps(slugs, ensure_ascii=False, indent=1), encoding='utf-8')
        return
    desk = '--desk' in args
    desks = '--desks' in args
    prog = '--programs' in args
    args = [a for a in args if a not in ('--desk', '--desks', '--programs')]
    P = load_js(HERE / 'people' / ('desks.js' if desks else 'programs.js' if prog else 'people.js'), 'P')
    people = P['people']
    idx = list(range(len(people))) if args == ['--all'] or desks else [int(a) for a in args]
    aliases = json.loads((HERE / 'people' / 'aliases.json').read_text(encoding='utf-8'))
    imgs = load_js(HERE / 'img' / 'available.js', 'IMG_OK')
    names = {q['name'] for q in people if q.get('name')}
    if prog or desks:   # בתוכנית ובדסק: גם שמות הכתבים, כדי להוריד קרדיטים מסוף כותרות
        names |= {q['name'] for q in load_js(HERE / 'people' / 'people.js', 'P')['people'] if q.get('name')}
    if prog:
        sys.path.insert(0, str(HERE.parent))
        from programs import SLUG
    names = sorted(names, key=len, reverse=True)
    slugs = json.loads(SLUGS.read_text(encoding='utf-8')) if SLUGS.exists() else {}

    build_shared()   # קודם: rewrite נותן לכל קובץ משותף גרסה לפי מה שנבנה כאן
    story = rewrite((HERE / 'story.html').read_text(encoding='utf-8'))
    share = rewrite((HERE / 'share-d.html').read_text(encoding='utf-8'))

    links = []
    for i in idx:
        p = {k: v for k, v in people[i].items() if k != 'rank_views'}
        sk = ('תוכנית: ' + p['key']) if prog else p['key']
        if sk not in slugs:   # דסק: אותו קישור כמו בגרסה הקודמת (desk.html), המפתח הוא שם הדסק
            slugs[sk] = (f"{p['id']}-desk-{code()}" if desks else
                         f"{SLUG.get(p['key']) or latin_slug(p['name'], aliases)}-{code()}" if prog else f"{latin_slug(p['name'], aliases)}-{code()}")
        slug = slugs[sk]
        d = OUT / slug
        if d.exists():
            shutil.rmtree(d)
        (d / 'people').mkdir(parents=True)
        (d / 'img').mkdir()
        blob = json.dumps(p, ensure_ascii=False)
        others = [n for n in names if n != p['name'] and n in blob]
        data = {'kind': P.get('kind', 'person'), 'people': [p], 'n': P['n'], 'base': P['base'], 'qnames': others}
        (d / 'people' / 'people.js').write_text('window.P=' + json.dumps(data, ensure_ascii=False) + ';', encoding='utf-8')
        mine = {k: 1 for k in imgs if k.split('_', 1)[1] in blob}
        for k in mine:
            shutil.copy2(HERE / 'img' / f'{k}.jpg', d / 'img' / f'{k}.jpg')
        (d / 'img' / 'available.js').write_text('window.IMG_OK=' + json.dumps(mine) + ';', encoding='utf-8')
        (d / 'index.html').write_text(story, encoding='utf-8')
        (d / 'share-d.html').write_text(share, encoding='utf-8')
        links.append(f"{p['name']}\t{HOST}/{slug}/")
        print(f'{i:>3} {slug:<40} {len(mine):>3} covers, {len(others)} other names')

    if desk:
        # הסיכומים מ-desk.html (make_desk.py): כל אחד בתיקייה עם קוד משלה. אותו desk.html; מה שמשנה הוא ?d=,
        # ובאתר הוא קבוע בתוך הקבצים (ברירת המחדל של d), כי הקישור הוא בלי פרמטרים
        for key, dd, pre, dirs in ((DESK_KEY, '', 'desk-', ['desk']),
                                   ('דסק החדשות', 'site', 'site-desk-', ['desk_site']),                 # make_desk.py --site
                                   ('כאן חדשות: הסושיאל והאתר', 'all', 'all-desk-', ['desk', 'desk_site'])):   # ?d=all
            if key not in slugs:
                slugs[key] = f'{pre}{code()}'
            d = OUT / slugs[key]
            if d.exists():
                shutil.rmtree(d)
            for sub in dirs:
                (d / sub).mkdir(parents=True)
                for f in ('desk.js', 'mosaic.jpg', 'top.jpg', 'words.jpg'):   # הנתונים, הפסיפס, תמונת השער והפלייליסט
                    if (HERE / sub / f).exists():
                        shutil.copy2(HERE / sub / f, d / sub / f)
            for src, dst in (('desk.html', 'index.html'), ('share-desk.html', 'share-desk.html')):
                html = rewrite((HERE / src).read_text(encoding='utf-8'))
                if dd:
                    assert html.count(".get('d')||''") == 1, src
                    html = html.replace(".get('d')||''", f".get('d')||'{dd}'")
                (d / dst).write_text(html, encoding='utf-8')
            print(f"desk {slugs[key]}")

    SLUGS.write_text(json.dumps(slugs, ensure_ascii=False, indent=1), encoding='utf-8')
    # כל מה שנבנה עד עכשיו (לא רק בריצה הזו), כדי שבנייה חלקית לא תמחק קישורים מהרשימה
    links = [f"{k}\t{HOST}/{v}/" for k, v in slugs.items() if (OUT / v).is_dir()]
    (OUT / 'links.txt').write_text('\n'.join(links) + '\n', encoding='utf-8')


if __name__ == '__main__':
    a = sys.argv[1:]
    main(a if a == ['--hub'] or '--desks' in a or '--desk' in a or [x for x in a if x not in ('--desk', '--desks', '--programs')] else a + (['--all'] if '--programs' in a else ['0', '60', '35', '43', '7', '41']))
