"""אתר הסיכום השנתי לכתבים: תיקייה לכל כתב, עם הנתונים שלו בלבד.

    python build_site.py 0 60 35 43 7 41      # לפי המיקום ב-people.js
    python build_site.py --all
    python build_site.py --desk               # רק הסיכום של דסק הסושיאל (desk-<קוד>/), מ-desk.html, share-desk.html ו-desk/
    python build_site.py --programs --all     # הסיכומים של התוכניות (people/programs.js, make_people.py --programs); אותו story.html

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
import json, re, secrets, shutil, string, sys
from pathlib import Path

HERE = Path(__file__).resolve().parent
OUT = HERE / 'out' / 'site'
SLUGS = HERE / 'out' / 'site_slugs.json'
HOST = 'https://shana2026.benzcohq.com'   # ה-subdomain של האירוע; להחליף כאן אם משנים

DESK_KEY = 'דסק הסושיאל'
SHARED_DIRS = ['fonts', 'gen', 'audio']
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


def rewrite(html):
    """נתיבים יחסיים למשאבים המשותפים -> ../_s/ . הנתיבים של people/, img/ ו-share-d.html נשארים בתיקייה של הכתב."""
    for d in SHARED_DIRS:
        html = re.sub(rf'(?<![\w/.]){d}/', f'../_s/{d}/', html)
    html = html.replace('src="data.js"', 'src="../_s/data.js"').replace('src="sound.js"', 'src="../_s/sound.js"')
    for f in ('venues.json', 'cities.json'):
        html = html.replace(f"fetch('{f}')", f"fetch('../_s/{f}')")
    html = html.replace('<meta charset="utf-8">', '<meta charset="utf-8">' + HEAD_EXTRA, 1)
    assert HEAD_EXTRA in html, 'meta charset not found'
    return html


def build_shared():
    s = OUT / '_s'
    s.mkdir(parents=True, exist_ok=True)
    for d in SHARED_DIRS:
        shutil.copytree(HERE / d, s / d, dirs_exist_ok=True)
    for f in SHARED_FILES:
        shutil.copy2(HERE / f, s / f)
    # sound.js מביא את המוזיקה בנתיב יחסי למסמך (התיקייה של הכתב), לא לסקריפט
    (s / 'sound.js').write_text((HERE / 'sound.js').read_text(encoding='utf-8').replace("'audio/", "'../_s/audio/"), encoding='utf-8')
    W = load_js(HERE / 'data.js', 'W')
    (s / 'data.js').write_text('window.W=' + json.dumps({'facts': W['facts']}, ensure_ascii=False) + ';', encoding='utf-8')
    (OUT / 'robots.txt').write_text('User-agent: *\nDisallow: /\n', encoding='utf-8')
    (OUT / 'index.html').write_text('<!DOCTYPE html><meta charset="utf-8"><meta name="robots" content="noindex"><title>כאן חדשות</title>', encoding='utf-8')


def main(args):
    desk = '--desk' in args
    prog = '--programs' in args
    args = [a for a in args if a not in ('--desk', '--programs')]
    P = load_js(HERE / 'people' / ('programs.js' if prog else 'people.js'), 'P')
    people = P['people']
    idx = list(range(len(people))) if args == ['--all'] else [int(a) for a in args]
    aliases = json.loads((HERE / 'people' / 'aliases.json').read_text(encoding='utf-8'))
    imgs = load_js(HERE / 'img' / 'available.js', 'IMG_OK')
    names = {q['name'] for q in people if q.get('name')}
    if prog:   # בתוכנית: גם שמות הכתבים, כדי להוריד קרדיטים מסוף כותרות
        names |= {q['name'] for q in load_js(HERE / 'people' / 'people.js', 'P')['people'] if q.get('name')}
        sys.path.insert(0, str(HERE.parent))
        from programs import SLUG
    names = sorted(names, key=len, reverse=True)
    slugs = json.loads(SLUGS.read_text(encoding='utf-8')) if SLUGS.exists() else {}

    story = rewrite((HERE / 'story.html').read_text(encoding='utf-8'))
    share = rewrite((HERE / 'share-d.html').read_text(encoding='utf-8'))
    build_shared()

    links = []
    for i in idx:
        p = {k: v for k, v in people[i].items() if k != 'rank_views'}
        sk = ('תוכנית: ' + p['key']) if prog else p['key']
        if sk not in slugs:
            slugs[sk] = f"{SLUG.get(p['key']) or latin_slug(p['name'], aliases)}-{code()}" if prog else f"{latin_slug(p['name'], aliases)}-{code()}"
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
        # הסיכום של דסק הסושיאל (desk.html, make_desk.py): אותו אתר, תיקייה עם קוד משלה
        if DESK_KEY not in slugs:
            slugs[DESK_KEY] = f'desk-{code()}'
        d = OUT / slugs[DESK_KEY]
        if d.exists():
            shutil.rmtree(d)
        (d / 'desk').mkdir(parents=True)
        shutil.copy2(HERE / 'desk' / 'desk.js', d / 'desk' / 'desk.js')
        for f in ('mosaic.jpg', 'top.jpg'):   # מסך 9, הפסיפס (make_desk.py)
            if (HERE / 'desk' / f).exists():
                shutil.copy2(HERE / 'desk' / f, d / 'desk' / f)
        (d / 'index.html').write_text(rewrite((HERE / 'desk.html').read_text(encoding='utf-8')), encoding='utf-8')
        (d / 'share-desk.html').write_text(rewrite((HERE / 'share-desk.html').read_text(encoding='utf-8')), encoding='utf-8')   # מסך 10
        print(f"desk {slugs[DESK_KEY]}")

    SLUGS.write_text(json.dumps(slugs, ensure_ascii=False, indent=1), encoding='utf-8')
    # כל מה שנבנה עד עכשיו (לא רק בריצה הזו), כדי שבנייה חלקית לא תמחק קישורים מהרשימה
    links = [f"{k}\t{HOST}/{v}/" for k, v in slugs.items() if (OUT / v).is_dir()]
    (OUT / 'links.txt').write_text('\n'.join(links) + '\n', encoding='utf-8')


if __name__ == '__main__':
    a = sys.argv[1:]
    main(a if [x for x in a if x not in ('--desk', '--programs')] else a + (['--all'] if '--programs' in a else ['0', '60', '35', '43', '7', '41']))
