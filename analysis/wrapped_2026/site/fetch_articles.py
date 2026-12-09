# -*- coding: utf-8 -*-
"""שעת הפרסום והתמונה של כל כתבה, מהעמוד הציבורי שלה באתר של כאן (בן, 9.12: "Yes, build").

Chartbeat לא יודע מתי כתבה פורסמה, רק מתי קראו אותה. בעמוד עצמו יש datePublished (JSON-LD) ו-og:image.
קורא את כל הכתבות ועמודי העדכונים ב-paths_year שהמזהה שלהם מעל FLOOR (קצת מתחת לסף של 2026, כדי לראות את הגבול),
וכותב raw/chartbeat/articles.csv (לא בגיט). אפשר לעצור ולהמשיך: מה שכבר נקרא לא נקרא שוב.

    python analysis/wrapped_2026/site/fetch_articles.py            # הכול, 4 בקשות במקביל
    python analysis/wrapped_2026/site/fetch_articles.py --limit 50 # ניסיון
    python analysis/wrapped_2026/site/fetch_articles.py --images 650 [--ids 1,2]   # תמונות השער לפסיפס (mocks/img/site_<id>.jpg)
"""
import csv
import html
import re
import sys
import threading
import time
from concurrent.futures import ThreadPoolExecutor

import requests

import news as N

FLOOR = 975_000            # הסף של 2026 יצא 985,386 (make_site.py); 10 אלף מזהים מתחתיו, כדי לבדוק שהוא נכון
OUT = N.R / 'articles.csv'
UA = {'User-Agent': 'Mozilla/5.0 (wrapped-2026 article dates)'}
COLS = ['id', 'path', 'published', 'og_image', 'og_title', 'status']
PUB = re.compile(r'"datePublished"\s*:\s*"([^"]+)"')
OGI = (re.compile(r'<meta[^>]+property="og:image"[^>]+content="([^"]+)"'), re.compile(r'content="([^"]+)"[^>]+property="og:image"'))
OGT = (re.compile(r'<meta[^>]+property="og:title"[^>]+content="([^"]*)"'), re.compile(r'content="([^"]*)"[^>]+property="og:title"'))


def first(pats, t):
    for p in pats:
        m = p.search(t)
        if m:
            return html.unescape(m.group(1))
    return ''


def one(row):
    i, path = row
    for k in range(3):
        try:
            r = requests.get('https://' + path, headers=UA, timeout=40)
            if r.status_code != 200:
                return {'id': i, 'path': path, 'published': '', 'og_image': '', 'og_title': '', 'status': r.status_code}
            m = PUB.search(r.text)
            return {'id': i, 'path': path, 'published': m.group(1) if m else '', 'og_image': first(OGI, r.text),
                    'og_title': first(OGT, r.text), 'status': 200}
        except requests.RequestException:
            time.sleep(3 * (k + 1))
    return {'id': i, 'path': path, 'published': '', 'og_image': '', 'og_title': '', 'status': 'error'}


def main():
    py = N.load('paths_year')
    a = py[py.art].copy()
    a['id'] = a['path'].str.extract(N.IDRE)[0].astype(int)
    a = a[a['id'] >= FLOOR].sort_values('page_views', ascending=False).drop_duplicates('id')
    done = set()
    if OUT.exists():
        with open(OUT, encoding='utf-8') as f:
            done = {int(r['id']) for r in csv.DictReader(f) if r['status'] == '200'}
    todo = [(int(r.id), r.path) for r in a.itertuples() if int(r.id) not in done]
    if '--limit' in sys.argv:
        todo = todo[:int(sys.argv[sys.argv.index('--limit') + 1])]
    print(f'{len(a):,} pages from id {FLOOR:,}; {len(done):,} already read; {len(todo):,} to read', flush=True)
    new = not OUT.exists()
    lock = threading.Lock()
    with open(OUT, 'a', encoding='utf-8', newline='') as f, ThreadPoolExecutor(4) as ex:
        w = csv.DictWriter(f, COLS)
        if new:
            w.writeheader()
        t0 = time.time()
        for k, res in enumerate(ex.map(one, todo), 1):
            with lock:
                w.writerow(res)
            if k % 200 == 0:
                f.flush()
                print(f'{k:,}/{len(todo):,}  {time.time() - t0:.0f}s', flush=True)
    print('done', flush=True)


def images(n):
    """תמונות השער של n הכתבות הנקראות (לא עמודי עדכונים) ל-mocks/img/site_<id>.jpg, לפסיפס של desk.html (25x24 אריחים).
    שרת התמונות של כאן מחזיר רק את המקור (כל פרמטר גודל אחר: 404), אז מורידים אותו ומקטינים כאן."""
    from io import BytesIO
    from PIL import Image
    import json
    img = N.R.parent.parent / 'mocks' / 'img'
    with open(OUT, encoding='utf-8') as f:
        rows = {int(r['id']): r for r in csv.DictReader(f) if r['status'] == '200' and r['og_image'] and '/live-' not in r['path']}
    py = N.load('paths_year')
    a = py[py.art & ~py['path'].str.contains('/live-')].copy()
    a['id'] = a['path'].str.extract(N.IDRE)[0].astype(int)
    v = a[a['id'] >= 985_386].groupby('id')['page_views'].sum().sort_values(ascending=False)
    top = [i for i in v.index if i in rows][:n]
    if '--ids' in sys.argv:   # ועוד כתבות מסוימות (העטיפה של מילה במסך 2 של desk.html, make_desk.py מדפיס אותן)
        top += [int(x) for x in sys.argv[sys.argv.index('--ids') + 1].split(',') if int(x) in rows]
    todo = [i for i in top if not (img / f'site_{i}.jpg').exists()]

    def get(i):
        for k in range(3):
            try:
                r = requests.get(rows[i]['og_image'].split('?')[0], headers=UA, timeout=40)
                if r.status_code != 200:
                    return r.status_code
                im = Image.open(BytesIO(r.content)).convert('RGB')
                if im.width > 1080:
                    im = im.resize((1080, round(im.height * 1080 / im.width)), Image.LANCZOS)
                im.save(img / f'site_{i}.jpg', quality=84, optimize=True)
                return 200
            except (requests.RequestException, OSError):
                time.sleep(3 * (k + 1))
        return 'error'
    print(f'{len(todo):,} covers to download', flush=True)
    with ThreadPoolExecutor(4) as ex:
        res = list(ex.map(get, todo))
    print('covers', {s: res.count(s) for s in set(res)}, flush=True)
    # img/available.js: אותו קובץ ש-make_site.py כותב (story.html יודע מראש אילו תמונות יש)
    have = sorted(p.stem for p in img.glob('*.jpg'))
    (img / 'available.js').write_text('window.IMG_OK=' + json.dumps({k: 1 for k in have}) + ';\n', encoding='utf-8', newline='\n')


if __name__ == '__main__':
    if '--images' in sys.argv:
        images(int(sys.argv[sys.argv.index('--images') + 1]))
    else:
        main()
