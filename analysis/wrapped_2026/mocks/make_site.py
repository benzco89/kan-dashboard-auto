# -*- coding: utf-8 -*-
"""סיכום שנה לדסק החדשות באתר (בן, 9.12: "דסק שמתפעל את האתר"; "נתמקד בצ'ארטביט").

קורא את המשיכות של Chartbeat (raw/chartbeat, site/chartbeat_year.py) וכותב people/site.js
באותו מבנה כמו people/desks.js, עם kind:'site'. story.html?set=site מציג אותו.

חדשות = כתבות ועמודי עדכונים שוטפים תחת content/kan-news, עמוד המבזקים, לובי החדשות ועמוד הסקרים.
דף הבית (משותף לכל כאן), שידור חי, BOX, רדיו ומונדיאל לא נספרים.
מה פורסם השנה: מזהה הכתבה עולה עם הזמן; התאריך של כל פריט = היום שבו נקרא הכי הרבה (site/news.py).
הכל עד period_to של data.js (6.12), כמו שאר הסיכומים.
"""
import json
import os
import re
import sys
from pathlib import Path

import pandas as pd

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent))
sys.path.insert(0, str(HERE.parent / 'site'))
if hasattr(sys.stdout, 'reconfigure'):
    sys.stdout.reconfigure(encoding='utf-8', errors='replace')
import news as N  # noqa: E402
from month_words import _stem, has_stem, pick  # noqa: E402

W = json.loads(re.search(r'=\s*(\{.*\})\s*;?\s*$', (HERE / 'data.js').read_text(encoding='utf-8'), re.S).group(1))
TO = W['facts']['period_to']                      # '2026-12-06'
TOK = TO[5:7] + TO[8:10]
MON = ['ינואר', 'פברואר', 'מרץ', 'אפריל', 'מאי', 'יוני', 'יולי', 'אוגוסט', 'ספטמבר', 'אוקטובר', 'נובמבר', 'דצמבר']

py, dp, hp = (N.load(n) for n in ('paths_year', 'day_path', 'hour_path'))
dp['day'] = dp['tz_time'].str[:10]

# ── הצפיות: כל עמודי החדשות בשנה, פחות מה שנקרא אחרי period_to (מהפירוק היומי) ──
late = int(dp.loc[dp.news & (dp['day'] > TO), 'page_views'].sum())
views = int(py.loc[py.news, 'page_views'].sum()) - late

# ── מה פורסם: מזהה ≥ הסף, יום השיא = יום הפרסום ──
art = dp[dp.art].copy()
art['id'] = art['path'].str.extract(N.IDRE)[0].astype(int)
pk = art.groupby(['id', 'day'])['page_views'].sum().reset_index().sort_values('page_views', ascending=False).drop_duplicates('id')
jan = pk[(pk['day'] < '2026-02-01') & (pk['page_views'] >= 300)]
THR = int(jan['id'].quantile(.05)) - 500
peak = pk[(pk['id'] >= THR) & (pk['day'] <= TO)].set_index('id')['day']

a = py[py.art].copy()
a['id'] = a['path'].str.extract(N.IDRE)[0].astype(int)
a['live'] = a['path'].str.contains('/live-')
items = a[a['id'].isin(peak.index)].groupby('id').agg(
    path=('path', 'first'), title=('title', lambda s: max(s, key=len)),
    views=('page_views', 'sum'), live=('live', 'max')).reset_index()
items['date'] = items['id'].map(peak)
items['cat'] = items['path'].str.split('/').str[3]
print(f'items {len(items):,} (articles {(~items.live).sum():,}, live {items.live.sum():,}), threshold {THR}')

by_day = items['date'].str[5:7].add(items['date'].str[8:10]).value_counts().sort_index()
by_month = [int(items['date'].str[5:7].eq(f'{m:02d}').sum()) for m in range(1, 13)]
arts = items[~items.live]
median_post = int(arts['views'].median())


WANT = {}   # מפתח תמונה -> הנתיב באתר (התמונה: og:image של הכתבה, ראו --images)


def it(r):
    WANT[f'site_{r.id}'] = r.path
    return {'network': 'site', 'id': str(r.id), 'date': r.date, 'views': int(r.views), 'text': r.title}


top = [it(r) for r in arts.sort_values('views', ascending=False).head(12).itertuples()]

# ── עמודי עדכונים שוטפים: הכותרת מתחלפת כל הזמן, לכן מציגים לפי תאריך ──
lv = items[items.live].sort_values('views', ascending=False)
TITLE = py.drop_duplicates('path').set_index('path')['title']


def day_top_path(day):   # הכתבה (לא עמוד עדכונים) הכי נקראת באותו יום: מה שקרה אז, במילים ובתמונה שלה
    x = dp[dp.art & ~dp['path'].str.contains('/live-') & (dp['day'] == day)].sort_values('page_views', ascending=False)
    return x.iloc[0]['path'] if len(x) else ''


def day_top(day):
    return TITLE.get(day_top_path(day), '')


def img_of(path):
    m = re.search(N.IDRE, path or '')
    if not m:
        return None
    WANT[f'site_{m.group(1)}'] = path
    return f'site_{m.group(1)}'


live = {'pages': int(len(lv)), 'views': int(lv['views'].sum()),
        'top': [{'date': r.date, 'views': int(r.views), 'title': r.title, 'cat': r.cat, 'day_top': day_top(r.date),
                 'img': img_of(day_top_path(r.date))}
                for r in lv.head(4).itertuples()],
        'by_month': [int(lv['date'].str[5:7].eq(f'{m:02d}').sum()) for m in range(1, 13)]}

# ── היום הכי עמוס (צפיות בעמודי חדשות), מול יום רגיל (חציון) ──
dday = dp[dp.news & (dp['day'] <= TO)].groupby('day')['page_views'].sum()
bd = dday.idxmax()
top_day = {'date': bd, 'views': int(dday.max()), 'median': int(dday.median()),
           'x': round(float(dday.max() / dday.median()), 1), 'title': day_top(bd), 'img': img_of(day_top_path(bd))}
print('top day', top_day)

# ── שעות ──
hr = hp[hp.news].groupby(hp.loc[hp.news, 'tz_time'].astype(str).str[:2])['page_views'].sum()
by_hour = [int(hr.get(f'{h:02d}', 0)) for h in range(24)]

# ── המילה של כל חודש, מהכותרות: רק חודשים שבהם המילה באמת שולטת (20 כתבות ומעלה, פי 4 משאר השנה) ──
t = arts[arts['title'] != ''].copy()
t['m'] = t['date'].str[5:7]
wp = pick(list(t['title']), list(t['m']), set(), min_n=20)
# בכל חודש: המועמד עם הציון הכי גבוה מבין אלה שבאמת שולטים (20 כותרות ומעלה, פי 4 משאר השנה).
# מרץ: "איראן" (פי 3.2, כל השנה דיברו עליה) יורדת, "המלחמה" (פי 5.7) נשארת. יולי: "חוק" (פי 3.4) יורד, אין מילה.
words = []
for m, w in sorted(wp.items()):
    if m == '12':
        continue
    c = next((c for c in w['cands'] if c[1] >= 20 and c[2] >= 4), None)
    if not c:
        continue
    stem = ' '.join([_stem(c[0].split(' ')[0])] + c[0].split(' ')[1:])
    hit = t[(t['m'] == m) & t['title'].map(lambda s: has_stem(s, stem))].sort_values('views', ascending=False)
    if hit.empty:
        continue
    words.append({'month': MON[int(m) - 1], 'm': m, 'word': c[0], 'n': int(c[1]), 'partial': False,
                  'line': hit.iloc[0]['title'], 'img': img_of(hit.iloc[0]['path']), 'lift': c[2]})
print('words', [(w['m'], w['word'], w['n'], w['lift']) for w in words])

import datetime as _dt  # noqa: E402
weeks = len({_dt.date(2026, int(k[:2]), int(k[2:])).isocalendar()[1] for k in by_day.index})
p = {'key': 'news-site-desk', 'name': 'דסק החדשות', 'kind': 'site', 'items': int(len(items)), 'views': views,
     'by_month': by_month, 'by_day': {k: int(v) for k, v in by_day.items()}, 'active_weeks': weeks,
     'busiest_month': f'{max(range(12), key=lambda i: by_month[i]) + 1:02d}',
     'median_post': median_post, 'mean_post': int(arts['views'].mean()),
     'top': top, 'covers': [], 'early': [], 'first': None, 'accolade': None,
     'views_by_net': {'facebook': 0, 'instagram': 0, 'tiktok': 0, 'youtube': 0}, 'by_net': {},
     'likes': 0, 'comments': 0, 'shares': 0, 'ig_follows': 0, 'lift': {'talk': None, 'like': None, 'share': None, 'follow': None},
     'words': words, 'site': {'live': live, 'art_by_month': [int(arts['date'].str[5:7].eq(f'{m:02d}').sum()) for m in range(1, 13)],'by_hour': by_hour, 'top_day': top_day, 'articles': int(len(arts)),
                              'threshold': THR, 'source': 'Chartbeat'}}
P = {'kind': 'site', 'base': {'period_weeks': 49}, 'people': [p]}
(HERE / 'people' / 'site.js').write_text('window.P=' + json.dumps(P, ensure_ascii=False) + ';\n', encoding='utf-8')
print(f'views {views:,}, items {p["items"]:,}, median article {median_post:,}, weeks {weeks}')
print('live', live['pages'], live['views'], [(x['date'], x['views']) for x in live['top']])


# ── --images: התמונה הראשית של כל כתבה שמוצגת (og:image, כמו שהיא עולה בשיתוף), מהאתר הציבורי של כאן ──
def fetch_images():
    import html
    import requests
    img = HERE / 'img'
    img.mkdir(exist_ok=True)
    ua = {'User-Agent': 'Mozilla/5.0 (wrapped-2026 thumbnail fetch)'}
    for k, path in sorted(WANT.items()):
        if (img / f'{k}.jpg').exists():
            continue
        try:
            r = requests.get('https://' + path, headers=ua, timeout=30)
            m = (re.search(r'<meta[^>]+property="og:image"[^>]+content="([^"]+)"', r.text)
                 or re.search(r'content="([^"]+)"[^>]+property="og:image"', r.text))
            if not m:
                print(k, 'no og:image')
                continue
            # המקור, בלי rmode=pad (מוסיף פסים ליחס 1200x630). השרת מסרב לכל שינוי גודל אחר (404),
            # לכן מקטינים כאן: רוחב 1080 לכל היותר, JPEG
            u = html.unescape(m.group(1)).split('?')[0]
            i = requests.get(u, headers=ua, timeout=60)
            if i.status_code == 200 and len(i.content) > 2000:
                from io import BytesIO
                from PIL import Image
                im = Image.open(BytesIO(i.content)).convert('RGB')
                if im.width > 1080:
                    im = im.resize((1080, round(im.height * 1080 / im.width)), Image.LANCZOS)
                im.save(img / f'{k}.jpg', 'JPEG', quality=84)
                print(k, 'ok', im.size)
            else:
                print(k, 'image', i.status_code)
        except requests.RequestException as ex:
            print(k, 'FAILED', str(ex)[:100])
    have = sorted(f.stem for f in img.glob('*.jpg'))
    (img / 'available.js').write_text('window.IMG_OK=' + json.dumps({k: 1 for k in have}) + ';\n', encoding='utf-8', newline='\n')
    print(f'{sum(k in have for k in WANT)} of {len(WANT)} site images')


if '--images' in sys.argv:
    fetch_images()
