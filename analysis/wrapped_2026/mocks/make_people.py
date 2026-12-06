#!/usr/bin/env python3
"""Wrapped אישי לכל כתב: מי קיבל קרדיט באיזה פריט, ומה יצא מזה.

הקרדיט הוא מה שכתוב בכיתוב של הפוסט (ראו credits.py: @handle, שם באנגלית, שם בעברית בסוגריים
או אחרי רווח כפול). אלה הכתבים, לא עורכי הסושיאל — העורכים לא מקבלים קרדיט בכיתוב.
פריט שיש בו שני כתבים נספר לשניהם.

הפלט, `mocks/people/people.js`, וטבלת הכתיבים `people/aliases.json` **לא נכנסים לגיט** (הריפו ציבורי, וזה דירוג של אנשים בשמם).

    python analysis/wrapped_2026/mocks/make_people.py
"""
import json
import os
import re
import sys

import pandas as pd

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.dirname(HERE))
import findings as F  # noqa: E402

if hasattr(sys.stdout, 'reconfigure'):
    sys.stdout.reconfigure(encoding='utf-8', errors='replace')

from credits import credits, split_runs, yt_credits  # noqa: E402

NETS = ['facebook', 'instagram', 'tiktok', 'youtube']

# אותו אדם בכמה כתיבים: people/aliases.json ({"שם בעברית": ["@handle", "English Name", ...]}),
# נבנה ביד מרשימת הקרדיטים. גם הוא מחוץ לגיט. כתיב שלא ממופה נשאר אדם נפרד.
_aliases = os.path.join(HERE, 'people', 'aliases.json')
ALIASES = json.load(open(_aliases, encoding='utf-8')) if os.path.exists(_aliases) else {}
CANON = {sp: heb for heb, sps in ALIASES.items() if heb != '_' for sp in sps + [heb]}


a = pd.concat([F.norm(n) for n in NETS], ignore_index=True)
a = a[~a['removed']].copy()
a['text'] = a['text'].fillna('').astype(str)
raw = a['text'].map(credits)
# יוטיוב: הכותרת בלי קרדיט כמעט תמיד; הקרדיט בתיאור ("הכתבה של..."), שנמשך בנפרד
_desc = pd.read_csv(os.path.join(os.path.dirname(HERE), 'youtube_descriptions_2026.csv'), dtype=str).fillna('')
_ytc = dict(zip(_desc['video_id'], _desc['description'].map(yt_credits)))
yt = a['network'] == 'youtube'
raw[yt] = [r | _ytc.get(i, set()) for r, i in zip(raw[yt], a.loc[yt, 'id'])]
known = {k for s in raw for k in s if not k.startswith('RUN:')}
a['who'] = raw.map(lambda s: {CANON.get(k, k) for k in split_runs(s, known)})
a['hour'] = pd.to_numeric(a['time'].fillna('').astype(str).str[:2], errors='coerce')

a['night'] = a['hour'] >= 21
a['cpv'] = a['comments'] / a['views'].clip(lower=1)
a['m1'] = a['views'] >= 1_000_000
# כל מדד נמדד מול אותה רשת: ביוטיוב כתבות המהדורה עולות בערב, ובפייסבוק הצפיות אחרות.
# בלי זה, מי שהרבה ביוטיוב "חורג" בלילה רק בגלל הרשת.
BASE = {n: {'night': g['night'].mean(), 'reach': g['views'].median(), 'talk': g['cpv'].median(),
            'million': g['m1'].mean()} for n, g in a.groupby('network')}
NIGHT_NETS = [n for n in NETS if n != 'youtube']   # שעת ההעלאה ביוטיוב היא לוח המהדורה, לא הכתב


def lift_of(d, metric, nets=NETS):
    """ממוצע משוקלל (לפי מספר הפריטים) של מדד האדם ברשת / המדד של כל כאן באותה רשת."""
    num = den = 0.0
    for n, g in d[d['network'].isin(nets)].groupby('network'):
        if len(g) < 10 or not BASE[n][metric]:
            continue
        val = {'night': g['night'].mean(), 'reach': g['views'].median(), 'talk': g['cpv'].median(),
               'million': g['m1'].mean()}[metric]
        num += len(g) * val / BASE[n][metric]
        den += len(g)
    return num / den if den else 0.0


people = {}
counts = pd.Series([k for s in a['who'] for k in s]).value_counts()
for k in counts[counts >= 50].index:
    d = a[a['who'].map(lambda s: k in s)]
    # ההצטיינות: איפה האדם הזה חורג הכי הרבה מהממוצע של כאן (כמו Accolades של Spotify for Artists)
    # בלי הצטיינות לפי רשת: הקרדיט נכתב הרבה יותר באינסטגרם (@handle), אז כל אחד "חורג" שם.
    weeks = pd.to_datetime(d['date']).dt.isocalendar().week.nunique()
    lift = {
        'night': lift_of(d, 'night', NIGHT_NETS),
        'reach': lift_of(d, 'reach'),
        'talk': lift_of(d, 'talk'),
        'million': lift_of(d, 'million'),
        'steady': weeks,   # מחולק בחציון של כולם אחרי הלולאה
    }
    top = d.nlargest(8, 'views')   # 8 כדי שיישארו 3 סיפורים גם כשאותו סיפור עלה בכמה רשתות
    with_story = [F.item(r) for _, r in top.iterrows()]
    people[k] = {
        'key': k, 'name': k if not k.startswith('@') and re.search('[א-ת]', k) else '',
        'items': len(d), 'views': int(d['views'].sum()),
        'over_1m': int((d['views'] >= 1_000_000).sum()),
        'by_net': {n: int((d['network'] == n).sum()) for n in NETS},
        'views_by_net': {n: int(d.loc[d['network'] == n, 'views'].sum()) for n in NETS},
        'busiest_month': d['date'].str[5:7].value_counts().idxmax(),
        'night_share': round(float(d.loc[d['network'] != 'youtube', 'night'].mean()) * 100),
        'active_weeks': int(weeks), 'lift': lift,
        'top': with_story,
        'first': F.item(d.sort_values(['date', 'time']).iloc[0]),
    }

# "תמיד בפיד" נמדד מול הכתב הטיפוסי ברשימה, לא מול מספר שהוקלד
base_weeks = float(pd.Series([p['active_weeks'] for p in people.values()]).median())
for p in people.values():
    p['lift']['steady'] = p['lift']['steady'] / base_weeks
    p['lift'] = {k2: round(float(v), 2) for k2, v in p['lift'].items()}
    p['accolade'] = max(p['lift'], key=p['lift'].get)

ranked = sorted(people.values(), key=lambda p: -p['views'])
for i, p in enumerate(ranked):
    p['rank_views'] = i + 1
out = {'people': ranked, 'n': len(ranked),
       'base': {'night_pct': round(float(a.loc[a['network'] != 'youtube', 'night'].mean()) * 100), 'median_views': int(a['views'].median()),
                'credited_pct': round(float((a['who'].map(len) > 0).mean()) * 100),
                'credited_views_pct': round(float(a.loc[a['who'].map(len) > 0, 'views'].sum() / a['views'].sum()) * 100)}}
os.makedirs(os.path.join(HERE, 'people'), exist_ok=True)
with open(os.path.join(HERE, 'people', 'people.js'), 'w', encoding='utf-8', newline='\n') as f:
    f.write('window.P=' + json.dumps(out, ensure_ascii=False, separators=(',', ':')) + ';\n')
print(len(ranked), 'people with 50+ credited items;', out['base']['credited_pct'], '% of items carry a credit')
for p in ranked[:12]:
    print(p['rank_views'], p['key'], p['items'], p['views'], p['accolade'], p['top'][0]['views'])
