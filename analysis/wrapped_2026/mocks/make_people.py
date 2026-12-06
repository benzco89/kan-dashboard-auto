#!/usr/bin/env python3
"""Wrapped אישי לכל כתב: מי קיבל קרדיט באיזה פריט, ומה יצא מזה.

הקרדיט הוא מה שכתוב בכיתוב של הפוסט: @handle (אינסטגרם, טיקטוק) או שם באנגלית בסוף
(פייסבוק). אלה הכתבים בשטח, לא עורכי הסושיאל — העורכים לא מקבלים קרדיט בכיתוב.
פריט שיש בו שני כתבים נספר לשניהם.

הפלט, `mocks/people/people.js`, **לא נכנס לגיט** (הריפו ציבורי, וזה דירוג של אנשים בשמם).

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

NETS = ['facebook', 'instagram', 'tiktok', 'youtube']

# אותו אדם בכמה כתיבים (handle שונה בכל רשת, שם מלא בפייסבוק). נבדק ידנית מול רשימת הקרדיטים.
ALIAS = {
    'yaelciechanover': 'yaelicie', 'yaelciec': 'yaelicie',
    'tamaralmoglevy': 'almogtamar',
    'itsikzuarets': 'itsikz',
    'rubihammerschlag': 'rubih',
}
# השם לתצוגה בעברית: people/names.json ({"handle": "שם"}), גם הוא מחוץ לגיט. מי שאין לו שם מוצג לפי ה-handle.
_names = os.path.join(HERE, 'people', 'names.json')
NAMES = json.load(open(_names, encoding='utf-8')) if os.path.exists(_names) else {}


def key(s):
    k = re.sub(r'\d+$', '', re.sub(r'[^a-z0-9]', '', s.lower()))
    return ALIAS.get(k, k)


def credits(t):
    ks = {key(h) for h in re.findall(r'@([A-Za-z0-9_.]+)', t)}
    m = re.search(r'([A-Z][a-z]+(?: [A-Z][a-z]+){1,2})\s*$', t.strip())
    if m:
        ks.add(key(m.group(1)))
    return ks


a = pd.concat([F.norm(n) for n in NETS], ignore_index=True)
a['text'] = a['text'].fillna('').astype(str)
a['who'] = a['text'].map(credits)
a['hour'] = pd.to_numeric(a['time'].fillna('').astype(str).str[:2], errors='coerce')
a = a[~a['removed']]

base_net = a['network'].value_counts(normalize=True)
base_night = (a['hour'] >= 21).mean()
base_vpi = a['views'].median()
base_comments = (a['comments'] / a['views'].clip(lower=1)).median()
base_million = (a['views'] >= 1_000_000).mean()
people = {}
counts = pd.Series([k for s in a['who'] for k in s]).value_counts()
for k in counts[counts >= 50].index:
    d = a[a['who'].map(lambda s: k in s)]
    net = d['network'].value_counts(normalize=True)
    # ההצטיינות: איפה האדם הזה חורג הכי הרבה מהממוצע של כאן (כמו Accolades של Spotify for Artists)
    # בלי הצטיינות לפי רשת: הקרדיט נכתב הרבה יותר באינסטגרם (@handle), אז כל אחד "חורג" שם.
    weeks = pd.to_datetime(d['date']).dt.isocalendar().week.nunique()
    lift = {
        'night': (d['hour'] >= 21).mean() / base_night,
        'reach': d['views'].median() / base_vpi,
        'talk': (d['comments'] / d['views'].clip(lower=1)).median() / base_comments,
        'million': (d['views'] >= 1_000_000).mean() / base_million,
        'steady': weeks,   # מחולק בחציון של כולם אחרי הלולאה
    }
    top = d.nlargest(8, 'views')   # 8 כדי שיישארו 3 סיפורים גם כשאותו סיפור עלה בכמה רשתות
    with_story = [F.item(r) for _, r in top.iterrows()]
    people[k] = {
        'key': k, 'name': NAMES.get(k, ''),
        'items': len(d), 'views': int(d['views'].sum()),
        'over_1m': int((d['views'] >= 1_000_000).sum()),
        'by_net': {n: int((d['network'] == n).sum()) for n in NETS},
        'views_by_net': {n: int(d.loc[d['network'] == n, 'views'].sum()) for n in NETS},
        'busiest_month': d['date'].str[5:7].value_counts().idxmax(),
        'night_share': round(float((d['hour'] >= 21).mean()) * 100),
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
       'base': {'night_pct': round(base_night * 100), 'median_views': int(base_vpi),
                'credited_pct': round(float((a['who'].map(len) > 0).mean()) * 100)}}
os.makedirs(os.path.join(HERE, 'people'), exist_ok=True)
with open(os.path.join(HERE, 'people', 'people.js'), 'w', encoding='utf-8', newline='\n') as f:
    f.write('window.P=' + json.dumps(out, ensure_ascii=False, separators=(',', ':')) + ';\n')
print(len(ranked), 'people with 50+ credited items;', out['base']['credited_pct'], '% of items carry a credit')
for p in ranked[:12]:
    print(p['rank_views'], p['key'], p['items'], p['views'], p['accolade'], p['top'][0]['views'])
