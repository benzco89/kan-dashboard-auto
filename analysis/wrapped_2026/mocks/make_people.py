#!/usr/bin/env python3
"""Wrapped אישי לכל כתב: מי קיבל קרדיט באיזה פריט, ומה יצא מזה.

הקרדיט הוא מה שכתוב בכיתוב של הפוסט (ראו credits.py: @handle, שם באנגלית, שם בעברית בסוגריים
או אחרי רווח כפול). אלה הכתבים, לא עורכי הסושיאל — העורכים לא מקבלים קרדיט בכיתוב.
פריט שיש בו שני כתבים נספר לשניהם.

הפלט, `mocks/people/people.js`, וטבלת הכתיבים `people/aliases.json` **לא נכנסים לגיט** (הריפו ציבורי, וזה דירוג של אנשים בשמם).

    python analysis/wrapped_2026/mocks/make_people.py
    python analysis/wrapped_2026/mocks/make_people.py --programs   # אותו דבר לכל תוכנית (programs.py) → people/programs.js
    python analysis/wrapped_2026/mocks/make_people.py --desks      # דסק החוץ ודסק הערבים (people/desks.json) → people/desks.js

עם --programs "אדם" הוא תוכנית: פוסט שייך לה כשהכיתוב מסמן אותה (תגית, שם במירכאות וכו', ראו programs.py),
ותוכנית נכנסת מ-30 פוסטים. התגים נמדדים מול התוכנית הטיפוסית ברשימה, באותה דרך.

עם --desks (בן, 8.12: "הם יותר כמו כתבים וקשבים") "אדם" הוא דסק: פוסט שייך לו כשאחד האנשים שלו
מופיע בכיתוב (או בתיאור, ביוטיוב), בכל כתיב — אותו זיהוי כמו make_desk.py --desk. רק שני דסקים,
אז אין "דסק טיפוסי": ה-lift מול כאן כולה, בלי תג. ומהסיכום של make_desk.py נלקחת המילה של כל חודש.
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
from programs import NO_SUMMARY, programs, spellings  # noqa: E402

PROG = '--programs' in sys.argv
DESKS = '--desks' in sys.argv
GROUP = PROG or DESKS   # פנייה ברבים, טופ 5, X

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
if PROG:
    # ביוטיוב שם התוכנית בתיאור, לא בכותרת
    _ytd = dict(zip(_desc['video_id'], _desc['description']))
    a['who'] = [programs(t + ' ' + (_ytd.get(i, '') if n == 'youtube' else '')) for t, i, n in zip(a['text'], a['id'], a['network'])]
if DESKS:
    _cfg = {k: v for k, v in json.load(open(os.path.join(HERE, 'people', 'desks.json'), encoding='utf-8')).items() if not k.startswith('_')}

    def _sp(nm, extra):   # כמו make_desk.py: כל הכתיבים מ-aliases.json, ה-handle, ומקף במקום רווח
        sp = {x.lstrip('@') for x in ALIASES.get(nm, []) + extra} | {nm, nm.replace(' ', '-')}
        return sp | {' '.join(nm.split()[:-1]) + '-' + nm.split()[-1]}
    DSPELL = {c['name']: sorted({x for nm, ex in c['members'].items() for x in _sp(nm, ex)}, key=len, reverse=True) for c in _cfg.values()}
    DRE = {k: re.compile('|'.join(re.escape(x) for x in v), re.I) for k, v in DSPELL.items()}
    DID = {c['name']: did for did, c in _cfg.items()}
    _ytd = dict(zip(_desc['video_id'], _desc['description']))
    a['who'] = [{k for k, rx in DRE.items() if rx.search(t + ' ' + (_ytd.get(i, '') if n == 'youtube' else ''))}
                for t, i, n in zip(a['text'], a['id'], a['network'])]

v = a['views'].clip(lower=1)
for c in ('comments', 'shares', 'likes', 'follows'):
    a[c] = pd.to_numeric(a[c], errors='coerce')
a['r_talk'], a['r_share'], a['r_like'] = a['comments'] / v, a['shares'] / v, a['likes'] / v
a['m1'] = a['views'] >= 1_000_000
a['grp'] = a['network'] + '/' + a['type'].fillna('')   # רילס מול רילס, תמונה מול תמונה

# ── התגים (ההצטיינות) ──────────────────────────────────────────────────────────────
# כמו Accolades של Spotify for Artists. כל מדד נמדד מול אותה רשת ואותו סוג פריט, ואז מחולק
# בכתב הטיפוסי ברשימה (לא בכל כאן: פריטים של כתבים חזקים מראש מפריטים בלי קרדיט).
# בן, 6.12: בלי תג לפי שעה או תדירות — את אלה מחליט העורך. מהרעיונות החדשים נשארו
# אהוב הקהל, מביא עוקבים, עובר מיד ליד (נפלו: וואטסאפ, בעלייה, פרסום ראשון; ראו RESEARCH.md).
TAGS = ['million', 'reach', 'talk', 'like', 'share', 'follow']
BAR, CAP = 1.4, 12   # תג רק מעל ×1.4 מהכתב הטיפוסי; עד 12 לתג, כדי שיהיה גיוון
_base = {g: x for g, x in a.groupby('grp')}


def lift(d, col, nets=None):
    """ממוצע משוקלל (לפי פריטים) של חציון האדם / חציון כאן, באותה רשת+סוג."""
    num = den = 0.0
    for g, x in d.groupby('grp'):
        if nets and g.split('/')[0] not in nets:
            continue
        b, x = _base[g][col].dropna(), x[col].dropna()
        if len(x) < 10 or len(b) < 30 or not b.median() or not x.median():
            continue
        num += len(x) * x.median() / b.median()
        den += len(x)
    return num / den if den else float('nan')


def raw_tags(d):
    ig = d[d['network'] == 'instagram']
    all_ig = a[a['network'] == 'instagram']
    return {
        'million': d['m1'].mean(),   # מול כולם; רק מי שיש לו 5 מעל מיליון יכול לקבל (להלן)
        'reach': lift(d, 'views'),
        'talk': lift(d, 'r_talk'),
        'like': lift(d, 'r_like'),
        'share': lift(d, 'r_share', ['facebook', 'instagram', 'tiktok']),     # ביוטיוב אין שיתופים
        # רוב הפוסטים מביאים 0 עוקבים, אז סכום מול סכום ולא חציון; רק עם 40 פריטים באינסטגרם
        'follow': (ig['follows'].sum() / ig['views'].sum()) / (all_ig['follows'].sum() / all_ig['views'].sum())
                  if len(ig) >= 40 else float('nan'),
    }


def credit_line(d, k):
    """כיתוב אמיתי שבו רואים את הקרדיט: הפריט הכי נצפה שהשם מופיע בכיתוב שלו כמו שהוא.
    בשביל מסך "ככה מצאנו אותך" (person.html), שמדגיש את השם בתוך הכיתוב. יוטיוב לא, כי שם
    הקרדיט בתיאור ולא בכותרת."""
    spell = DSPELL[k] if DESKS else sorted(spellings(k) if PROG else {s.lstrip('@') for s in ALIASES.get(k, []) + [k]}, key=len, reverse=True)
    for _, r in d[d['network'] != 'youtube'].sort_values('views', ascending=False).head(40).iterrows():
        t = r['text']
        for s in spell:
            m = re.search(r'@?' + re.escape(s), t, re.I)
            if m:
                # הכיתוב המלא, לא 220 התווים של F.item: אצל כחמישית מהאנשים הקרדיט בא אחרי החיתוך
                full = ' '.join(''.join(ch for ch in t if ch not in F.BIDI).split())
                return {**F.item(r), 'text': full, 'credit': m.group(0)}
    return None


FIRST_PICK = {k: v for k, v in json.load(open(os.path.join(HERE, 'first_pick.json'), encoding='utf-8')).items()
              if not k.startswith('_')}


def first_post(d):
    """הפוסט הראשון של השנה; אם הוא קשה (first_pick.json), הפוסט שנבחר במקומו. 'swapped' מסמן את ההחלפה."""
    s = d.sort_values(['date', 'time'])
    r = s.iloc[0]
    alt = FIRST_PICK.get(str(r['id']))
    if alt:
        m = s[s['id'].astype(str) == alt]
        assert len(m), f'first_pick: {alt} not among this person\'s posts'
        return {**F.item(m.iloc[0]), 'swapped': True}
    return F.item(r)


people = {}
counts = pd.Series([k for s in a['who'] for k in s]).value_counts()
for k in counts[counts >= (30 if GROUP else 50)].index:
    d = a[a['who'].map(lambda s: k in s)]
    weeks = pd.to_datetime(d['date']).dt.isocalendar().week.nunique()
    top = d.nlargest(20 if GROUP else 8, 'views')   # 8 כדי שיישארו 3 סיפורים גם כשאותו סיפור עלה בכמה רשתות; לתוכניות 20, בשביל טופ 5
    ig = d[d['network'] == 'instagram']
    people[k] = {
        'key': k, 'name': k if not k.startswith('@') and re.search('[א-ת]', k) else '',
        'items': len(d), 'views': int(d['views'].sum()),
        # מסך 3: פוסט טיפוסי. חציון (פוסט ויראלי אחד לא מזיז אותו); הממוצע רק לפאנל ההערות
        'median_post': int(d['views'].median()), 'mean_post': int(d['views'].mean()),
        'over_1m': int(d['m1'].sum()),
        'by_net': {n: int((d['network'] == n).sum()) for n in NETS},
        'views_by_net': {n: int(d.loc[d['network'] == n, 'views'].sum()) for n in NETS},
        'busiest_month': d['date'].str[5:7].value_counts().idxmax(),
        'by_month': [int((d['date'].str[5:7] == f'{m:02d}').sum()) for m in range(1, 13)],
        # מסך 2, לוח השנה: כמה פוסטים בכל יום ("MMDD": n), רק ימים שהיה בהם פוסט
        'by_day': {k.replace('-', ''): int(n) for k, n in sorted(d['date'].str[5:10].value_counts().items())},
        'active_weeks': int(weeks), 'ig_follows': int(ig['follows'].sum()),
        'shares': int(d['shares'].sum()), 'likes': int(d['likes'].sum()), 'comments': int(d['comments'].sum()),
        'raw': raw_tags(d),
        'top': [F.item(r) for _, r in top.iterrows()],
        # לפתיחה: הכי נצפים מהרשתות שיש להן כריכה (טיקטוק לא: אין לנו כריכות משם, בן 7.12)
        'covers': [F.item(r) for _, r in d[d['network'] != 'tiktok'].nlargest(6, 'views').iterrows()],
        # מסך "ונחזור להתחלה": פוסט ראשון קשה מוחלף בפוסט שנבחר ביד ב-first_pick.json (בן 7.12)
        'first': first_post(d),
        'early': [F.item(r) for _, r in d.sort_values(['date', 'time']).head(12).iterrows()],
        'caption': credit_line(d, k),
    }

# מול הכתב הטיפוסי, ואז חלוקה: קודם מי שיש לו הכי מעט אפשרויות, כל אחד לוקח את החזק שלו שעוד יש בו מקום
typical = {t: pd.Series([p['raw'][t] for p in people.values()]).median() for t in TAGS}
if DESKS:   # שני דסקים הם לא "טיפוסי": מול כאן כולה (raw כבר מחולק בחציון של כאן), ובלי תג
    typical = {t: 1.0 for t in TAGS}
for p in people.values():
    p['lift'] = {t: (None if pd.isna(p['raw'][t]) else round(float(p['raw'][t] / typical[t]), 2)) for t in TAGS}
    if p['over_1m'] < 5:   # "מועדון" של פריט אחד מעל מיליון הוא לא מועדון
        p['lift']['million'] = None
    del p['raw']
    p['accolade'] = None
used = {t: 0 for t in TAGS}
elig = lambda p: {t: x for t, x in p['lift'].items() if x is not None and x >= BAR}
for p in ([] if DESKS else sorted(people.values(), key=lambda p: (len(elig(p)), -max(elig(p).values(), default=0)))):
    for t, x in sorted(elig(p).items(), key=lambda kv: -kv[1]):
        if used[t] < CAP:
            p['accolade'], used[t] = t, used[t] + 1
            break

ranked = sorted(people.values(), key=lambda p: -p['views'])


def merge_x(p, tw, views):
    """הציוצים של הצוות (תוכנית/דסק) נכנסים לסיכום (בן, 8.12): הצפיות לסך הצפיות ו-X רשת חמישית,
    ו"מספר מוחלט": הציוצים נספרים בפוסטים, בלוח השנה (by_day, by_month) ובשבועות. הטופ 5, הפוסט הראשון,
    הפוסט הטיפוסי והקהל נשארים מהסושיאל (לציוצים אין כריכות, והצפיות שלהם לא באותה מדידה לאורך השנה)."""
    import datetime as _dt
    n = len(tw)
    p['x'] = {'tweets': n, 'views': int(views.sum()), 'social_items': p['items']}
    p['views'] += p['x']['views']
    p['views_by_net']['x'] = p['x']['views']
    p['by_net']['x'] = n
    p['items'] += n
    for m, c in tw['date'].str[5:7].value_counts().items():
        p['by_month'][int(m) - 1] += int(c)
    bd = dict(p['by_day'])
    for k, c in tw['date'].str[5:10].str.replace('-', '').value_counts().items():
        bd[k] = bd.get(k, 0) + int(c)
    p['by_day'] = dict(sorted(bd.items()))
    p['busiest_month'] = f"{max(range(12), key=lambda i: p['by_month'][i]) + 1:02d}"
    p['active_weeks'] = len({_dt.date(2026, int(k[:2]), int(k[2:])).isocalendar()[1] for k in p['by_day']})


if PROG:   # אחרי חלוקת התגים, כדי שהתגים של התוכניות שנשארו לא ישתנו
    ranked = [p for p in ranked if p['key'] not in NO_SUMMARY]
    # X (בן, 8.12): כמה ציוצים בחשבון של כאן זוהו כמהתוכנית, באותו זיהוי כמו הכיתובים. בלי ריטוויטים.
    # ינואר עד 20.6 מהחיפוש של GetXAPI (raw/x_search, TARGET_DESK.md), מ-21.6 מהגיליון.
    # הצפיות (בן, 8.12: "גם לתוכניות... המטרה להרים"): נכנסות לסך הצפיות ו-X רשת חמישית, כמו בדסקים. בקירוב:
    # החיפוש נמשך בדצמבר, הגיליון נמדד כשבוע אחרי הציוץ. הפוסטים, הטופ 5 והקהל: בלי X.
    W_ = os.path.dirname(HERE)
    xs = pd.concat([pd.read_csv(os.path.join(W_, 'raw', 'x_search', 'x_search_2026-01-01_2026-06-20.csv'), dtype=str),
                    pd.read_csv(os.path.join(W_, 'x_2026_sheet_period.csv'), dtype=str)], ignore_index=True)
    xs = xs[(xs['is_retweet'].fillna('') != 'True') & ~xs['text'].fillna('').str.startswith('RT @')].drop_duplicates('tweet_id')
    xs = xs[xs['date'].str.startswith('2026')]
    xw, xv = xs['text'].fillna('').map(programs), pd.to_numeric(xs['views'], errors='coerce').fillna(0)
    for p in ranked:
        hit = xw.map(lambda s: p['key'] in s)
        n = int(hit.sum())
        if n:
            merge_x(p, xs[hit], xv[hit])
if DESKS:
    W_ = os.path.dirname(HERE)
    xs = pd.concat([pd.read_csv(os.path.join(W_, 'raw', 'x_search', 'x_search_2026-01-01_2026-06-20.csv'), dtype=str),
                    pd.read_csv(os.path.join(W_, 'x_2026_sheet_period.csv'), dtype=str)], ignore_index=True)
    xs = xs[(xs['is_retweet'].fillna('') != 'True') & ~xs['text'].fillna('').str.startswith('RT @')].drop_duplicates('tweet_id')
    xs = xs[xs['date'].str.startswith('2026')]
    xt, xv = xs['text'].fillna(''), pd.to_numeric(xs['views'], errors='coerce').fillna(0)
    for p in ranked:
        p['id'] = DID[p['key']]
        p['members'] = len(_cfg[p['id']]['members'])
        hit = xt.map(lambda t: bool(DRE[p['key']].search(t)))
        n = int(hit.sum())
        if n:
            # בן (8.12): בדסקים הצפיות ב-X נכנסות לסך הצפיות, ו-X היא רשת ב"מאיפה הגיעו הצפיות". ינואר עד 20.6 מהחיפוש
            # (נמשך בדצמבר), מ-21.6 מהגיליון (נמדד כשבוע אחרי הציוץ): לא אותה מדידה, אז הסכום בקירוב. הפוסטים, הטופ 5 והקהל: בלי X.
            merge_x(p, xs[hit], xv[hit])
        # המילה של כל חודש: מהסיכום של make_desk.py --desk <id> (נבחרה ביד ב-desks.json). בלי מילים: בלי המסך
        dj = os.path.join(HERE, 'desk_' + p['id'], 'desk.js')
        if os.path.exists(dj):
            _s = open(dj, encoding='utf-8').read()
            p['words'] = [{'month': w['month'], 'm': w['m'], 'word': w['word'], 'n': w['n'], 'partial': w['partial'],
                           'line': (w.get('post') or {}).get('line', ''), 'img': w.get('img')}
                          for w in json.loads(_s[_s.index('=') + 1:].rstrip().rstrip(';'))['words']]
for i, p in enumerate(ranked):
    p['rank_views'] = i + 1
out = {'kind': 'desk' if DESKS else 'program' if PROG else 'person', 'people': ranked, 'n': len(ranked),
       'base': {'median_views': int(a['views'].median()),
                # כמה שבועות (ISO, כמו active_weeks) יש בתקופת הנתונים, מהיום הראשון עד האחרון: "הופעת ב־X מתוך Y השבועות"
                'period_weeks': int(pd.Series(pd.date_range(a['date'].min(), a['date'].max())).dt.isocalendar().week.nunique()),
                'credited_pct': round(float((a['who'].map(len) > 0).mean()) * 100),
                'credited_views_pct': round(float(a.loc[a['who'].map(len) > 0, 'views'].sum() / a['views'].sum()) * 100)}}
os.makedirs(os.path.join(HERE, 'people'), exist_ok=True)
with open(os.path.join(HERE, 'people', 'desks.js' if DESKS else 'programs.js' if PROG else 'people.js'), 'w', encoding='utf-8', newline='\n') as f:
    f.write('window.P=' + json.dumps(out, ensure_ascii=False, separators=(',', ':')) + ';\n')
print(len(ranked), 'desks;' if DESKS else 'programs with 30+ items;' if PROG else 'people with 50+ credited items;', out['base']['credited_pct'], '% of items carry a credit;', sum(1 for p in ranked if p['accolade']), 'with a tag', used)
for p in ranked[:12]:
    print(p['rank_views'], p['key'], p['items'], p['views'], p['accolade'], p['top'][0]['views'])
