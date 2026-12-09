"""הסיכום לדסק הסושיאל (TARGET_DESK.md, סבב 2): כל המספרים של desk.html, מהנתונים עצמם.

    python analysis/wrapped_2026/mocks/make_desk.py
    python analysis/wrapped_2026/mocks/make_desk.py --desk foreign   # דסק אחר: רק הפוסטים של האנשים שלו (people/desks.json) -> mocks/desk_foreign/

כותב ל-mocks/desk/desk.js (לא בגיט: יש בו כיתובים אמיתיים, ובחלקם שמות של כתבים).
ארבע הרשתות (פייסבוק, אינסטגרם, טיקטוק, יוטיוב), אותה תקופה כמו הסטורי של הכתבים. פוסטים שנמחקו לא נספרים.
כל ספירת מילה היא "בכמה כיתובים היא מופיעה" (פוסט אחד = 1, גם אם המילה חוזרת בו),
עם אותיות השימוש ו/ב/ל/מ/ה/ש לפניה (בלי כ: "כרמלה" הוא שם של כתבת, לא "כ+רמלה"), ולא בתוך מילה ארוכה יותר (memory: hebrew-rtl-traps).
"""
import json
import os
import re
import sys
from collections import Counter

import numpy as np
import pandas as pd

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.dirname(HERE))
import findings as F  # noqa: E402

if hasattr(sys.stdout, 'reconfigure'):
    sys.stdout.reconfigure(encoding='utf-8', errors='replace')

NETS = ['facebook', 'instagram', 'tiktok', 'youtube']
BIDI = '[⁦-⁩‎‏‪-‮]'
MONTHS = ['ינואר', 'פברואר', 'מרץ', 'אפריל', 'מאי', 'יוני', 'יולי', 'אוגוסט', 'ספטמבר', 'אוקטובר', 'נובמבר', 'דצמבר']

# ── דסק החדשות באתר (בן, 9.12: "שהדסק חדשות יהיה דומה בכל מיני דברים לזה של הדסק סושיאל"): --site ──
# אותה טבלה, מהאתר: כתבה = שורה, הכותרת = הכיתוב, השעה והתאריך מהעמוד עצמו (site/fetch_articles.py, datePublished),
# הצפיות = הקריאות ב-Chartbeat עד period_to. רק כתבות: בעמודי העדכונים השוטפים datePublished הוא לפעמים היום שבו העמוד נפתח
# (עמוד "היום הראשון למלחמה" של 28.2 רשום ב-9.2). "רשת" = המדור, כדי שמסך הנקודות ידבר על משהו של האתר.
SITE = '--site' in sys.argv
SECS = [('defense', 'ביטחון'), ('politic', 'פוליטי'), ('local', 'בארץ'), ('global', 'בעולם'), ('other', 'עוד')]
if SITE:
    NETS = [k for k, _ in SECS]
    sys.path.insert(0, os.path.join(os.path.dirname(HERE), 'site'))
    import news as CB  # noqa: E402
    _W = json.loads(re.search(r'=\s*(\{.*\})\s*;?\s*$', open(os.path.join(HERE, 'data.js'), encoding='utf-8').read(), re.S).group(1))
    _TO = _W['facts']['period_to']
    _py, _dp = CB.load('paths_year'), CB.load('day_path')
    _py = _py[_py.art & ~_py['path'].str.contains('/live-')].copy()
    _py['id'] = _py['path'].str.extract(CB.IDRE)[0].astype(int)
    _dp = _dp[_dp.art].copy()
    _dp['id'] = _dp['path'].str.extract(CB.IDRE)[0].astype(int)
    _late = _dp[_dp['tz_time'].str[:10] > _TO].groupby('id')['page_views'].sum()
    _v = _py.groupby('id')['page_views'].sum().sub(_late, fill_value=0).clip(lower=0)
    _t = _py.sort_values('page_views', ascending=False).drop_duplicates('id').set_index('id')['title']
    _m = pd.read_csv(CB.R / 'articles.csv', dtype=str, keep_default_na=False)
    _m = _m[(_m['status'] == '200') & (_m['published'] != '') & ~_m['path'].str.contains('/live-')].drop_duplicates('id')
    _m['id'] = _m['id'].astype(int)
    _ts = pd.to_datetime(_m['published'].str[:19])            # השעה המקומית כמו שהיא רשומה בעמוד (+02:00/+03:00)
    _sec = _m['path'].str.split('/').str[3]
    a = pd.DataFrame({'id': _m['id'].values, 'date': _ts.dt.strftime('%Y-%m-%d').values, 'time': _ts.dt.strftime('%H:%M').values,
                      'network': _sec.where(_sec.isin(NETS), 'other').values,
                      'text': [(_t.get(i) or o) for i, o in zip(_m['id'], _m['og_title'])],
                      'views': _m['id'].map(_v).fillna(0).astype(int).values, 'permalink': ('https://' + _m['path']).values,
                      'og_image': _m['og_image'].values})
    a = a[(a['date'] >= _TO[:4] + '-01-01') & (a['date'] <= _TO) & (a['text'].str.strip() != '')].copy()
else:
    a = pd.concat([F.norm(n) for n in NETS], ignore_index=True)
    a = a[~a['removed']].copy()
a['text'] = a['text'].fillna('').astype(str).str.replace(BIDI, '', regex=True)
a = a.sort_values(['date', 'time']).reset_index(drop=True)
a['m'] = a['date'].str[5:7]
MIL = 20_000 if SITE else 1_000_000             # "מועדון המיליון" באתר: 20 אלף קריאות, 82 כתבות (כ-1%, כמו המיליון ברשתות). מעל 100 אלף: כתבה אחת
KTH = 5_000 if SITE else 10_000                 # "הפוסט ה-10,000" / "הכתבה ה-5,000"
KEY = (lambda r: f"site_{r['id']}") if SITE else (lambda r: f"{r['network']}_{r['id']}")   # שם קובץ התמונה

# ── דסק אחר (בן, 8.12): רק פוסטים שבכיתוב שלהם אחד האנשים שלו, בכל כתיב (people/aliases.json, ומקף במקום רווח) ──
DESK = sys.argv[sys.argv.index('--desk') + 1] if '--desk' in sys.argv else ('site' if SITE else None)
CFG = {'name': 'דסק החדשות', 'words': 'auto'} if SITE else {}
if DESK and not SITE:
    CFG = json.load(open(os.path.join(HERE, 'people', 'desks.json'), encoding='utf-8'))[DESK]
    _al = json.load(open(os.path.join(HERE, 'people', 'aliases.json'), encoding='utf-8'))

    def spellings(nm, extra):
        sp = {x.lstrip('@') for x in _al.get(nm, []) + extra} | {nm, nm.replace(' ', '-')}
        return sp | {' '.join(nm.split()[:-1]) + '-' + nm.split()[-1]}
    SPELL = sorted({x for nm, ex in CFG['members'].items() for x in spellings(nm, ex)}, key=len, reverse=True)
    a = a[a['text'].str.contains('|'.join(re.escape(x) for x in SPELL))].reset_index(drop=True)
OUTD = os.path.join(HERE, 'desk_' + DESK if DESK else 'desk')


def has(words):
    """כיתובים שמופיעה בהם אחת המילים (עם אותיות שימוש לפניה, לא בתוך מילה אחרת)."""
    alt = '|'.join(re.escape(w) for w in words)
    return a['text'].str.contains(rf'(?<![א-ת])(?:[ובלמהש]{{0,2}})(?:{alt})(?![א-ת])', regex=True)


EMO = re.compile('[\U0001F000-\U0001FAFF\u2600-\u27BF\uFE0F\u200D]')


def headline(t):
    """שורה אחת מהכיתוב: בלי קישורים, תיוגים, אימוג'י וקרדיטים, עד סוף המשפט הראשון."""
    t = re.split(r'👇|📷|📸|@|\n|\s\|\s|(?<=[א-ת"״][.?])\s', t)[0]   # עד החץ/הקרדיט/התיוג/סוף המשפט הראשון
    t = EMO.sub(' ', re.sub(r'https?://\S+|#\S+', ' ', t))
    t = re.sub(r'(\s+[A-Za-z][\w.\'-]*)+\s*$', '', ' '.join(t.split()))   # קרדיט באנגלית בסוף (שם הצלם)
    return t.strip(' :-–—')[:120]


def item(r):
    return {'network': r['network'], 'date': r['date'], 'time': str(r['time'])[:5], 'views': int(r['views']),
            'text': ' '.join(r['text'].split())[:220], 'permalink': r.get('permalink', '')}


# ── המספרים הגדולים ─────────────────────────────────────────────────────────────
days_all = pd.date_range(a['date'].min(), a['date'].max()).strftime('%Y-%m-%d')
per_day = a.groupby('date').agg(n=('id', 'size'), v=('views', 'sum'))
out = {'name': CFG.get('name', 'דסק הסושיאל'), 'period': {'from': a['date'].min(), 'to': a['date'].max()},
       'items': len(a), 'views': int(a['views'].sum()),
       'days': len(days_all), 'days_with_posts': int(per_day.shape[0])}
if SITE:   # desk.html קורא את זה: כתבות/כותרות/קריאות, ושמות המדורים במקום הרשתות
    out.update(kind='site', secs=[h for _, h in SECS], sec_codes=[k for k, _ in SECS])

# ── 1 · השנה ב-12 מילים ─────────────────────────────────────────────────────────
# המועמדים: מילים (3+ אותיות) שמופיעות בחודש בלפחות 25 כיתובים, לפי כמה הן נפוצות בחודש לעומת שאר השנה.
# הבחירה הסופית ביד (PICK), מתוך המועמדים או צירוף שלהם; עורך עובר עליה לפני שזה יוצא (TARGET_DESK.md).
# קרדיטים של צילום לא נחשבים מילה (בן, 8.12: "צילום ופלאש זה קרדיטים של צילומים, זה לא תופס כמילה")
CRED = re.compile(r'\(?\s*(?:צילום|צילומים|קרדיט|באדיבות)\s*:?[^\n)|]*\)?|פלאש\s*90|רויטרס|גטי|שאטרסטוק')
tok = a['text'].map(lambda t: set(re.findall(r'[א-ת][א-ת"״׳\']{2,}', CRED.sub(' ', t))))
tot = Counter(w for s in tok for w in s)
N = len(a)
cands = {}
for m in sorted(a['m'].unique()):
    sel = a['m'] == m
    c = Counter(w for s in tok[sel] for w in s)
    n = int(sel.sum())
    sc = {w: (c[w] / n) / ((tot[w] - c[w] + 1) / (N - n)) for w in c if c[w] >= 25}
    cands[m] = [[w, c[w], round(sc[w], 1)] for w in sorted(sc, key=lambda w: -sc[w])[:6]]
# בחירה ביד מתוך המועמדים (8.12). המילה שמוצגת, ומה סופרים בשבילה (כמה כתיבים = כיתוב שיש בו אחד מהם).
PICK = {'01': ('גואילי', ['גואילי']), '02': ('אפשטיין', ['אפשטיין']), '03': ('אזעקה', ['אזעקה', 'אזעקות']),
        '04': ('העצמאות', ['העצמאות']), '05': ('האירוויזיון', ['אירוויזיון', 'האירוויזיון']),
        '06': ('החרדים', ['החרדים', 'חרדים']), '07': ('המונדיאל', ['מונדיאל', 'המונדיאל']),
        '08': ('מלי וליאל', ['מלי וליאל']), '09': ('האו"ם', ['האו"ם', 'או"ם']),
        '10': ('פליי דובאי', ['פליי דובאי']), '11': ('אחדות', ['אחדות']), '12': ('איזנקוט', ['איזנקוט'])}
XT = None
if SITE:
    # באתר: המילה מהנתונים (month_words.py, אותו כלל כמו דסק החוץ), על הכותרות. חודש עם פחות מ-100 כתבות בלי מילה
    from month_words import pick as _pick
    _r = _pick(list(a['text']), list(a['m']), set())
    PICK = {m: (v['show'], [v['form']]) for m, v in _r.items() if v['n_month'] >= 100}
    out['word_candidates'] = {m: v['cands'] for m, v in _r.items()}
    # תיקונים ביד מתוך המועמדים (9.12), כמו בדסק הסושיאל: "ילד" (פברואר) ו"חוק" (יולי) כלליים מדי, וספטמבר יצא שבור ('נז"א"').
    # ספירות בכותרות: ברוורמן 10, הפריימריז 14, החות'ים 12. דצמבר (6 ימים) נותן שוב "איזנקוט" של נובמבר: בלי מילה
    PICK.update({'02': ('ברוורמן', ['ברוורמן']), '07': ('הפריימריז', ['הפריימריז', 'פריימריז']), '09': ("החות'ים", ["החות'ים", "חות'ים"])})
    if '12' in PICK and '11' in PICK and PICK['12'][0] == PICK['11'][0]:
        del PICK['12']
elif DESK:   # בלי words ב-people/desks.json המסך יורד
    # הציוצים של הדסק (בן, 8.12): גם הם "שלנו", אז המילה נבחרת ונספרת על פוסטים + ציוצים
    W_ = os.path.dirname(HERE)
    XT = pd.concat([pd.read_csv(os.path.join(W_, 'raw', 'x_search', 'x_search_2026-01-01_2026-06-20.csv'), dtype=str),
                    pd.read_csv(os.path.join(W_, 'x_2026_sheet_period.csv'), dtype=str)], ignore_index=True)
    XT = XT[(XT['is_retweet'].fillna('') != 'True') & ~XT['text'].fillna('').str.startswith('RT @')].drop_duplicates('tweet_id')
    XT = XT[XT['date'].str.startswith('2026')].copy()
    XT['text'] = XT['text'].fillna('')
    XT = XT[XT['text'].str.contains('|'.join(re.escape(x) for x in SPELL), case=False)]
    XT['m'] = XT['date'].str[5:7]
    if CFG.get('words') == 'auto':
        # בן (8.12): "המילה ששלטה יחסית בפוסטים ובציוצים שלנו". מהנתונים, לא ביד: month_words.py
        # (גם נפוצה וגם מיוחדת לחודש: n·ln(lift), lift מ-3). words_fix: {חודש: [מילה, [כתיבים], מזהה פוסט]} אם צריך לתקן חודש.
        from month_words import pick as _pick
        _skip = {w for x in SPELL for w in re.findall('[א-ת]+', x)}
        _r = _pick(list(a['text']) + list(XT['text']), list(a['m']) + list(XT['m']), _skip)
        # חודש עם פחות מ-100 פוסטים וציוצים (דצמבר, 6 ימים) בלי מילה: אין בו מספיק כדי שמילה "תשלוט"
        PICK = {m: (v['show'], [v['form']]) for m, v in _r.items() if v['n_month'] >= 100}
        out['word_candidates'] = {m: v['cands'] for m, v in _r.items()}
    else:
        PICK = {m: (v[0], v[1]) for m, v in CFG.get('words', {}).items()}
    PICK.update({m: (v[0], v[1]) for m, v in CFG.get('words_fix', {}).items()})
words = []
for m, (show, forms) in PICK.items():
    sel = a['m'] == m
    alt = '|'.join(re.escape(f) for f in forms)
    WRX = rf'(?<![א-ת])(?:[ובלמהשכ]{{0,3}})(?:{alt})(?![א-ת])'
    hit = a.loc[sel, 'text'].str.contains(WRX, regex=True)
    nx = int(XT.loc[XT['m'] == m, 'text'].str.contains(WRX, regex=True).sum()) if XT is not None else 0
    if not hit.any():
        continue
    # הפלייליסט (בן, 8.12, כיוון 1): לכל מילה הפוסט הכי נצפה שבו היא מופיעה, עם תמונת שער (מגרסה אחרת של אותו סיפור אם צריך)
    h = a.loc[sel][hit].sort_values('views', ascending=False)
    top = next((r for _, r in h.iterrows() if len(headline(r['text']).split()) >= 4), h.iloc[0])   # שורה שאומרת משהו
    if DESK and not SITE:   # בדסק קטן הפוסט הכי נצפה עם המילה יכול להיות על משהו אחר ("ראינו מה קרה בוונצואלה"): קודם פוסט שהמילה בתחילת השורה שלו
        top = next((r for _, r in h.iterrows() if len(headline(r['text']).split()) >= 4
                    and re.search(rf'(?<![א-ת])(?:[ובלמהש]{{0,2}})(?:{alt})(?![א-ת])', headline(r['text'])[:30])), top)
        pin = ((CFG.get('words_fix') or (CFG['words'] if isinstance(CFG.get('words'), dict) else {})).get(m, []) + [None, None, None])[2]   # פוסט שנבחר ביד
        if pin:
            top = h[h['id'].astype(str) == pin].iloc[0]
    ws = lambda t: set(re.findall(r'[א-ת]{3,}', t[:90]))
    t0 = ws(top['text'])
    same = h[(h['date'] == top['date']) & h['text'].map(lambda t: len(ws(t) & t0) >= max(2, .4 * min(len(t0), len(ws(t)))))]
    keys = [KEY(top)] + [KEY(r) for _, r in same.iterrows()]
    words.append({'month': MONTHS[int(m) - 1], 'm': m, 'word': show, 'n': int(hit.sum()) + nx, 'n_posts': int(hit.sum()), 'n_tweets': nx, 'partial': m == '12',
                  'post': {**item(top), 'id': str(top['id']), 'line': headline(top['text'])}, 'versions': list(dict.fromkeys(keys))})
out['words'] = words
out.setdefault('word_candidates', cands)

# ── 2 · מהלך הפתיחה: המילה הראשונה של הכיתוב ─────────────────────────────────────
first = a['text'].str.strip().str.split().str[0].fillna('').str.strip('"״׳\'.:,;-–—!?()[]')
first = first[first.str.match(r'^[א-ת]')]
out['openers'] = [[w, int(n)] for w, n in first.value_counts().head(8).items()]
colon = a['text'].str.extract(r'^\s*([א-ת][א-ת"״׳\' ]{1,18}?):')[0].dropna().str.strip()
out['colon_openers'] = [[w, int(n)] for w, n in colon.value_counts().head(8).items()]
out['openers_base'] = int(first.shape[0])

# ── 3 · המירוץ ──────────────────────────────────────────────────────────────────
RACE = CFG.get('race') or {'נתניהו': ['נתניהו'], 'טראמפ': ['טראמפ']}
out['race_fem'] = CFG.get('race_fem', [])   # שם שבא בלשון נקבה ("איראן הוזכרה")
out['race'] = {k: [int(has(v)[a['m'] == f'{m:02d}'].sum()) for m in range(1, 13)] for k, v in RACE.items()}
out['race_total'] = {k: int(has(v).sum()) for k, v in RACE.items()}
out['race_note'] = 'דצמבר: עד ' + a['date'].max()[8:10] + '.12'

# ── 4 · המפה ────────────────────────────────────────────────────────────────────
# מחוץ לישראל: מקום = כמה כתיבים (כיתוב שיש בו אחד מהם נספר פעם אחת). קואורדינטות: הבירה או העיר, בקירוב (מעלה עשרונית אחת).
# בחוץ בכוונה: "הודו" (גם הפועל), "ירדן" (גם הנהר ושם), "פרו" (נתפס בתוך מילים), "מצרים" (גם "המצרים").
WORLD = [('איראן', ['איראן', 'טהרן', 'שיראז'], 35.7, 51.4), ('עזה', ['עזה'], 31.5, 34.5), ('לבנון', ['לבנון', 'ביירות'], 33.9, 35.5),
         ('ארה"ב', ['ארה"ב', 'ארצות הברית', 'אמריקה', 'וושינגטון'], 38.9, -77.0), ('ניו יורק', ['ניו יורק'], 40.7, -74.0),
         ('דובאי', ['דובאי'], 25.2, 55.3), ('ספרד', ['ספרד', 'מדריד', 'ברצלונה'], 40.4, -3.7), ('צרפת', ['צרפת', 'פריז'], 48.9, 2.4),
         ('בריטניה', ['בריטניה', 'לונדון'], 51.5, -0.1), ('גרמניה', ['גרמניה', 'ברלין'], 52.5, 13.4), ('סוריה', ['סוריה', 'דמשק'], 33.5, 36.3),
         ('ארגנטינה', ['ארגנטינה'], -34.6, -58.4), ('טורקיה', ['טורקיה'], 39.9, 32.9), ('סעודיה', ['סעודיה'], 24.7, 46.7),
         ('רוסיה', ['רוסיה', 'מוסקבה'], 55.8, 37.6), ('איטליה', ['איטליה', 'רומא'], 41.9, 12.5), ('אוסטרליה', ['אוסטרליה'], -33.9, 151.2),
         ('יוון', ['יוון'], 38.0, 23.7), ('סין', ['סין'], 39.9, 116.4), ('תאילנד', ['תאילנד'], 13.8, 100.5), ('תימן', ['תימן'], 15.4, 44.2),
         ('אוקראינה', ['אוקראינה'], 50.5, 30.5), ('מקסיקו', ['מקסיקו'], 19.4, -99.1), ('הולנד', ['הולנד'], 52.4, 4.9),
         ('פולין', ['פולין'], 52.2, 21.0), ('מרוקו', ['מרוקו'], 34.0, -6.8), ('עיראק', ['עיראק'], 33.3, 44.4), ('ונצואלה', ['ונצואלה'], 10.5, -66.9),
         ('יפן', ['יפן'], 35.7, 139.7), ('שווייץ', ['שווייץ'], 46.9, 7.4), ('קולומביה', ['קולומביה'], 4.7, -74.1),
         ('קפריסין', ['קפריסין'], 35.2, 33.4), ('קנדה', ['קנדה'], 45.4, -75.7), ('אירלנד', ['אירלנד'], 53.3, -6.3), ('האלפים', ['האלפים'], 46.5, 10.0)]
out['world'] = sorted([{'name': n, 'n': int(has(forms).sum()), 'lat': la, 'lon': lo} for n, forms, la, lo in WORLD],
                      key=lambda x: -x['n'])
# בארץ: יישובים מ-cities.json. בחוץ: "רחובות" (גם רחובות של עיר), "אריאל", "שלומי", "אילת" (גם שמות של אנשים).
AMBIG = {'רחובות', 'אריאל', 'שלומי', 'אילת', 'עומר', 'גדרה', 'יהוד', 'אור יהודה', 'נשר', 'עפולה'}
cities = [c['name'] for c in json.load(open(os.path.join(HERE, 'cities.json'), encoding='utf-8'))['cities']]
il = [{'name': c, 'n': int(has([c]).sum())} for c in cities if len(c) >= 3 and c not in AMBIG]
out['israel'] = sorted([x for x in il if x['n'] > 0], key=lambda x: -x['n'])[:14]
out['israel_count'] = sum(1 for x in il if x['n'] > 0)
out['world_count'] = sum(1 for x in out['world'] if x['n'] > 0)

# ── 5 · נפתחו השנה ──────────────────────────────────────────────────────────────
hour = a['time'].astype(str).str[:2]
night = a[hour.isin(['01', '02', '03', '04'])]   # 01:00 עד 04:59
over = a[a['views'] >= MIL]
L = a['text'].str.strip().str.replace(r'\s*(\([^()]*\)|@\S+)\s*$', '', regex=True).str.len()
short = a[(a['views'] >= MIL) & (L > 0)].assign(L=L).nsmallest(1, 'L').iloc[0]
under = a[a['views'] < MIL].nlargest(1, 'views').iloc[0]
out['ach'] = {
    'streak': {'days': out['days_with_posts'], 'of': out['days']},
    'night': {'n': len(night), 'over_1m': int((night['views'] >= MIL).sum()), 'top': item(night.nlargest(1, 'views').iloc[0]) if len(night) else None},
    # לכל חודש: כמה פוסטים עברו מיליון (המדף במסך ההישגים)
    'million': {'n': len(over), 'by_month': [int((pd.to_datetime(over['date']).dt.month == m).sum()) for m in range(1, 13)]},
    'almost': {**item(under), 'missing': MIL - int(under['views'])},
    # הקרדיט בסוף ("(שם)" או @handle) לא חלק מהכיתוב שהעורך כתב
    'shortest_million': {**item(short), 'len': int(short['L']), 'bare': re.sub(r'\s*(\([^()]*\)|@\S+)\s*$', '', short['text'].strip())},
    'post_10000': {**item(a.iloc[KTH - 1]), 'k': KTH} if len(a) >= KTH else None,
    'mil': MIL,
    'first': item(a.iloc[0]), 'last': item(a.iloc[-1]),
}

# ── 6 · העיר שבניתם: יום = בניין ─────────────────────────────────────────────────
out['city'] = [[d, int(per_day.loc[d, 'n']) if d in per_day.index else 0, int(per_day.loc[d, 'v']) if d in per_day.index else 0]
               for d in days_all]
busiest = per_day['n'].idxmax()
out['city_peak'] = {'date': busiest, 'n': int(per_day.loc[busiest, 'n']),
                    'top': item(a[a['date'] == busiest].nlargest(1, 'views').iloc[0])}
# היום שבו מה שעלה נצפה הכי הרבה, ביחס ליום רגיל (החציון), ומה הוביל אותו. לגרסה המשולבת (desk.html?d=all), שם רואים את שני הדסקים יחד
_dv = per_day['v'].reindex(days_all, fill_value=0)
_pk = _dv.idxmax()
out['peak'] = {'date': _pk, 'views': int(_dv.max()), 'x': round(float(_dv.max() / _dv.median()), 1),
               'top': item(a[a['date'] == _pk].nlargest(1, 'views').iloc[0])}

# ── 8 · הענן: כל פוסט נקודה, על שעון השנה (יום = זווית, שעה = מרחק מהמרכז) ──────────
# שטוח, ארבעה מספרים לפוסט: יום מתחילת התקופה, דקה ביום, רשת (0-3), ו-round(2*log10(צפיות+1)) לגודל הנקודה.
d0 = pd.Timestamp(a['date'].min())
di = (pd.to_datetime(a['date']) - d0).dt.days
mi = a['time'].astype(str).map(lambda t: int(t[:2]) * 60 + int(t[3:5]) if re.match(r'\d\d:\d\d', t) else 720)
vb = (2 * np.log10(a['views'].clip(lower=0) + 1)).round().astype(int)
out['top'] = item(a.loc[a['views'].idxmax()])
out['nets'] = [{'n': int((a['network'] == n).sum()), 'views': int(a.loc[a['network'] == n, 'views'].sum())} for n in NETS]
out['swarm'] = [int(x) for row in zip(di, mi, a['network'].map({n: i for i, n in enumerate(NETS)}), vb) for x in row]

# ── דסק אחר: כמה ציוצים בחשבון X של כאן תייגו את האנשים שלו (בשם או ב-handle). בלי ריטוויטים.
# ינואר עד 20.6 מהחיפוש של GetXAPI (raw/x_search, TARGET_DESK.md), מ-21.6 מהגיליון. הצפיות לא שוות בהגדרה, אז רק מספר ציוצים.
if DESK and not SITE:
    W_ = os.path.dirname(HERE)
    xs = pd.concat([pd.read_csv(os.path.join(W_, 'raw', 'x_search', 'x_search_2026-01-01_2026-06-20.csv'), dtype=str),
                    pd.read_csv(os.path.join(W_, 'x_2026_sheet_period.csv'), dtype=str)], ignore_index=True)
    xs = xs[(xs['is_retweet'].fillna('') != 'True') & ~xs['text'].fillna('').str.startswith('RT @')].drop_duplicates('tweet_id')
    xs = xs[xs['date'].str.startswith('2026')]
    hx = xs['text'].fillna('').str.contains('|'.join(re.escape(x) for x in SPELL), case=False)
    out['x'] = {'tweets': int(hx.sum()), 'of': len(xs), 'to': xs['date'].max(),
                'by_month': [int((hx & (xs['date'].str[5:7] == f'{m:02d}')).sum()) for m in range(1, 13)]}

# ── האתר (בן, 9.12: "הדברים של הדסק צריכים להיות פחות סושיאליים"): ארבעה דברים שיש רק לאתר ──
if SITE:
    ids = set(a['id'])
    dd = _dp[_dp['id'].isin(ids) & (_dp['tz_time'].str[:10] <= _TO)].copy()
    dd['day'] = dd['tz_time'].str[:10]
    pub = a.set_index('id')['date']
    # שמונה בערב: באיזו שעה עלו הכתבות, ומתי קראו כתבות של השנה (hour_path: סך הכול לפי שעה ביום, כל השנה)
    _hp = CB.load('hour_path')
    _hp = _hp[_hp.art & ~_hp['path'].str.contains('/live-')].copy()
    _hp['id'] = _hp['path'].str.extract(CB.IDRE)[0].astype(int)
    _hr = _hp[_hp['id'].isin(ids)].groupby(_hp['tz_time'].str[:2])['page_views'].sum().reindex([f'{h:02d}' for h in range(24)], fill_value=0)
    _ph = a['time'].str[:2].value_counts().reindex([f'{h:02d}' for h in range(24)], fill_value=0)
    eve = a[a['time'].str[:2] == '20']
    out['hours'] = {'pub': [int(x) for x in _ph], 'read': [round(float(x) / float(_hr.sum()), 4) for x in _hr],
                    'eve': len(eve), 'eve_share': round(len(eve) / len(a), 3), 'second': int(_ph.drop('20').max()),
                    'eve_top': item(eve.nlargest(1, 'views').iloc[0])}
    # חיי כתבה: איזה חלק מהקריאות הגיע ביום הפרסום, למחרת, ... (יום 0 = יום הפרסום, לפי datePublished)
    dd['age'] = (pd.to_datetime(dd['day']) - pd.to_datetime(dd['id'].map(pub))).dt.days
    dd = dd[dd['age'] >= 0]
    tot_r = dd['page_views'].sum()
    byage = dd.groupby('age')['page_views'].sum()
    late = dd[dd['age'] >= 30].groupby('id')['page_views'].sum()
    alive = dd[(dd['age'] >= 90) & (dd['page_views'] >= 50)]['id'].nunique()   # עוד 50 קריאות ביום, 3 חודשים אחרי
    tail = []
    for i, v in late.sort_values(ascending=False).items():
        r = a[a['id'] == i].iloc[0]
        if len(tail) < 3 and len(headline(r['text']).split()) >= 4:
            tail.append({**item(r), 'late': int(v), 'late_share': round(float(v) / max(1, int(r['views'])), 2)})
    out['life'] = {'curve': [round(float(byage.get(k, 0)) / tot_r, 4) for k in range(15)],
                   'first2': round(float(byage[byage.index <= 1].sum()) / tot_r, 3), 'after30': round(float(byage[byage.index >= 30].sum()) / tot_r, 3),
                   'alive90': int(alive), 'tail': tail}
    # העדכונים השוטפים: כל עמוד live של השנה, ביום שבו קראו אותו הכי הרבה (datePublished שלהם לא אמין, ראו למעלה)
    _lp = CB.load('paths_year')
    _lp = _lp[_lp.art & _lp['path'].str.contains('/live-')].copy()
    _lp['id'] = _lp['path'].str.extract(CB.IDRE)[0].astype(int)
    _lp = _lp[_lp['id'] >= 985_386]
    ld = CB.load('day_path')
    ld = ld[ld.art & ld['path'].str.contains('/live-')].copy()
    ld['id'] = ld['path'].str.extract(CB.IDRE)[0].astype(int)
    ld = ld[ld['id'].isin(set(_lp['id'])) & (ld['tz_time'].str[:10] <= _TO)]
    ld['day'] = ld['tz_time'].str[:10]
    lday = ld.groupby(['id', 'day'])['page_views'].sum().reset_index()
    lv = lday.groupby('id')['page_views'].sum()
    lpk = lday.sort_values('page_views').drop_duplicates('id', keep='last').set_index('id')['day']
    # הכותרת מהעמוד עצמו (og:title). ב-Chartbeat לעמוד יש גם תת-נתיבים (liveid-...), והנקרא שבהם הוא לפעמים "שידור ישיר | כאן 11"
    _og = pd.read_csv(CB.R / 'articles.csv', dtype=str, keep_default_na=False)
    _og = _og[(_og['status'] == '200') & (_og['og_title'] != '')].drop_duplicates('id')
    # הנתיב של העמוד עצמו (בלי liveid) קודם; og:title רק כשאין אותו (גם fetch_articles קרא לפעמים תת-נתיב)
    lt = pd.concat([_og.set_index(_og['id'].astype(int))['og_title'],
                    _lp[~_lp['path'].str.contains('/liveid-')].sort_values('page_views', ascending=False).drop_duplicates('id').set_index('id')['title']])
    lt = lt[~lt.index.duplicated(keep='last')]
    act = lday[lday['page_views'] >= 500].groupby('id')['day'].agg(['min', 'max', 'nunique'])
    lg = act.sort_values(['nunique', 'max'], ascending=False).iloc[0]
    d0_ = pd.Timestamp(a['date'].min())
    out['live'] = {'pages': int(len(lv)), 'views': int(lv.sum()),
                   'dots': [[int((pd.Timestamp(lpk[i]) - d0_).days), int(v)] for i, v in lv.items()],
                   'top': [{'id': str(i), 'date': lpk[i], 'views': int(v), 'text': lt.get(i, '')} for i, v in lv.sort_values(ascending=False).head(3).items()],
                   'longest': {'id': str(lg.name), 'days': int(lg['nunique']), 'from': lg['min'], 'to': lg['max'], 'text': lt.get(lg.name, '')}}
    # השיאים (במקום ההישגים): היום שבו קראו הכי הרבה כתבות של השנה, ביחס ליום רגיל
    rday = dd.groupby('day')['page_views'].sum()
    out['records'] = {'day': {'date': rday.idxmax(), 'views': int(rday.max()), 'x': round(float(rday.max() / rday.median()), 1)}}

# ── 9 · הפסיפס: תמונות השער שיש לנו (img/), מהנצפית ביותר. לוח אחד (desk/mosaic.jpg) ועוד הראשונה בגודל מלא (desk/top.jpg) ──
from PIL import Image  # noqa: E402
IMG = os.path.join(HERE, 'img')
a['k'] = a.apply(KEY, axis=1)
have = {f[:-4] for f in os.listdir(IMG) if f.endswith('.jpg')} if os.path.isdir(IMG) else set()
cov = a[a['k'].isin(have)].sort_values('views', ascending=False)
TW, TH, TC = 80, 142, 25


def tile(im, w, h):
    """תמונה לאריח w x h. באתר התמונות רוחביות (1200x630): חותכים את המרכז במקום למעוך. ברשתות: כמו קודם."""
    if not SITE:
        return im.resize((w, h), Image.LANCZOS)
    r = w / h
    if im.width / im.height > r:
        cw = int(im.height * r)
        im = im.crop(((im.width - cw) // 2, 0, (im.width - cw) // 2 + cw, im.height))
    else:
        im = im.crop((0, 0, im.width, int(im.width / r)))
    return im.resize((w, h), Image.LANCZOS)
if len(cov):
    os.makedirs(OUTD, exist_ok=True)
    rows_ = -(-len(cov) // TC)
    atlas = Image.new('RGB', (TW * TC, TH * rows_), (20, 16, 24))
    for k, key in enumerate(cov['k']):
        im = tile(Image.open(os.path.join(IMG, key + '.jpg')).convert('RGB'), TW, TH)
        atlas.paste(im, ((k % TC) * TW, (k // TC) * TH))
    atlas.save(os.path.join(OUTD, 'mosaic.jpg'), quality=72, optimize=True, progressive=True)
    tile(Image.open(os.path.join(IMG, cov['k'].iloc[0] + '.jpg')).convert('RGB'), 720, 1280).save(
        os.path.join(OUTD, 'top.jpg'), quality=80, optimize=True)
    out['mosaic'] = {'n': len(cov), 'tw': TW, 'th': TH, 'cols': TC, 'top': item(cov.iloc[0])}

# הפלייליסט: עטיפה מרובעת לכל מילה, רצועה אחת desk/words.jpg (12 של 200x200, חיתוך מרכזי)
WS = 200
strip = Image.new('RGB', (WS * max(1, len(words)), WS), (20, 16, 24))
for k, w in enumerate(words):
    w['img'] = next((v for v in w['versions'] if v in have), None)
    if w['img']:
        im = Image.open(os.path.join(IMG, w['img'] + '.jpg')).convert('RGB')
        s_ = min(im.size)
        im = im.crop(((im.width - s_) // 2, (im.height - s_) // 2 if im.height <= im.width else int((im.height - s_) * .3),
                      (im.width - s_) // 2 + s_, ((im.height - s_) // 2 if im.height <= im.width else int((im.height - s_) * .3)) + s_))
        strip.paste(im.resize((WS, WS), Image.LANCZOS), (k * WS, 0))
os.makedirs(OUTD, exist_ok=True)
strip.save(os.path.join(OUTD, 'words.jpg'), quality=82, optimize=True)
missing = [w['versions'] for w in words if not w['img']]
if missing:
    print('words without a cover:', missing)

os.makedirs(OUTD, exist_ok=True)
with open(os.path.join(OUTD, 'desk.js'), 'w', encoding='utf-8', newline='\n') as f:
    f.write('window.DESK=' + json.dumps(out, ensure_ascii=False, separators=(',', ':')) + ';\n')

print(out['items'], 'posts', out['views'], 'views,', out['days_with_posts'], '/', out['days'], 'days')
print('words', [(w['m'], w['word'], w['n']) for w in words])
print('openers', out['openers'][:5], 'colon', out['colon_openers'][:5])
print('race', out['race_total'])
print('world', [(x['name'], x['n']) for x in out['world'][:8]], 'israel', [(x['name'], x['n']) for x in out['israel'][:8]])
ach = out['ach']
print('x', out.get('x'))
print('night', ach['night']['n'], ach['night']['over_1m'], '| 1m', ach['million']['n'], '| almost', ach['almost']['missing'],
      '| shortest', repr(ach['shortest_million']['text']), ach['shortest_million']['views'], '| #10000', (ach['post_10000'] or {}).get('date'))
print('peak day', out['city_peak']['date'], out['city_peak']['n'])
print('swarm', len(out['swarm']) // 4, 'mosaic', out.get('mosaic', {}).get('n'), out.get('mosaic', {}).get('top', {}).get('views'))
