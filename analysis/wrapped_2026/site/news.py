# -*- coding: utf-8 -*-
"""החלק של החדשות מתוך Chartbeat (raw/chartbeat, chartbeat_year.py year). קריאה בלבד.

חדשות = כתבות (content/kan-news/...), עמוד המבזקים, לובי החדשות, עמוד הסקרים.
לא חדשות: דף הבית (משותף לכל כאן), שידור חי, BOX, רדיו, מונדיאל, טלוויזיה.
"""
import re
import sys
from pathlib import Path

import pandas as pd

if hasattr(sys.stdout, 'reconfigure'):
    sys.stdout.reconfigure(encoding='utf-8', errors='replace')
R = Path(__file__).resolve().parent.parent / 'raw' / 'chartbeat'
NEWS = re.compile(r'^kan\.org\.il/(content/kan-news/|newsflash/|lobby/news/|lobby/skarim/)')
ART = re.compile(r'^kan\.org\.il/content/kan-news/[^/]+/(?:live-)?\d+')   # כתבה, או עמוד עדכונים שוטפים (live-<מזהה>)
IDRE = r'/(?:live-)?(\d+)'
TOTAL_SITE = int(pd.read_csv(R / 'daily.csv')['page_views'].sum())


def load(name):
    d = pd.read_csv(R / f'{name}.csv', dtype={'path': str, 'title': str, 'referrer_type': str}, keep_default_na=False)
    d['page_views'] = pd.to_numeric(d['page_views'], errors='coerce').fillna(0).astype(int)
    d['news'] = d['path'].str.match(NEWS)
    d['art'] = d['path'].str.match(ART)
    return d


def story():
    """המספרים לסטורי של דסק החדשות באתר."""
    import collections
    import json
    py, dp, hp, rp = (load(n) for n in ('paths_year', 'day_path', 'hour_path', 'ref_path'))
    out = {'news_pv': int(py.loc[py.news, 'page_views'].sum()), 'site_pv': TOTAL_SITE}
    # לפי סוג עמוד
    kind = lambda p: ('עדכונים שוטפים' if ART.match(p) and '/live-' in p else 'כתבות' if ART.match(p) else 'מבזקים' if 'newsflash' in p else 'סקרים' if 'skarim' in p
                      else 'לובי' if 'lobby/news' in p else 'אחר (עמודי נושא)')
    out['by_kind'] = py[py.news].groupby(py.loc[py.news, 'path'].map(kind))['page_views'].sum().sort_values(ascending=False).to_dict()
    # מה פורסם השנה: המזהה עולה עם הזמן. היום שבו פריט נקרא הכי הרבה הוא בערך יום הפרסום שלו;
    # הסף = האחוזון ה-5 של המזהים שהשיא שלהם בינואר (עם 300 צפיות לפחות באותו יום). נבדק 9.12: עולה בכל חודש.
    art = dp[dp.art].copy()
    art['id'] = art['path'].str.extract(IDRE)[0].astype(int)
    art['day'] = art['tz_time'].str[:10]
    pk = art.groupby(['id', 'day'])['page_views'].sum().reset_index().sort_values('page_views', ascending=False).drop_duplicates('id')
    first = pk.set_index('id')['day']          # יום השיא של כל פריט
    jan = pk[(pk['day'] < '2026-02-01') & (pk['page_views'] >= 300)]
    thr = int(jan['id'].quantile(.05)) - 500
    out['id_threshold'] = thr
    a = py[py.art].copy()
    a['id'] = a['path'].str.extract(IDRE)[0].astype(int)
    a['live'] = a['path'].str.contains('/live-')
    new = a[a['id'] >= thr]
    out['items_2026'] = int(new['id'].nunique())
    out['articles_2026'] = int(new.loc[~new.live, 'id'].nunique())
    out['live_2026'] = int(new.loc[new.live, 'id'].nunique())
    out['items_2026_pv'] = int(new['page_views'].sum())
    out['live_2026_pv'] = int(new.loc[new.live, 'page_views'].sum())
    out['older_items_pv'] = int(a.loc[a['id'] < thr, 'page_views'].sum())
    out['items_by_month'] = {k: int(v) for k, v in first[first.index >= thr].str[5:7].value_counts().sort_index().items()}
    new = new.groupby('id').agg(path=('path', 'first'), title=('title', lambda s: max(s, key=len)),
                                page_views=('page_views', 'sum'), live=('live', 'max')).reset_index()
    out['top_live'] = [(t, int(v)) for t, v in new[new.live].sort_values('page_views', ascending=False).head(6)[['title', 'page_views']].values]
    # יומי
    dcol = 'tz_time' if 'tz_time' in dp else 'tz_day'
    day = dp[dp.news].groupby(dp.loc[dp.news, dcol].str[:10])['page_views'].sum()
    out['days'] = len(day)
    out['day_median'] = int(day.median())
    out['top_days'] = {k: int(v) for k, v in day.sort_values(ascending=False).head(8).items()}
    out['by_month'] = {k: int(v) for k, v in day.groupby(day.index.str[5:7]).sum().items()}
    # מה הוביל ביום הגדול
    tops = {}
    for dd in list(out['top_days'])[:5]:
        x = dp[dp.news & (dp[dcol].str[:10] == dd) & dp.art].sort_values('page_views', ascending=False).head(3)
        tops[dd] = [(py.set_index('path')['title'].get(p, ''), int(v)) for p, v in zip(x['path'], x['page_views'])]
    out['top_day_articles'] = tops
    # שעות
    hcol = 'tz_time' if 'tz_time' in hp else 'tz_hour'
    hr = hp[hp.news].groupby(hp.loc[hp.news, hcol].astype(str).str[-5:-3] if hp[hcol].astype(str).str.len().max() > 2 else hp.loc[hp.news, hcol])['page_views'].sum()
    out['by_hour'] = {str(k): int(v) for k, v in hr.items()}
    # מקורות
    rf = rp[rp.news].groupby('referrer_type')['page_views'].sum().sort_values(ascending=False)
    out['by_referrer'] = {k: int(v) for k, v in rf.items()}
    # הכתבות המובילות, ולפי נושא
    out['top_articles'] = [(t, int(v), p.split('/')[3]) for p, t, v in new.sort_values('page_views', ascending=False).head(12)[['path', 'title', 'page_views']].values]
    out['by_cat'] = {k: int(v) for k, v in new.groupby(new['path'].str.split('/').str[3])['page_views'].sum().sort_values(ascending=False).items()}
    # המילה של כל חודש מהכותרות (חודש = היום הראשון שבו הכתבה נקראה)
    sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
    from month_words import pick
    t = new[new['title'] != ''].copy()
    t['m'] = t['id'].map(first).fillna('').str[5:7]
    t = t[t['m'] != '']
    w = pick(list(t['title']), list(t['m']), set())
    out['words'] = {m: {'show': v['show'], 'n': v['n'], 'lift': round(v['lift'], 1), 'n_month': v['n_month'],
                        'cands': [c[0] if isinstance(c, (list, tuple)) else c for c in v.get('cands', [])][:4]} for m, v in sorted(w.items())}
    (R / 'news_story.json').write_text(json.dumps(out, ensure_ascii=False, indent=1), encoding='utf-8')
    return out


if __name__ == '__main__' and 'story' in sys.argv:
    import json
    print(json.dumps(story(), ensure_ascii=False, indent=1))
elif __name__ == '__main__':
    for name in ('paths_year', 'day_path', 'hour_path', 'ref_path'):
        d = load(name)
        print(f'{name}: rows {len(d)}, captured {d["page_views"].sum() / TOTAL_SITE:.1%} of the site, '
              f'news {d.loc[d.news, "page_views"].sum():,}, smallest row {d["page_views"].min():,}')
    py = load('paths_year')
    a = py[py.art]
    print(f'\narticles in paths_year: {len(a):,}, PV {a.page_views.sum():,}; '
          f'articles under 1,000 PV: {(a.page_views < 1000).sum():,}')
