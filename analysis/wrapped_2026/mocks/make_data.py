#!/usr/bin/env python3
"""כותב `data.js` למוקים: כל פריט של ארבע הרשתות כנקודה (יום בשנה, צפיות, רשת),
ועוד הכותרות של הגדולים. קורא רק את קובצי 2026 שבתיקייה שמעל.

    python analysis/wrapped_2026/mocks/make_data.py
"""
import json
import os
import sys

import pandas as pd

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, '..'))
import findings as F  # noqa: E402

NETS = list(F.HEB)
frames = [F.norm(n) for n in NETS]
a = pd.concat(frames, ignore_index=True)
doy = (pd.to_datetime(a['date']) - pd.Timestamp('2026-01-01')).dt.days
pts = [[int(d), int(v), NETS.index(n)] for d, v, n in zip(doy, a['views'], a['network']) if v > 0]
top = a[~a['removed']].sort_values('views', ascending=False).head(120)
heads = [F.item(r)['text'][:90] for _, r in top.iterrows()]
fj = json.load(open(os.path.join(HERE, '..', 'findings.json'), encoding='utf-8'))
af, nw = fj['all_four'], fj['networks']
day = lambda d: next(x for x in af['biggest_publish_days'] if x['date'] == d)
fol = fj['followers']
facts = {
    'period_to': fj['period']['to'],
    'items': af['items'], 'views': af['views'], 'per_day': af['items_per_day'],
    'busiest': af['busiest_days'][0], 'over_1m': af['items_over_1m_views'],
    'over_5m': af['items_over_5m_views'],
    'share_views': af['share_of_views_pct'], 'share_items': af['share_of_items_pct'],
    'net_views': {n: nw[n]['views'] for n in NETS},
    'top': af['top_by_views'][:5],
    'top_ig_same_story': nw['instagram']['top_by_views'][0],
    'big_day': {k: af['biggest_publish_days'][0][k] for k in ('date', 'items', 'views', 'top_items')},
    'big_week': af['biggest_weeks'][0],
    'most_shared': nw['tiktok']['top_by_shares'][0],
    'most_commented': af['top_by_comments'][0],
    'most_saved': nw['instagram']['top_by_saves'][0],
    'shares_total': sum(nw[n].get('shares', 0) for n in NETS),
    'followers': {n: fol[n]['gained'] for n in ('facebook', 'instagram', 'youtube')},
    'followers_end': {n: fol[n]['end_value'] for n in fol},
}
out = {'facts': facts, 'nets': NETS, 'pts': pts, 'heads': heads, 'last_day': int(doy.max()),
       'items': fj['all_four']['items'], 'views': fj['all_four']['views'],
       'over_1m': fj['all_four']['items_over_1m_views']}
with open(os.path.join(HERE, 'data.js'), 'w', encoding='utf-8', newline='\n') as f:
    f.write('window.W=' + json.dumps(out, ensure_ascii=False, separators=(',', ':')) + ';\n')
print(len(pts), 'points;', os.path.getsize(os.path.join(HERE, 'data.js')) // 1024, 'KB')
