# -*- coding: utf-8 -*-
"""סיכום שנה לדסק האתר: שליפה מ-Chartbeat Advanced Queries (קריאה בלבד).

כמו analysis/elections_2026/chartbeat/advanced_queries.py: המפתח נקרא מ-.env של הפרויקט
(CHARTBEAT_API_KEY), לא נכתב לשום מקום. הפלט: raw/chartbeat/<name>.csv.

    python chartbeat_year.py probe     # יומי לכל השנה + המובילים בינואר: האם הנתונים חוזרים עד ינואר
    python chartbeat_year.py year      # השנה: יומי, מקורות, שעות, כתבות מובילות, לפי חודש
"""
import json
import os
import sys
import time
from pathlib import Path

import requests

HERE = Path(__file__).resolve().parent
ENV = Path('E:/social-dashboard-kan/.env')
for line in ENV.read_text(encoding='utf-8').splitlines():
    if line.startswith('CHARTBEAT_API_KEY='):
        os.environ.setdefault('CHARTBEAT_API_KEY', line.split('=', 1)[1].strip())
K = os.environ['CHARTBEAT_API_KEY']
H = 'kan.org.il'
B = 'https://api.chartbeat.com'
HDR = {'X-CB-AK': K}
OUT = HERE.parent / 'raw' / 'chartbeat'
OUT.mkdir(parents=True, exist_ok=True)
S, E = '2026-01-01', '2026-12-08'


def submit(name, **p):
    p.update(endpoint='page', host=H, tz='Asia/Jerusalem', sort_order='desc')
    p.setdefault('sort_column', 'page_views')
    r = requests.get(B + '/query/v2/submit/page/', params=p, headers=HDR, timeout=120)
    print('submit', name, r.status_code, r.text[:160], flush=True)
    return r.json().get('query_id') if r.status_code == 200 else None


def run(qs):
    done = {}
    for i in range(180):
        time.sleep(10)
        for name, qid in qs.items():
            if not qid or name in done:
                continue
            st = requests.get(B + '/query/v2/status/', params=dict(host=H, query_id=qid), headers=HDR, timeout=60).json().get('status')
            if st == 'completed':
                f = requests.get(B + '/query/v2/fetch/', params=dict(host=H, query_id=qid), headers=HDR, timeout=300)
                txt = f.content.decode('utf-8', 'replace')   # בלי זה requests מנחש latin-1 והעברית נשברת
                if f.status_code != 200 or txt.startswith('{'):
                    continue   # "download unsuccessful": עוד לא מוכן, מנסים שוב
                done[name] = f.status_code
                (OUT / f'{name}.csv').write_text(txt, encoding='utf-8')
                print(f'[{name}] completed t={10 * (i + 1)}s rows={txt.count(chr(10))}', flush=True)
            elif st not in ('submitted', 'running'):
                done[name] = st
                print(f'[{name}] status={st}', flush=True)
        if len(done) == len([q for q in qs.values() if q]):
            break
    print('DONE', json.dumps(done), flush=True)


mode = sys.argv[1] if len(sys.argv) > 1 else 'probe'
if mode == 'probe':
    run({
        'daily': submit('daily', start=S, end=E, metrics='page_views,page_uniques,page_avg_time',
                        dimensions='tz_day', sort_column='tz_day', limit='400'),
        'top_jan': submit('top_jan', start='2026-01-01', end='2026-01-31', metrics='page_views,page_uniques',
                          dimensions='path,title', limit='20'),
    })
elif mode == 'sections':   # האתר כולו הוא כאן 11 (שידור חי, BOX, רדיו): מה מתוכו חדשות
    run({
        'section': submit('section', start=S, end=E, metrics='page_views', dimensions='section', limit='200'),
        'top_year': submit('top_year', start=S, end=E, metrics='page_views,page_uniques,page_avg_time',
                           dimensions='path,title,section', limit='1000'),
    })
elif mode == 'refs':   # "social" של Chartbeat כולל אפליקציות והודעות (פושים, וואטסאפ): לפי מקור מדויק
    run({
        'cref_path': submit('cref_path', start=S, end=E, metrics='page_views', dimensions='canonical_referrer,path', limit='400000'),
    })
elif mode == 'more':   # ביום ובשעה 50,000 שורות תפסו רק 72-90% מהחדשות: אותו דבר, יותר שורות
    run({
        'day_path': submit('day_path', start=S, end=E, metrics='page_views', dimensions='tz_day,path', limit='400000'),
        'hour_path': submit('hour_path', start=S, end=E, metrics='page_views', dimensions='tz_hour,path', limit='400000'),
    })
else:
    # בן (9.12): "נתמקד בצ'ארטביט". אין סינון לפי כתובת, אז כל שאילתה מפורקת גם לפי path,
    # ואת החדשות (content/kan-news, מבזקים, לובי, סקרים) מסננים אצלנו (news.py).
    run({
        'paths_year': submit('paths_year', start=S, end=E, metrics='page_views,page_uniques,page_avg_time',
                             dimensions='path,title', limit='30000'),
        'day_path': submit('day_path', start=S, end=E, metrics='page_views',
                           dimensions='tz_day,path', limit='50000'),
        'hour_path': submit('hour_path', start=S, end=E, metrics='page_views',
                            dimensions='tz_hour,path', limit='50000'),
        'ref_path': submit('ref_path', start=S, end=E, metrics='page_views',
                           dimensions='referrer_type,path', limit='50000'),
    })
