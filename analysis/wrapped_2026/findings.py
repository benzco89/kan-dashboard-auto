#!/usr/bin/env python3
"""מחלץ את הממצאים ל"סיכום שנה" מקובצי 2026. READ-ONLY, קבצים מקומיים בלבד.

    python analysis/wrapped_2026/findings.py

כותב `findings.json` (לבנייה) ו-`FINDINGS.md` (לקריאה). שום מספר לא נכתב ביד.

## הכללים שהממצאים מכבדים

* **ארבע רשתות בסכום, לא חמש.** פייסבוק, אינסטגרם, טיקטוק ויוטיוב מכסות את
  כל התקופה ונמדדות באותה יחידה (מצטבר לפריט ליום המשיכה). X מכסה חצי שנה
  בערכי שבוע ראשון, ולכן יש לו בלוק משלו ואינו נכנס לשום סכום.
* **חודשים אינם ברי השוואה ישירה.** פריט מינואר צבר 11 חודשים ופריט מדצמבר
  ימים. לכן "החודש החזק" מדורג גם לפי צפיות לפריט, והחודש האחרון (חלקי) מסומן.
* **ריטוויטים אינם של כאן**, וסרטוני יוטיוב שנמחקו (`sheet_only_removed`)
  נשארים בסכומים אבל לא ברשימות ה"גדולים" — אין לאן לקשר אותם.
* **חשיפה לא מסוכמת בין פריטים** — אותו אדם נספר בכל פריט.
"""
import json
import os
import re
import sys

import pandas as pd

if hasattr(sys.stdout, 'reconfigure'):
    sys.stdout.reconfigure(encoding='utf-8', errors='replace')

HERE = os.path.dirname(os.path.abspath(__file__))
HEB = {'facebook': 'פייסבוק', 'instagram': 'אינסטגרם', 'tiktok': 'טיקטוק', 'youtube': 'יוטיוב'}
DAYS = ['שני', 'שלישי', 'רביעי', 'חמישי', 'שישי', 'שבת', 'ראשון']
TOP = 5
BIDI = set('‎‏‪‫‬‭‮⁦⁧⁨⁩؜﻿')


def num(s):
    return pd.to_numeric(s, errors='coerce').fillna(0)


def load(name):
    return pd.read_csv(os.path.join(HERE, name), encoding='utf-8-sig', dtype=str, low_memory=False)


def norm(net):
    """כל רשת לסכימה אחת: id, date, time, type, views, likes, comments, shares, saves, text, permalink."""
    if net == 'facebook':
        d = load('facebook_2026.csv')
        o = pd.DataFrame({'id': d['post_id'], 'likes': num(d['reactions']), 'shares': num(d['shares']),
                          'saves': pd.NA, 'text': d['text'], 'watch_hours': num(d['watch_min']) / 60})
    elif net == 'instagram':
        d = load('instagram_2026.csv')
        o = pd.DataFrame({'id': d['media_id'], 'likes': num(d['likes']), 'shares': num(d['shares']),
                          'saves': num(d['saved']), 'text': d['caption'], 'follows': num(d['follows'])})
    elif net == 'tiktok':
        d = load('tiktok_2026.csv')
        o = pd.DataFrame({'id': d['video_id'], 'likes': num(d['likes']), 'shares': num(d['shares']),
                          'saves': num(d['saves']), 'text': d['title'],
                          'whatsapp_shares': num(d['whatsapp_shares'])})
    else:
        d = load('youtube_2026.csv')
        o = pd.DataFrame({'id': d['video_id'], 'likes': num(d['likes']), 'shares': pd.NA,
                          'saves': pd.NA, 'text': d['title'], 'removed': d['source'] == 'sheet_only_removed'})
    for c in ('date', 'time', 'type', 'permalink'):
        o[c] = d[c]
    o['views'] = num(d['views'])
    o['comments'] = num(d['comments'])
    o['network'] = net
    if 'removed' not in o.columns:
        o['removed'] = False
    return o


def item(r, metric='views'):
    text = str(r['text'] if pd.notna(r['text']) else '')
    # סימני כיווניות נסתרים (נפוצים בכיתובי אינסטגרם) הופכים טקסט בתצוגה
    text = ' '.join(''.join(ch for ch in text if ch not in BIDI).split())
    # id: מזהה הפריט ברשת (בפייסבוק post id מלא) — כדי למשוך את התמונה שלו לסיכום
    return {'network': r['network'], 'id': str(r['id']), 'date': r['date'], 'type': r['type'],
            metric: int(r[metric]), 'views': int(r['views']),
            'text': text[:220] + ('…' if len(text) > 220 else ''), 'permalink': r['permalink']}


def _tokens(t):
    t = re.sub(r'@\S+|https?://\S+', '', str(t if pd.notna(t) else ''))
    return set(re.findall(r'[֐-׿A-Za-z0-9]{2,}', t))


def top_stories(a, n=5, scan=60, min_overlap=0.6):
    """הסיפורים הגדולים: אותו סיפור בכמה רשתות הוא סיפור אחד עם כמה מספרים.

    עוברים על הפריטים לפי צפיות. לכל פריט שעוד לא שויך מחפשים ברשתות האחרות, באותו
    יום או ביום שלפני/אחרי, פריט שמילותיו מכסות לפחות `min_overlap` מהכיתוב הקצר
    מבין השניים (כך נמצא שחסימות הכבישים עלו בכל ארבע הרשתות). פריט אחד לכל רשת.
    המספרים לא מסוכמים — אותו אדם יכול לראות את הסיפור בכמה רשתות."""
    live = a[~a['removed']].copy()
    live['_tk'] = live['text'].map(_tokens)
    live['_dt'] = pd.to_datetime(live['date'])
    used, out = set(), []
    for idx, r in live.sort_values('views', ascending=False).head(scan).iterrows():
        if idx in used:
            continue
        near = live[(live['network'] != r['network']) & ((live['_dt'] - r['_dt']).dt.days.abs() <= 1)
                    & ~live.index.isin(used)]
        versions = {r['network']: idx}
        for net, grp in near.groupby('network'):
            best, best_c = None, 0
            for j, s in grp.iterrows():
                c = len(r['_tk'] & s['_tk']) / max(1, min(len(r['_tk']), len(s['_tk'])))
                if c >= min_overlap and (c > best_c or (c == best_c and s['views'] > live.loc[best, 'views'])):
                    best, best_c = j, c
            if best is not None:
                versions[net] = best
        used.update(versions.values())
        vs = sorted((item(live.loc[j]) for j in versions.values()), key=lambda x: -x['views'])
        out.append({'lead': vs[0], 'versions': vs, 'networks': len(vs)})
        if len(out) == n:
            break
    return out


def top(d, metric, n=TOP):
    live = d[~d['removed'] & d[metric].notna()]
    live = live.assign(_m=pd.to_numeric(live[metric], errors='coerce')).dropna(subset=['_m'])
    return [item(r, metric) for _, r in live.sort_values('_m', ascending=False).head(n).iterrows()]


def week_of(dates):
    """שבוע ישראלי: ראשון עד שבת. מחזיר את יום ראשון של השבוע."""
    t = pd.to_datetime(dates)
    return (t - pd.to_timedelta((t.dt.dayofweek + 1) % 7, unit='D')).dt.strftime('%Y-%m-%d')


def network_block(d):
    by_day = d.groupby('date').agg(items=('id', 'size'), views=('views', 'sum'))
    by_month = d.groupby(d['date'].str[:7]).agg(items=('id', 'size'), views=('views', 'sum'))
    by_month['views_per_item'] = (by_month['views'] / by_month['items']).round(0)
    by_week = d.assign(w=week_of(d['date'])).groupby('w').agg(items=('id', 'size'), views=('views', 'sum'))
    types = d.groupby('type').agg(items=('id', 'size'), views=('views', 'sum'))
    hours = d['time'].dropna().str[:2].value_counts()
    b = {
        'items': len(d), 'views': int(d['views'].sum()),
        'median_views': int(d['views'].median()), 'mean_views': int(d['views'].mean()),
        'likes': int(d['likes'].sum()), 'comments': int(d['comments'].sum()),
        'first_date': d['date'].min(), 'last_date': d['date'].max(),
        'days_with_items': int(d['date'].nunique()),
        'items_per_day': round(len(d) / d['date'].nunique(), 1),
        'items_over_1m_views': int((d['views'] >= 1_000_000).sum()),
        'top1_share_of_views_pct': round(100 * d['views'].max() / d['views'].sum(), 1),
        'top10_share_of_views_pct': round(100 * d['views'].nlargest(10).sum() / d['views'].sum(), 1),
        'busiest_day': {'date': by_day['items'].idxmax(), 'items': int(by_day['items'].max())},
        'biggest_publish_day': {'date': by_day['views'].idxmax(), 'views': int(by_day['views'].max()),
                                'items': int(by_day.loc[by_day['views'].idxmax(), 'items'])},
        'biggest_week': {'week_starting_sunday': by_week['views'].idxmax(),
                         'views': int(by_week['views'].max()),
                         'items': int(by_week.loc[by_week['views'].idxmax(), 'items'])},
        'peak_publish_hour': {'hour': hours.idxmax() + ':00', 'items': int(hours.max())},
        'months': [{'month': m, 'items': int(r['items']), 'views': int(r['views']),
                    'views_per_item': int(r['views_per_item'])} for m, r in by_month.iterrows()],
        'types': [{'type': t, 'items': int(r['items']), 'views': int(r['views']),
                   'share_of_items_pct': round(100 * r['items'] / len(d), 1),
                   'share_of_views_pct': round(100 * r['views'] / d['views'].sum(), 1)}
                  for t, r in types.sort_values('views', ascending=False).iterrows()],
        'top_by_views': top(d, 'views'),
        'top_by_comments': top(d, 'comments', 3),
        'top_by_likes': top(d, 'likes', 3),
    }
    if d['shares'].notna().any():
        b['shares'] = int(num(d['shares']).sum())
        b['top_by_shares'] = top(d, 'shares', 3)
    if d['saves'].notna().any():
        b['saves'] = int(num(d['saves']).sum())
        b['top_by_saves'] = top(d, 'saves', 3)
    if 'watch_hours' in d.columns:
        b['watch_hours'] = int(d['watch_hours'].sum())
    if 'whatsapp_shares' in d.columns:
        b['whatsapp_shares'] = int(d['whatsapp_shares'].sum())
    if 'follows' in d.columns:
        b['follows_attributed_to_posts'] = int(d['follows'].sum())
        b['top_by_follows'] = top(d, 'follows', 3)
    if d['removed'].any():
        b['removed_items'] = int(d['removed'].sum())
        b['removed_views'] = int(d.loc[d['removed'], 'views'].sum())
    return b


def followers():
    f = load('followers_monthly.csv')
    out = {}
    for net, sub in f.groupby('network'):
        y = sub[sub['month'] >= '2026-01'].sort_values('month')
        start, end = y.iloc[0], y.iloc[-1]
        full_year = start['first_date'] == '2026-01-01'
        out[net] = {'measured_from': sub['series_true_start'].iloc[0],
                    'start_date': start['first_date'], 'start_value': int(start['first_value']),
                    'end_date': end['last_date'], 'end_value': int(end['last_value']),
                    'gained': int(end['last_value']) - int(start['first_value']),
                    'covers_year_from_jan_1': bool(full_year)}
    return out


def x_block():
    d = load('x_2026_sheet_period.csv')
    own = d[d['is_retweet'] != 'True'].copy()
    own['views'] = num(own['views'])
    for c in ('likes', 'retweets', 'replies'):
        own[c] = num(own[c])
    own = own.assign(network='x', removed=False, id=own['tweet_id'], comments=own['replies'])
    by_day = own.groupby('date').agg(items=('id', 'size'), views=('views', 'sum'))
    return {'note': 'תקופת הגיליון בלבד (מ-21.6), ערכי שבוע ראשון, בלי ריטוויטים. לא נכנס לשום סכום שנתי.',
            'first_date': own['date'].min(), 'last_date': own['date'].max(),
            'tweets': len(own), 'retweets_excluded': int((d['is_retweet'] == 'True').sum()),
            'views': int(own['views'].sum()), 'median_views': int(own['views'].median()),
            'tweets_per_day': round(len(own) / own['date'].nunique(), 1),
            'busiest_day': {'date': by_day['items'].idxmax(), 'items': int(by_day['items'].max())},
            'biggest_publish_day': {'date': by_day['views'].idxmax(), 'views': int(by_day['views'].max())},
            'top_by_views': top(own, 'views'), 'top_by_likes': top(own, 'likes', 3)}


def stories_block():
    d = load('instagram_stories_2026.csv')
    v = num(d['views'])
    by_day = d.assign(v=v).groupby('date').agg(items=('story_id', 'size'), views=('v', 'sum'))
    return {'note': 'מ-3.7 בלבד; לכידה פעם ביום, כלומר ערך בזמן הלכידה ולא הסופי.',
            'first_date': d['date'].min(), 'last_date': d['date'].max(), 'stories': len(d),
            'views': int(v.sum()), 'median_views': int(v.median()),
            'busiest_day': {'date': by_day['items'].idxmax(), 'items': int(by_day['items'].max())}}


def desk(a):
    """עובדות על הדסק עצמו, לחידון: מתי מעלים, על מי כותבים, ומה כמעט קרה."""
    txt = a['text'].fillna('').astype(str)
    hour = pd.to_numeric(a['time'].fillna('').astype(str).str[:2], errors='coerce')
    days = (pd.Timestamp(a['date'].max()) - pd.Timestamp(a['date'].min())).days + 1

    def mentions(name):          # שם עם תחיליות (ונתניהו, לטראמפ), לא בתוך מילה ארוכה יותר
        return int(txt.str.contains(r'(?<![א-ת])[ושהלבמכ]{0,2}%s(?![א-ת])' % name).sum())

    emoji = {}
    for t in txt:
        for ch in t:
            if ord(ch) >= 0x1F300:
                emoji[ch] = emoji.get(ch, 0) + 1
    night = a[(hour >= 1) & (hour < 5)]
    under = a[(a['views'] < 1_000_000) & ~a['removed']].nlargest(1, 'views').iloc[0]
    tt = load('tiktok_2026.csv')
    return {
        'days_in_period': days, 'days_with_items': int(a['date'].nunique()),
        'items_by_hour': {'%02d' % h: int((hour == h).sum()) for h in range(24)},
        'night_items_01_05': len(night), 'night_top': item(night.nlargest(1, 'views').iloc[0]),
        'mentions': {n: mentions(n) for n in ('נתניהו', 'טראמפ')},
        'emoji_top': [{'emoji': e, 'count': c} for e, c in sorted(emoji.items(), key=lambda kv: -kv[1])[:3]],
        'items_with_quote_marks_pct': round(100 * txt.str.contains('["״“”]').mean(), 1),
        'items_saying_tsfu': int(txt.str.contains(r'(?<![א-ת])צפו(?![א-ת])').sum()),
        'almost_million': dict(item(under), missing=int(1_000_000 - under['views'])),
        'views_per_item': {n: int(a.loc[a['network'] == n, 'views'].mean()) for n in HEB},
        'tiktok_video_hours': round(num(tt['duration_sec']).sum() / 3600, 1),
    }


def combined(frames):
    a = pd.concat(frames, ignore_index=True)
    by_day = a.groupby('date').agg(items=('id', 'size'), views=('views', 'sum'))
    per_net = a.pivot_table(index='date', columns='network', values='views', aggfunc='sum').fillna(0)
    by_week = a.assign(w=week_of(a['date'])).groupby('w').agg(items=('id', 'size'), views=('views', 'sum'))
    by_month = a.groupby(a['date'].str[:7]).agg(items=('id', 'size'), views=('views', 'sum'))
    by_month['views_per_item'] = (by_month['views'] / by_month['items']).round(0)
    full = by_month.iloc[:-1]            # החודש האחרון חלקי
    dow = pd.to_datetime(a['date']).dt.dayofweek
    by_dow = a.assign(d=dow).groupby('d').agg(items=('id', 'size'))
    n_days = pd.to_datetime(pd.Series(sorted(a['date'].unique()))).dt.dayofweek.value_counts()

    def day(dt):
        # publish_times: שעת הפרסום (שעון ישראל) של כל פריט באותו יום, לשעון של הסיכום.
        # יוצא דופן: סרטוני יוטיוב שנמחקו נשארו עם שעת הגיליון (UTC).
        return {'date': dt, 'items': int(by_day.loc[dt, 'items']), 'views': int(by_day.loc[dt, 'views']),
                'by_network': {k: int(v) for k, v in per_net.loc[dt].items()},
                'publish_times': sorted(a.loc[a['date'] == dt, 'time'].dropna().str[:5].tolist()),
                'top_items': top(a[a['date'] == dt], 'views', 3)}

    def week(w, r):
        days = [(pd.Timestamp(w) + pd.Timedelta(days=i)).strftime('%Y-%m-%d') for i in range(7)]
        return {'week_starting_sunday': w, 'items': int(r['items']), 'views': int(r['views']),
                'days': [{'date': d, 'items': int(by_day['items'].get(d, 0)),
                          'views': int(by_day['views'].get(d, 0))} for d in days]}

    return {
        'networks': list(HEB), 'first_date': a['date'].min(), 'last_date': a['date'].max(),
        'items': len(a), 'views': int(a['views'].sum()),
        'likes': int(a['likes'].sum()), 'comments': int(a['comments'].sum()),
        'items_per_day': round(len(a) / a['date'].nunique(), 1),
        'items_over_1m_views': int((a['views'] >= 1_000_000).sum()),
        'items_over_5m_views': int((a['views'] >= 5_000_000).sum()),
        'share_of_views_pct': {n: round(100 * a.loc[a['network'] == n, 'views'].sum() / a['views'].sum(), 1)
                               for n in HEB},
        'share_of_items_pct': {n: round(100 * (a['network'] == n).mean(), 1) for n in HEB},
        'top_by_views': top(a, 'views', 10),
        'top_stories': top_stories(a),
        'top_by_comments': top(a, 'comments', 5),
        'busiest_days': [day(d) for d in by_day['items'].nlargest(3).index],
        'biggest_publish_days': [day(d) for d in by_day['views'].nlargest(5).index],
        'quietest_day': day(by_day['items'].idxmin()),
        'biggest_weeks': [week(w, r) for w, r in by_week.nlargest(3, 'views').iterrows()],
        'months': [{'month': m, 'items': int(r['items']), 'views': int(r['views']),
                    'views_per_item': int(r['views_per_item'])} for m, r in by_month.iterrows()],
        'biggest_month_by_views': full['views'].idxmax(),
        'biggest_month_by_views_per_item': full['views_per_item'].idxmax(),
        'busiest_month_by_items': full['items'].idxmax(),
        'last_month_is_partial': by_month.index[-1],
        'items_per_weekday': {DAYS[i]: round(by_dow.loc[i, 'items'] / n_days[i], 1) for i in range(7)},        'desk': desk(a),
    }


def fmt(n):
    return format(int(n), ',')


def md(F):
    c = F['all_four']
    L = ['# ממצאים לסיכום 2026 — נכתב על ידי `findings.py`', '',
         'לא לערוך ביד. **התקופה: %s עד %s — לא שנה שלמה.** כל המספרים מצטברים ליום המשיכה.' % (
             c['first_date'], c['last_date']), '',
         '## ארבע הרשתות יחד (פייסבוק, אינסטגרם, טיקטוק, יוטיוב)', '',
         '- **%s פריטים, %s צפיות**, %s לייקים/ריאקציות, %s תגובות.' % (
             fmt(c['items']), fmt(c['views']), fmt(c['likes']), fmt(c['comments'])),
         '- %s פריטים ביום בממוצע. %s פריטים עברו מיליון צפיות, %s עברו חמישה מיליון.' % (
             c['items_per_day'], fmt(c['items_over_1m_views']), fmt(c['items_over_5m_views'])),
         '- חלק מהצפיות: ' + ', '.join('%s %s%%' % (HEB[n], v) for n, v in c['share_of_views_pct'].items())
         + '. חלק מהפריטים: ' + ', '.join('%s %s%%' % (HEB[n], v) for n, v in c['share_of_items_pct'].items()) + '.',
         '- פריטים ליום לפי יום בשבוע: ' + ', '.join('%s %s' % kv for kv in c['items_per_weekday'].items()) + '.',
         '', '### עשרת הגדולים של השנה', '',
         '| # | רשת | תאריך | צפיות | פריט |', '|---|---|---|---|---|']
    for i, t in enumerate(c['top_by_views'], 1):
        L.append('| %d | %s | %s | %s | [%s](%s) |' % (
            i, HEB[t['network']], t['date'], fmt(t['views']), t['text'][:90].replace('|', '/'), t['permalink']))
    L += ['', '### חמשת הסיפורים הגדולים (אותו סיפור בכמה רשתות = סיפור אחד, המספרים לא מסוכמים)', '',
          '| # | תאריך | סיפור | לפי רשת |', '|---|---|---|---|']
    for i, s in enumerate(c['top_stories'], 1):
        L.append('| %d | %s | %s | %s |' % (
            i, s['lead']['date'], s['lead']['text'][:70].replace('|', '/'),
            ' · '.join('%s %s' % (HEB[v['network']], fmt(v['views'])) for v in s['versions'])))
    L += ['', '### הימים', '',
          '**הכי הרבה פריטים:** ' + '; '.join('%s (%s פריטים)' % (d['date'], d['items']) for d in c['busiest_days']) + '.',
          '', '**ימי הפרסום שצברו הכי הרבה צפיות** (צפיות של מה שפורסם באותו יום, עד היום):', '',
          '| תאריך | פריטים | צפיות | הפריט המוביל |', '|---|---|---|---|']
    for d in c['biggest_publish_days']:
        t = d['top_items'][0]
        L.append('| %s | %s | %s | %s: %s (%s) |' % (
            d['date'], d['items'], fmt(d['views']), HEB[t['network']], t['text'][:70].replace('|', '/'), fmt(t['views'])))
    L += ['', '**השבועות הגדולים** (ראשון–שבת): ' + '; '.join(
        'שבוע %s — %s צפיות' % (w['week_starting_sunday'], fmt(w['views'])) for w in c['biggest_weeks']) + '.',
        '', '### החודשים', '',
        'פריט ישן צבר יותר זמן, ולכן ההשוואה מוטה לטובת תחילת השנה. %s חלקי.' % c['last_month_is_partial'], '',
        '| חודש | פריטים | צפיות | צפיות לפריט |', '|---|---|---|---|']
    for m in c['months']:
        L.append('| %s | %s | %s | %s |' % (m['month'], fmt(m['items']), fmt(m['views']), fmt(m['views_per_item'])))
    L += ['', 'החודש עם הכי הרבה צפיות: **%s**; הכי הרבה צפיות לפריט: **%s**; הכי הרבה פריטים: **%s**.' % (
        c['biggest_month_by_views'], c['biggest_month_by_views_per_item'], c['busiest_month_by_items']), '']

    for n in HEB:
        b = F['networks'][n]
        L += ['## %s' % HEB[n], '',
              '- %s פריטים, %s צפיות; חציון %s לפריט, ממוצע %s. %s ביום.' % (
                  fmt(b['items']), fmt(b['views']), fmt(b['median_views']), fmt(b['mean_views']), b['items_per_day']),
              '- %s פריטים מעל מיליון. הפריט הגדול הוא %s%% מכל הצפיות, עשרת הגדולים %s%%.' % (
                  fmt(b['items_over_1m_views']), b['top1_share_of_views_pct'], b['top10_share_of_views_pct']),
              '- היום העמוס: %s (%s פריטים). יום הפרסום הגדול: %s (%s צפיות). שעת הפרסום השכיחה: %s.' % (
                  b['busiest_day']['date'], b['busiest_day']['items'], b['biggest_publish_day']['date'],
                  fmt(b['biggest_publish_day']['views']), b['peak_publish_hour']['hour'])]
        extra = []
        for k, lab in (('shares', 'שיתופים'), ('saves', 'שמירות'), ('watch_hours', 'שעות צפייה'),
                       ('whatsapp_shares', 'מהם שיתופים לוואטסאפ'),
                       ('follows_attributed_to_posts', 'עוקבים שיוחסו לפוסטים')):
            if k in b:
                extra.append('%s %s' % (fmt(b[k]), lab))
        if extra:
            L.append('- ' + ', '.join(extra) + '.')
        if 'removed_items' in b:
            L.append('- %s סרטונים שנמחקו/הוסתרו (%s צפיות) נספרים בסכום ואינם ברשימות.' % (
                b['removed_items'], fmt(b['removed_views'])))
        L.append('- פורמטים: ' + '; '.join('%s — %s%% מהפריטים, %s%% מהצפיות' % (
            t['type'], t['share_of_items_pct'], t['share_of_views_pct']) for t in b['types']) + '.')
        L += ['', '| # | תאריך | צפיות | פריט |', '|---|---|---|---|']
        for i, t in enumerate(b['top_by_views'], 1):
            L.append('| %d | %s | %s | [%s](%s) |' % (
                i, t['date'], fmt(t['views']), t['text'][:100].replace('|', '/'), t['permalink']))
        for key, lab in (('top_by_comments', 'הכי הרבה תגובות'), ('top_by_shares', 'הכי משותף'),
                         ('top_by_saves', 'הכי נשמר'), ('top_by_follows', 'הביא הכי הרבה עוקבים')):
            if key in b and b[key]:
                t = b[key][0]
                m = key.replace('top_by_', '')
                L.append('')
                L.append('**%s:** %s — [%s](%s) (%s)' % (
                    lab, fmt(t[m]), t['text'][:90].replace('|', '/'), t['permalink'], t['date']))
        L.append('')

    L += ['## עוקבים', '', '| רשת | מ | ערך | עד | ערך | נוספו | מכסה מ-1.1? |', '|---|---|---|---|---|---|---|']
    for n, f in F['followers'].items():
        L.append('| %s | %s | %s | %s | %s | %s | %s |' % (
            n, f['start_date'], fmt(f['start_value']), f['end_date'], fmt(f['end_value']),
            fmt(f['gained']), 'כן' if f['covers_year_from_jan_1'] else '**לא**'))
    x, s = F['x_sheet_period'], F['stories_sheet_period']
    L += ['', '## X — בנפרד, %s עד %s' % (x['first_date'], x['last_date']), '', x['note'], '',
          '- %s ציוצים (%s ריטוויטים הוצאו), %s צפיות, חציון %s, %s ביום.' % (
              fmt(x['tweets']), x['retweets_excluded'], fmt(x['views']), fmt(x['median_views']), x['tweets_per_day']),
          '- היום העמוס: %s (%s ציוצים).' % (x['busiest_day']['date'], x['busiest_day']['items']),
          '', '| # | תאריך | צפיות | ציוץ |', '|---|---|---|---|']
    for i, t in enumerate(x['top_by_views'], 1):
        L.append('| %d | %s | %s | [%s](%s) |' % (
            i, t['date'], fmt(t['views']), t['text'][:100].replace('|', '/'), t['permalink']))
    L += ['', '## סטוריז — בנפרד, %s עד %s' % (s['first_date'], s['last_date']), '', s['note'], '',
          '- %s סטוריז, %s צפיות, חציון %s. היום העמוס: %s (%s).' % (
              fmt(s['stories']), fmt(s['views']), fmt(s['median_views']),
              s['busiest_day']['date'], s['busiest_day']['items']), '']
    return '\n'.join(L)


def main():
    frames = {n: norm(n) for n in HEB}
    F = {'period': {}, 'all_four': combined(list(frames.values())),
         'networks': {n: network_block(d) for n, d in frames.items()},
         'followers': followers(), 'x_sheet_period': x_block(), 'stories_sheet_period': stories_block()}
    F['period'] = {'from': F['all_four']['first_date'], 'to': F['all_four']['last_date'],
                   'full_year': False,
                   'basis': 'מצטבר לפריט ליום המשיכה (2026-12-06); X וסטוריז בערכי הגיליון'}
    with open(os.path.join(HERE, 'findings.json'), 'w', encoding='utf-8', newline='\n') as f:
        json.dump(F, f, ensure_ascii=False, indent=1)
    out = md(F)
    with open(os.path.join(HERE, 'FINDINGS.md'), 'w', encoding='utf-8', newline='\n') as f:
        f.write(out)
    print(out)


if __name__ == '__main__':
    main()
