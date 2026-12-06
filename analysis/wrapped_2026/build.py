#!/usr/bin/env python3
"""בונה את קובצי 2026 ברמת פריט מהמשיכות שב-`raw/`, ומודד אותם. READ-ONLY.

    python analysis/wrapped_2026/build.py

קורא רק קבצים מקומיים: `raw/` (ארטיפקטים של ריצות ידניות ב-GitHub Actions) ושני
ייצואי Business Suite שכבר בריפו. לא נוגע בגיליונות, ב-API או בקולקטורים.

כל קובץ נחתך לפי **תאריך ישראל** של הפרסום, 2026-01-01 ואילך.

הפלט: קובץ לכל רשת, `followers_monthly.csv`, ו-`COVERAGE.md` + `coverage_monthly.csv`
— שנכתבים מהקבצים עצמם ולא ביד. ריצה ירוקה אינה הוכחה שנכתבו מספרים, ולכן
לכל קובץ נמדדים שורות, טווח, ושיעור האפסים בצפיות לכל חודש, ויש הצלבה מול
מקור בלתי תלוי איפה שקיים.
"""
import glob
import json
import os
import sys

import pandas as pd

if hasattr(sys.stdout, 'reconfigure'):
    sys.stdout.reconfigure(encoding='utf-8', errors='replace')

HERE = os.path.dirname(os.path.abspath(__file__))
RAW = os.path.join(HERE, 'raw')
SHEETS = os.path.join(RAW, 'sheets')
YC = os.path.join(HERE, '..', 'yearly_content')
PRES = os.path.join(HERE, '..', 'presentation')
YEAR = '2026'
TZ = 'Asia/Jerusalem'

FB_EXPORT = os.path.join(YC, 'Jan-01-2026_Aug-11-2026_1369894801784288.csv')
IG_EXPORT = os.path.join(YC, 'data_buisness_suit', 'Jan-01-2026_Aug-10-2026_1071135865260092.csv')
FB_PAGE_ID = '100064467291406'

notes = []       # שורות הצלבה ל-COVERAGE.md
summary = []     # שורה לכל קובץ
monthly = []     # שורה לכל (קובץ, חודש)


def num(s):
    return pd.to_numeric(s, errors='coerce')


def read(path, **kw):
    return pd.read_csv(path, encoding='utf-8-sig', low_memory=False, dtype=str, **kw)


def one(pattern):
    """הקובץ היחיד שמתאים לתבנית בתוך raw/, או None."""
    hits = sorted(glob.glob(os.path.join(RAW, pattern), recursive=True))
    return hits[-1] if hits else None


def sheet(name):
    p = one('sheets/**/sheet_%s.csv' % name)
    return read(p) if p else None


def il(ts_utc):
    """Series של חותמות UTC -> (תאריך, שעה) בשעון ישראל."""
    t = pd.to_datetime(ts_utc, utc=True, errors='coerce').dt.tz_convert(TZ)
    return t.dt.strftime('%Y-%m-%d'), t.dt.strftime('%H:%M')


def write(name, d, label, source, basis, views_col='views'):
    d = d[d['date'].fillna('').str[:4] == YEAR].sort_values(['date', 'time']
            if 'time' in d.columns else ['date']).reset_index(drop=True)
    path = os.path.join(HERE, name)
    d.to_csv(path, index=False, encoding='utf-8-sig')
    v = num(d[views_col]) if views_col in d.columns else pd.Series(dtype=float)
    zero = ((v.isna()) | (v == 0))
    summary.append({'file': name, 'network': label, 'rows': len(d),
                    'from': d['date'].min() if len(d) else '', 'to': d['date'].max() if len(d) else '',
                    'views': int(v.fillna(0).sum()) if len(v) else '',
                    'zero_views_pct': round(100 * zero.mean(), 1) if len(v) else '',
                    'source': source, 'views_basis': basis})
    if len(d):
        g = d.assign(_m=d['date'].str[:7], _v=v.fillna(0), _z=zero)
        for m, sub in g.groupby('_m'):
            monthly.append({'file': name, 'month': m, 'rows': len(sub),
                            'days_with_rows': sub['date'].nunique(),
                            'views': int(sub['_v'].sum()),
                            'zero_views_pct': round(100 * sub['_z'].mean(), 1)})
    print('%-28s %6d שורות  %s → %s' % (name, len(d), d['date'].min(), d['date'].max()))
    return d


# ------------------------------------------------------------------ פייסבוק

def facebook():
    p = one('facebook/**/fb_2026_metrics.csv')
    if not p:
        print('⚠️  אין משיכת פייסבוק ב-raw/facebook — מדלג')
        return
    d = read(p)
    for c in ('views', 'video_views', 'watch_min', 'reactions', 'comments', 'shares'):
        d[c] = num(d[c])
    d['key'] = d['post_id'].str.split('_').str[-1]

    # חשיפה: ה-API נשחק עם גיל הפוסט ולכן לא נמשך. שני מקורות תקפים בלבד —
    # הייצוא (1.1–11.8, ערך מצטבר ליום הייצוא) והגיליון (מיוני, ערך שבוע ראשון).
    ex = read(FB_EXPORT)
    ex = ex[ex['Page ID'] == FB_PAGE_ID]
    ex = ex.assign(key=ex['Post ID'], ex_reach=num(ex['Reach']), ex_views=num(ex['Views']))
    ex = ex.drop_duplicates('key')[['key', 'ex_reach', 'ex_views']]
    d = d.merge(ex, on='key', how='left')

    sh = sheet('facebook')
    if sh is not None:
        sh = sh.assign(sh_reach=num(sh['reach']), sh_views=num(sh['views']))
        sh = sh.drop_duplicates('post_id')[['post_id', 'sh_reach', 'sh_views']]
        d = d.merge(sh, on='post_id', how='left')
    else:
        d['sh_reach'] = d['sh_views'] = pd.NA

    d['reach'] = d['ex_reach']
    d['reach_source'] = d['ex_reach'].notna().map({True: 'business_suite_export_2026-08-11', False: ''})
    use_sheet = d['reach'].isna() & (d['date'] >= '2026-06-16') & (num(d['sh_reach']) > 0)
    d.loc[use_sheet, 'reach'] = d.loc[use_sheet, 'sh_reach']
    d.loc[use_sheet, 'reach_source'] = 'sheet_first_week'

    # הצלבות: אותם post id, שלושה מקורות
    both = d[d['ex_views'].notna() & (d['ex_views'] > 0) & (d['views'] > 0)]
    if len(both):
        notes.append('**פייסבוק מול ייצוא Business Suite (1.1–11.8), אותם post id:** %s פוסטים משותפים; '
                     'סכום צפיות API %s מול ייצוא %s (יחס %.3f); יחס חציוני לפוסט %.3f.' % (
                         format(len(both), ','), format(int(both['views'].sum()), ','),
                         format(int(both['ex_views'].sum()), ','),
                         both['views'].sum() / both['ex_views'].sum(),
                         (both['views'] / both['ex_views']).median()))
    window = d[d['date'] <= '2026-08-11']
    notes.append('פוסטים במשיכה עד 11.8: %s; מתוכם %s נמצאו בייצוא (%s לא — שיתופים/פוסטים שהייצוא לא כולל או שנוצרו אחריו).' % (
        format(len(window), ','), format(int(window['ex_views'].notna().sum()), ','),
        format(int(window['ex_views'].isna().sum()), ',')))
    hm = os.path.join(PRES, 'history_monthly.csv')
    if os.path.exists(hm):
        h = read(hm)
        h = h[(h['platform'] == 'facebook') & (h['month'] >= '2026-01') & (h['month'] <= '2026-07')]
        mine = d[(d['date'] >= '2026-01-01') & (d['date'] < '2026-08-01')]
        notes.append('**פייסבוק מול `history_monthly.csv` (ינואר–יולי):** כאן %s פריטים / %s צפיות; שם %s פריטים / %s צפיות (יחס צפיות %.3f).' % (
            format(len(mine), ','), format(int(mine['views'].sum()), ','),
            format(int(num(h['posts']).sum()), ','), format(int(num(h['views']).sum()), ','),
            mine['views'].sum() / num(h['views']).sum()))
    late = d[(d['date'] >= '2026-07-01') & num(d['sh_views']).notna() & (num(d['sh_views']) > 0)]
    if len(late):
        notes.append('**פייסבוק מול הגיליון (מיולי, כשהגיליון תקין):** %s פוסטים משותפים; API היום %s מול ערך שבוע ראשון בגיליון %s (יחס %.3f — הזנב שהגיליון לא רואה).' % (
            format(len(late), ','), format(int(late['views'].sum()), ','),
            format(int(num(late['sh_views']).sum()), ','),
            late['views'].sum() / num(late['sh_views']).sum()))
    if sh is not None:
        s26 = sheet('facebook')
        s26 = s26[s26['date'].fillna('').str[:4] == YEAR]
        miss = set(s26['post_id']) - set(d['post_id'])
        notes.append('פוסטים של 2026 שבגיליון ואינם במשיכה (נמחקו מאז או שלא חזרו): %d מתוך %s.' % (
            len(miss), format(len(s26), ',')))

    cols = ['post_id', 'date', 'time', 'type', 'views', 'video_views', 'watch_min', 'reactions',
            'comments', 'shares', 'reach', 'reach_source', 'permalink', 'text']
    write('facebook_2026.csv', d[cols], 'פייסבוק', 'Graph API v25 (fb_2025_backfill.py --year 2026)',
          'post_media_view, מצטבר ליום המשיכה')


# ---------------------------------------------------------------- אינסטגרם

def instagram():
    p = one('instagram/**/ig_lifetime_*.json')
    if not p:
        print('⚠️  אין משיכת אינסטגרם ב-raw/instagram — מדלג')
        return
    with open(p, encoding='utf-8') as f:
        d = pd.DataFrame(json.load(f)).astype(object)
    d['media_id'] = d['media_id'].astype(str)
    d['type'] = d['media_type'].map({'VIDEO': 'Reel', 'REELS': 'Reel', 'IMAGE': 'Photo',
                                     'CAROUSEL_ALBUM': 'Carousel'}).fillna(d['media_type'])
    for c in ('views', 'reach', 'likes', 'comments', 'shares', 'saved'):
        d[c] = num(d[c])

    ex = read(IG_EXPORT)
    ex = ex[ex['Account username'] == 'kan_news']
    ex = ex.assign(media_id=ex['Post ID'], ex_views=num(ex['Views']), ex_reach=num(ex['Reach']))
    m = d.merge(ex.drop_duplicates('media_id')[['media_id', 'ex_views', 'ex_reach']], on='media_id')
    ok = m[(m['ex_views'] > 0) & (m['views'] > 0)]
    if len(ok):
        notes.append('**אינסטגרם מול ייצוא Business Suite (1.1–10.8), אותם media id:** %s פוסטים משותפים מתוך %s בייצוא; '
                     'צפיות API היום %s מול ייצוא %s (יחס %.3f, חציוני לפוסט %.3f); חשיפה %s מול %s (יחס %.3f).' % (
                         format(len(ok), ','), format(len(ex), ','),
                         format(int(ok['views'].sum()), ','), format(int(ok['ex_views'].sum()), ','),
                         ok['views'].sum() / ok['ex_views'].sum(), (ok['views'] / ok['ex_views']).median(),
                         format(int(ok['reach'].sum()), ','), format(int(ok['ex_reach'].sum()), ','),
                         ok['reach'].sum() / ok['ex_reach'].sum()))
    hm = os.path.join(PRES, 'history_monthly.csv')
    if os.path.exists(hm):
        h = read(hm)
        h = h[(h['platform'] == 'instagram') & (h['month'] >= '2026-01') & (h['month'] <= '2026-07')]
        mine = d[(d['date'] >= '2026-01-01') & (d['date'] < '2026-08-01')]
        notes.append('**אינסטגרם מול `history_monthly.csv` (ינואר–יולי):** כאן %s פריטים / %s צפיות; שם %s פריטים / %s צפיות (יחס צפיות %.3f).' % (
            format(len(mine), ','), format(int(mine['views'].sum()), ','),
            format(int(num(h['posts']).sum()), ','), format(int(num(h['views']).sum()), ','),
            mine['views'].sum() / num(h['views']).sum()))
    sh = sheet('instagram')
    if sh is not None:
        s26 = sh[sh['date'].fillna('').str[:4] == YEAR]
        j = d.merge(s26.assign(sh_views=num(s26['views']))[['media_id', 'sh_views']], on='media_id')
        j = j[(j['sh_views'] > 0)]
        notes.append('**אינסטגרם מול הגיליון:** %s פוסטים משותפים; היום %s מול ערך שבוע ראשון %s (יחס %.3f). בגיליון ולא במשיכה: %d (נמחקו מאז).' % (
            format(len(j), ','), format(int(j['views'].sum()), ','), format(int(j['sh_views'].sum()), ','),
            j['views'].sum() / j['sh_views'].sum(), len(set(s26['media_id']) - set(d['media_id']))))

    first = ['media_id', 'date', 'time', 'type', 'views', 'reach', 'likes', 'comments', 'shares', 'saved']
    last = ['permalink', 'caption', 'measured_at']
    mid = [c for c in d.columns if c not in first + last + ['media_type']]
    write('instagram_2026.csv', d[first + mid + last], 'אינסטגרם',
          'Graph API v25 (ig_lifetime_export.py)', 'views, מצטבר ליום המשיכה')


# ------------------------------------------------------------------ טיקטוק

def tiktok():
    p = one('tiktok/**/tiktok_history.csv')
    if not p:
        print('⚠️  אין משיכת טיקטוק ב-raw/tiktok — מדלג (ממתין לאישור עלות)')
        return
    d = read(p)
    d['date'], d['time'] = il(pd.to_datetime(num(d['created_utc']), unit='s', utc=True))
    d['permalink'] = 'https://www.tiktok.com/@kan_news/video/' + d['video_id']
    sh = sheet('tiktok')
    if sh is not None:
        s26 = sh[sh['date'].fillna('').str[:4] == YEAR]
        j = d.assign(v=num(d['views'])).merge(
            s26.assign(sh_views=num(s26['views']))[['video_id', 'sh_views']], on='video_id')
        notes.append('**טיקטוק מול הגיליון (מ-21.6):** %s סרטונים משותפים; היום %s מול ערך שבוע ראשון %s (יחס %.3f). בגיליון ולא במשיכה: %d.' % (
            format(len(j), ','), format(int(j['v'].sum()), ','), format(int(j['sh_views'].sum()), ','),
            j['v'].sum() / max(j['sh_views'].sum(), 1), len(set(s26['video_id']) - set(d['video_id']))))
    old = os.path.join(PRES, 'pulled', 'tiktok_history.csv')
    if os.path.exists(old):
        o = read(old)
        o = o[(o['date'] >= '2026-01-02') & (o['date'] <= '2026-08-10')]
        n = d[(d['date'] >= '2026-01-02') & (d['date'] <= '2026-08-10')]
        notes.append('**טיקטוק מול המשיכה של 17.8 (2.1–10.8):** אז %s סרטונים / %s צפיות; היום %s / %s. חסרים היום: %d.' % (
            format(len(o), ','), format(int(num(o['views']).sum()), ','), format(len(n), ','),
            format(int(num(n['views']).sum()), ','), len(set(o['video_id']) - set(d['video_id']))))
    cols = ['video_id', 'date', 'time', 'type', 'duration_sec', 'views', 'likes', 'comments', 'shares',
            'whatsapp_shares', 'saves', 'permalink', 'title']
    write('tiktok_2026.csv', d[cols], 'טיקטוק', 'TikHub (deck_history_probe.py tiktok)',
          'play_count, מצטבר ליום המשיכה')


# ------------------------------------------------------------------- יוטיוב

def youtube():
    p = one('youtube/**/youtube_history.csv')
    if not p:
        print('⚠️  אין משיכת יוטיוב — מדלג')
        return
    d = read(p).drop_duplicates('video_id')
    d['date'], d['time'] = il(d['published_utc'])
    d['permalink'] = 'https://www.youtube.com/watch?v=' + d['video_id']
    d['source'] = 'api'
    sh = sheet('youtube')
    if sh is not None:
        s26 = sh[sh['published_at'].fillna('').str[:4] == YEAR].drop_duplicates('video_id')
        gone = s26[~s26['video_id'].isin(d['video_id'])].copy()
        j = d.assign(v=num(d['views'])).merge(
            s26.assign(sh_views=num(s26['views']))[['video_id', 'sh_views']], on='video_id')
        notes.append('**יוטיוב מול הגיליון:** %s סרטונים משותפים; צפיות היום %s מול הגיליון (חלון 30 יום) %s (יחס %.3f).' % (
            format(len(j), ','), format(int(j['v'].sum()), ','), format(int(j['sh_views'].sum()), ','),
            j['v'].sum() / j['sh_views'].sum()))
        # סרטון שהגיליון מכיר ויוטיוב כבר לא מחזיר גם בשאלה ישירה — נמחק או
        # הוסתר. נשאר בקובץ עם הערך האחרון שהגיליון ראה, ומסומן.
        if len(gone):
            lt = num(gone['views_lifetime']).fillna(0)
            g = pd.DataFrame({
                'video_id': gone['video_id'], 'date': gone['published_at'],
                'time': gone['published_time'],
                'type': gone['video_type'].map(lambda t: 'Shorts' if t == 'Shorts' else 'Regular'),
                'title': gone['title'], 'duration_sec': gone['duration_seconds'],
                'views': lt.where(lt > num(gone['views']).fillna(0), num(gone['views'])).astype('Int64').astype(str),
                'likes': gone['likes'], 'comments': gone['comments'],
                'permalink': 'https://www.youtube.com/watch?v=' + gone['video_id'],
                'source': 'sheet_only_removed'})
            notes.append('סרטוני 2026 שבגיליון ויוטיוב כבר לא מחזיר (נמחקו/הוסתרו): %d, עם %s צפיות לפי הערך האחרון בגיליון — בקובץ, מסומנים `source=sheet_only_removed`.' % (
                len(g), format(int(num(g['views']).sum()), ',')))
            d = pd.concat([d, g], ignore_index=True)
    cols = ['video_id', 'date', 'time', 'type', 'duration_sec', 'views', 'likes', 'comments',
            'was_live', 'source', 'permalink', 'title']
    for c in cols:
        if c not in d.columns:
            d[c] = ''
    write('youtube_2026.csv', d[cols], 'יוטיוב', 'YouTube Data API (deck_history_probe.py youtube)',
          'viewCount מצטבר לסרטון ליום המשיכה — לא "צפיות שנצפו ב-2026"')


# ------------------------------------------------------ X, סטוריז, עוקבים

def twitter():
    sh = sheet('twitter')
    if sh is None:
        return
    d = sh.copy()
    d['is_retweet'] = (d['retweet_of'].fillna('') != '') | d['text'].fillna('').str.startswith('RT @')
    cols = ['tweet_id', 'date', 'time', 'type', 'is_retweet', 'views', 'likes', 'retweets', 'replies',
            'quotes', 'bookmarks', 'retweet_of', 'orig_tweet_id', 'orig_views', 'orig_likes',
            'permalink', 'text', 'pulled_at']
    out = write('x_2026_sheet_period.csv', d[cols], 'X (תקופת הגיליון בלבד)',
                'גיליון נתוני טוויטר (GetXAPI, קולקטור יומי)', 'viewCount, ערך שבוע ראשון')
    notes.append('**X:** %d ריטוויטים מתוך %s שורות — `views` שלהם הוא מונה העטיפה ולא של הציוץ המקורי, ולכן אינם חשיפה של כאן.' % (
        int(out['is_retweet'].sum()), format(len(out), ',')))


def stories():
    sh = sheet('ig_stories')
    if sh is None:
        return
    write('instagram_stories_2026.csv', sh, 'סטוריז אינסטגרם', 'גיליון סטוריז אינסטגרם (לכידה פעם ביום)',
          'views בזמן הלכידה היומית')


def followers():
    sh = sheet('followers')
    if sh is None:
        return
    rows = []
    for net, col in (('youtube', 'yt_subscribers'), ('facebook', 'fb_followers'),
                     ('instagram', 'ig_followers'), ('tiktok', 'tt_followers'), ('x', 'tw_followers')):
        v = num(sh[col])
        ok = sh[v.notna() & (v > 0)].assign(v=v)
        ok = ok[ok['date'] >= '2025-12-01']
        true_start = ok['date'].min()
        for m, sub in ok.groupby(ok['date'].str[:7]):
            sub = sub.sort_values('date')
            rows.append({'network': net, 'month': m, 'series_true_start': true_start,
                         'first_date': sub['date'].iloc[0], 'first_value': int(sub['v'].iloc[0]),
                         'last_date': sub['date'].iloc[-1], 'last_value': int(sub['v'].iloc[-1]),
                         'days_measured': len(sub)})
    f = pd.DataFrame(rows)
    f.to_csv(os.path.join(HERE, 'followers_monthly.csv'), index=False, encoding='utf-8-sig')
    for net, sub in f.groupby('network'):
        notes.append('עוקבים %s: נמדד מ-%s (%s) עד %s (%s).' % (
            net, sub['series_true_start'].iloc[0], format(sub['first_value'].iloc[0], ','),
            sub['last_date'].iloc[-1], format(sub['last_value'].iloc[-1], ',')))
    print('followers_monthly.csv        %6d שורות' % len(f))


def coverage_md():
    s = pd.DataFrame(summary)
    m = pd.DataFrame(monthly)
    m.to_csv(os.path.join(HERE, 'coverage_monthly.csv'), index=False, encoding='utf-8-sig')
    L = ['# כיסוי — נכתב על ידי `build.py` מהקבצים עצמם', '',
         'לא לערוך ביד. להריץ שוב את `build.py` אחרי כל משיכה.', '',
         '| קובץ | שורות | מ | עד | צפיות | % אפס/ריק בצפיות | בסיס הצפיות |',
         '|---|---|---|---|---|---|---|']
    for r in s.to_dict('records'):
        L.append('| `%s` | %s | %s | %s | %s | %s | %s |' % (
            r['file'], format(r['rows'], ','), r['from'], r['to'],
            format(r['views'], ',') if r['views'] != '' else '—', r['zero_views_pct'], r['views_basis']))
    L += ['', '## לפי חודש — שורות (ושיעור האפסים בצפיות)', '']
    if len(m):
        months = sorted(m['month'].unique())
        L.append('| קובץ | ' + ' | '.join(x[5:] for x in months) + ' |')
        L.append('|---|' + '---|' * len(months))
        for f, sub in m.groupby('file', sort=False):
            d = {r['month']: r for r in sub.to_dict('records')}
            L.append('| `%s` | ' % f + ' | '.join(
                ('%s (%s%%)' % (format(d[x]['rows'], ','), d[x]['zero_views_pct'])) if x in d else '—'
                for x in months) + ' |')
    L += ['', '## הצלבות', ''] + ['- ' + n for n in notes] + ['']
    with open(os.path.join(HERE, 'COVERAGE.md'), 'w', encoding='utf-8', newline='\n') as f:
        f.write('\n'.join(L))
    print('\n'.join(L))


def main():
    facebook()
    instagram()
    tiktok()
    youtube()
    twitter()
    stories()
    followers()
    coverage_md()


if __name__ == '__main__':
    main()
