#!/usr/bin/env python3
"""כותב `data.js` ל-wrapped.html ואת `images.json` (רשימת התמונות שהדף מציג).

    python analysis/wrapped_2026/findings.py          # קודם
    python analysis/wrapped_2026/mocks/make_data.py

כל מספר בדף נקרא מ-`W.facts`, וכל עובדה שם נלקחת מ-`findings.json` או מחושבת כאן
ממנה (חילוק, סכום, הפרש תאריכים). `W.src` אומר לכל מפתח מאיזה נתיב ב-JSON הוא בא.
עוד בקובץ: נקודה לכל פריט של ארבע הרשתות (יום בשנה, צפיות, רשת) לשדה, וכותרות למבזק.
"""
import json
import os
import re
import sys
from datetime import date, timedelta

import pandas as pd

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, '..'))
import findings as F  # noqa: E402

NETS = list(F.HEB)
fj = json.load(open(os.path.join(HERE, '..', 'findings.json'), encoding='utf-8'))
af, nw, fol = fj['all_four'], fj['networks'], fj['followers']

# כותרות קצרות לפריטים שמוצגים, לפי הקישור. עריכה בלבד — אין בהן מספרים מהנתונים.
# פריט שאינו כאן (למשל אחרי ריצה חוזרת ב-31.12) מקבל את תחילת הכיתוב, חתוכה בגבול מילה.
LABELS = {
    'https://www.facebook.com/reel/1364589658946540/': 'החרדים חסמו כבישים בגוש דן',
    'https://www.tiktok.com/@kan_news/video/7591527347518508309': 'שיראז: צעיר מבעיר שוטרים במטף כיבוי',
    'https://www.tiktok.com/@kan_news/video/7591508545921764628': 'ילדה קטנה הוברחה דרך גדר ההפרדה',
    'https://www.tiktok.com/@kan_news/video/7713276814914866450': 'שלושה בני 20, שניים מהם חיילים, נעצרו',
    'https://www.tiktok.com/@kan_news/video/7612196429330681108': 'איראנים בעולם: "תודה אמריקה"',
    'https://www.tiktok.com/@kan_news/video/7669926929545350420': 'חכו עד שתראו איך החדר שלהם במלון נראה',
    'https://www.facebook.com/reel/4772912536328525/': 'נוסעי טיסת פליי דובאי סוף סוף בישראל',
    'https://www.instagram.com/reel/DZIlfQsCdUd/': "הראמן הקוריאני של לים וצ'ה בעיר העתיקה",
    'https://www.instagram.com/reel/DYu3GQJmedW/': 'סולימאן בן ה-108 והסוד לחיים ארוכים',
    'https://www.youtube.com/watch?v=TIIyfJonkJ8': 'אביאל, רק בן 8, סייע לאמו בהתקף חרדה',
}
# תגית של שתיים-שלוש מילים לסיפורים הגדולים, לשדה (שם אין מקום לכותרת)
TAGS = {
    'https://www.facebook.com/reel/1364589658946540/': 'חסימות הכבישים',
    'https://www.tiktok.com/@kan_news/video/7591527347518508309': 'שיראז',
    'https://www.tiktok.com/@kan_news/video/7591508545921764628': 'גדר ההפרדה',
    'https://www.tiktok.com/@kan_news/video/7713276814914866450': 'שלושה בני 20',
    'https://www.tiktok.com/@kan_news/video/7612196429330681108': '"תודה אמריקה"',
}
# הערה ליום השקט — רק אם זה עדיין אותו תאריך
DAY_NOTES = {'2026-09-21': 'יום כיפור'}


# אימוג'י, תווי כיוון, סימוני *אזהרה* וקרדיט בסוגריים בסוף — לא שייכים לכותרת על המסך
JUNK = re.compile('[️‍‎‏‪-‮⁦-⁩]')
EMOJI = re.compile('[\U0001F000-\U0001FAFF☀-➿]+')       # אימוג'י באמצע משפט מפריד בין חלקים
# למבזק בלבד: התאבדות ואזהרות צפייה לא רצים בפס כותרות של סיכום שנה; וגם כיתוב משובש
# (אות לטינית או סימן קריאה שדבוקים למילה עברית, למשל "הש!דדים")
TICKER_SKIP = re.compile(r'קץ לחיי|התאבד|אזהרת צפייה|תיעוד קשה|[A-Za-z!][֐-׿]')


def headline(it, n=46):
    if it['permalink'] in LABELS:
        return LABELS[it['permalink']]
    t = EMOJI.sub(' · ', JUNK.sub('', it['text']))
    t = re.sub(r'\*[^*\n]*\*', '', t)
    t = re.sub(r'@\S+|https?://\S+|\|.*$', '', t)
    t = re.sub(r'\s*\([^()]*\)\s*$', '', t.strip())
    t = re.sub(r'\s+[A-Za-z]+(?: [A-Za-z]+)+\s*$', '', t)      # קרדיט צלם באנגלית בסוף
    t = re.sub(r'\s+', ' ', t)
    t = re.sub(r'(?: ·)+', ' ·', t).strip(' -…·')
    if len(t) <= n:
        return t
    cut = t[:n]
    cut = cut[:cut.rfind(' ')].rstrip(' -,:')
    if cut.count('(') > cut.count(')'):          # סוגר שנחתך באמצע
        cut = cut[:cut.rfind('(')].rstrip(' -,:')
    return cut + '…'


IMAGES = {}   # key -> רשומה ב-images.json


def img_key(it):
    k = '%s_%s' % (it['network'], re.sub(r'[^A-Za-z0-9_-]', '', it['id']))
    IMAGES.setdefault(k, {'key': k, 'platform': it['network'], 'id': it['id'],
                          'permalink': it['permalink'], 'date': it['date']})
    return k


def show(it, metric=None, extra=()):
    """פריט כפי שהדף צריך אותו: כותרת, רשת, תאריך, מספרים, ומועמדות לתמונה."""
    out = {'label': headline(it), 'network': it['network'], 'date': it['date'],
           'views': it['views'], 'img': [img_key(it)]}
    if metric:
        out[metric] = it[metric]
    for e in extra:
        out['img'].append(img_key(e))
    return out


def dm(d):
    y, m, dd = d.split('-')
    return '%d.%d' % (int(dd), int(m))


# ---- השדה והמבזק
frames = [F.norm(n) for n in NETS]
a = pd.concat(frames, ignore_index=True)
doy = (pd.to_datetime(a['date']) - pd.Timestamp('2026-01-01')).dt.days
def _minute(t):
    """דקה ביום (0–1439) משעת הפרסום; -1 כשאין שעה."""
    try:
        h, m = str(t).split(':')[:2]
        return int(h) * 60 + int(m)
    except ValueError:
        return -1


pts = [[int(d), int(v), NETS.index(n), _minute(t)]
       for d, v, n, t in zip(doy, a['views'], a['network'], a['time']) if v > 0]
top = a[~a['removed']].sort_values('views', ascending=False).head(120)
heads = []
for _, r in top.iterrows():                    # אותו סיפור בכמה רשתות — פעם אחת במבזק
    if TICKER_SKIP.search(str(r['text'])):
        continue
    h = headline(F.item(r), 70)
    if len(re.findall('[֐-׿]', h)) < 12:        # כיתוב שהוא רק קרדיט או אימוג'י
        continue
    if not any(h[:24] == x[:24] for x in heads):
        heads.append(h)

# ---- העובדות
stories = []
for s in af['top_stories']:
    lead = s['lead']
    st = show(lead, extra=[v for v in s['versions'] if v['permalink'] != lead['permalink']])
    st['tag'] = TAGS.get(lead['permalink'], '')
    st['versions'] = [{'network': v['network'], 'views': v['views']} for v in s['versions']]
    stories.append(st)

ig_top = nw['instagram']['top_by_views'][0]
assert any(IMAGES[k]['permalink'] == ig_top['permalink'] for k in stories[0]['img']), \
    'הפריט המוביל באינסטגרם כבר אינו חלק מהסיפור הראשון — לבדוק את כרטיס הפריט של השנה'

busy = af['busiest_days'][0]
quiet = af['quietest_day']
big_day = af['biggest_publish_days'][0]
wk = af['biggest_weeks'][0]
wk_end = (date.fromisoformat(wk['week_starting_sunday']) + timedelta(days=6)).isoformat()
WEEKDAYS = ['ראשון', 'שני', 'שלישי', 'רביעי', 'חמישי', 'שישי', 'שבת']
fb_hours = nw['facebook']['watch_hours']
fb_years = fb_hours / (24 * 365.25)
period_to = fj['period']['to']
tt = nw['tiktok']

facts = {
    'period_from': fj['period']['from'], 'period_to': period_to,
    'items': af['items'], 'views': af['views'], 'per_day': af['items_per_day'],
    'views_per_item': round(af['views'] / af['items']),
    'weekday': [{'day': d, 'items': af['items_per_weekday'][d]} for d in WEEKDAYS],
    'busiest': {'date': busy['date'], 'items': busy['items'], 'times': busy['publish_times'],
                'minutes_between': round(24 * 60 / busy['items']),
                'top': show(busy['top_items'][0])},
    'quietest': {'date': quiet['date'], 'items': quiet['items'], 'times': quiet['publish_times'],
                 'first_time': quiet['publish_times'][0], 'note': DAY_NOTES.get(quiet['date'], '')},
    'share_views': af['share_of_views_pct'], 'share_items': af['share_of_items_pct'],
    'over_1m': af['items_over_1m_views'], 'over_5m': af['items_over_5m_views'],
    'over_1m_by_net': {n: nw[n]['items_over_1m_views'] for n in NETS},
    'stories': stories,
    'big_day': {'date': big_day['date'], 'items': big_day['items'], 'views': big_day['views'],
                'stories_that_day': sum(1 for s in af['top_stories'][:3]
                                        if s['lead']['date'] == big_day['date'])},
    'big_week': {'start': wk['week_starting_sunday'], 'end': wk_end, 'items': wk['items'],
                 'views': wk['views'], 'days': wk['days']},
    'shared': show(tt['top_by_shares'][0], 'shares'),
    'tt_shares': tt['shares'], 'tt_whatsapp': tt['whatsapp_shares'],
    'tt_whatsapp_pct': round(100 * tt['whatsapp_shares'] / tt['shares']),
    'loves': [dict(show(nw['instagram']['top_by_saves'][0], 'saves'), kind='saves'),
              dict(show(nw['instagram']['top_by_likes'][0], 'likes'), kind='likes'),
              dict(show(nw['youtube']['top_by_likes'][0], 'likes'), kind='likes')],
    'fb_watch_hours': fb_hours, 'fb_watch_years': round(fb_years),
    'fb_watch_since': int(period_to[:4]) - round(fb_years),
    'followers': {n: fol[n]['gained'] for n in ('facebook', 'instagram', 'youtube')},
    'followers_sum': sum(fol[n]['gained'] for n in ('facebook', 'instagram', 'youtube')),
    'desk': dict(af['desk'], night_top=show(af['desk']['night_top']),
                 almost_million=dict(show(af['desk']['almost_million']), missing=af['desk']['almost_million']['missing'])),
    'likes': af['likes'], 'comments': af['comments'],
}

# מאיפה כל עובדה באה (נתיב ב-findings.json, או החישוב)
src = {
    'items': 'all_four.items', 'views': 'all_four.views', 'per_day': 'all_four.items_per_day',
    'views_per_item': 'all_four.views / all_four.items',
    'weekday': 'all_four.items_per_weekday',
    'busiest': 'all_four.busiest_days[0] (date, items, publish_times, top_items[0])',
    'busiest.minutes_between': '1440 / all_four.busiest_days[0].items',
    'quietest': 'all_four.quietest_day (date, items, publish_times)',
    'share_views': 'all_four.share_of_views_pct', 'share_items': 'all_four.share_of_items_pct',
    'over_1m': 'all_four.items_over_1m_views', 'over_5m': 'all_four.items_over_5m_views',
    'over_1m_by_net': 'networks.<net>.items_over_1m_views',
    'stories': 'all_four.top_stories[0..4] (lead + versions[].views)',
    'big_day': 'all_four.biggest_publish_days[0]',
    'big_day.stories_that_day': 'count of all_four.top_stories[0..2] with lead.date == big_day.date',
    'big_week': 'all_four.biggest_weeks[0] (+ end = start + 6 days)',
    'shared': 'networks.tiktok.top_by_shares[0]',
    'tt_shares': 'networks.tiktok.shares', 'tt_whatsapp': 'networks.tiktok.whatsapp_shares',
    'tt_whatsapp_pct': 'networks.tiktok.whatsapp_shares / networks.tiktok.shares',
    'loves': 'networks.instagram.top_by_saves[0], networks.instagram.top_by_likes[0], '
             'networks.youtube.top_by_likes[0]',
    'fb_watch_hours': 'networks.facebook.watch_hours',
    'fb_watch_years': 'networks.facebook.watch_hours / 8766',
    'fb_watch_since': 'year(period.to) - fb_watch_years',
    'followers': 'followers.<facebook|instagram|youtube>.gained',
    'followers_sum': 'sum of followers.<facebook|instagram|youtube>.gained',
    'period': 'period.from / period.to',
    'desk': 'all_four.desk', 'likes': 'all_four.likes', 'comments': 'all_four.comments',
}

out = {'facts': facts, 'src': src, 'nets': NETS, 'pts': pts, 'heads': heads}
with open(os.path.join(HERE, 'data.js'), 'w', encoding='utf-8', newline='\n') as f:
    f.write('window.W=' + json.dumps(out, ensure_ascii=False, separators=(',', ':')) + ';\n')

# רשימת התמונות: נכתבת כאן כדי שתמיד תתאים למה שהדף מציג. התמונות עצמן לא בגיט.
with open(os.path.join(HERE, 'images.json'), 'w', encoding='utf-8', newline='\n') as f:
    json.dump(sorted(IMAGES.values(), key=lambda x: x['key']), f, ensure_ascii=False, indent=1)
    f.write('\n')

print(len(pts), 'points;', os.path.getsize(os.path.join(HERE, 'data.js')) // 1024, 'KB;',
      len(IMAGES), 'image candidates')
