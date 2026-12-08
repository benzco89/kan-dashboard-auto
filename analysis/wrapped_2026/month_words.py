"""המילה של כל חודש, מהנתונים (בן, 8.12): "המילה ששלטה יחסית בפוסטים ובציוצים שלנו".

לכל חודש: כל מילה (בלי תחיליות ו/ה/ב/ל/מ/ש/כ) וכל צמד מילים צמודות, בכמה פריטים (פוסט או ציוץ) של החודש היא מופיעה,
ופי כמה היא נפוצה בחודש הזה לעומת שאר השנה (lift). הציון: n · ln(lift), כלומר גם נפוצה וגם מיוחדת לחודש
(מילה של 12 פוסטים עם lift ענק לא גוברת על סיפור החודש, ומילה נפוצה שמופיעה כל השנה לא עולה).
צמד מנצח את המילה שלו אם הוא מופיע לפחות ב-70% מהפריטים שלה ("הפסקת האש" ולא "האש").
מילים שלא אומרות כלום (מילות קישור, "חדשות", שמות האנשים של הדסק) לא נספרות.
"""
import collections
import math
import re

PREF = set('ובלמהשכ')
VOCAB = collections.Counter()   # כל המילים כמו שהן כתובות (pick ממלא): תחילית יורדת רק כשמה שנשאר הוא מילה שקיימת בפני עצמה
STOP = set('''של את על עם זה זו זאת גם כל אחרי לא הוא היא הם הן אבל כי אם או רק עוד יותר כמו בין מול כך היה היו
אחד אחת שני שתי שלו שלה שלהם מה מי איך למה כאן חדשות כתבה כתבת מתוך מהדורת מהדורה ערוץ ערב שישי אנחנו אומר אמר
אמרה אומרים נגד אחר אחרת לפני אחרי היום הבוקר אתמול שנה שנים אלף מיליון יש אין כבר עכשיו מאוד הזה הזו האלה אלה
אותו אותה לנו להם לו לה בו בה עליו עליה שם פה שוב רגע ראשון ראשונה חדש חדשה גדול גדולה דקות שעות ימים יום
כאןחדשות מהדורתכאןחדשות דיווח מדווח מדווחת כתבנו מסביר מסבירה מספר מספרת עדכון בלעדי צפו תיעוד שידור
ישראל ישראלי ישראלית ארה"ב טראמפ ממשלה ממשלת עולם עזה'''.split())


def _words(t):
    t = re.sub(r'https?://\S+|@\S+|#\S*', ' ', t)
    return re.findall(r'[א-ת][א-ת"\'׳״]*', t)


def _stem(w):
    """בלי תחיליות: עד שלוש אותיות מ-ו/ב/ל/מ/ה/ש/כ, רק כשמה שנשאר מופיע גם לבד בטקסטים ("בלבנון" -> "לבנון",
    אבל "לבנון" נשאר, כי "בנון" לא מילה; "ונצואלה" נשאר)."""
    w = w.replace('׳', "'").replace('״', '"')
    best = w
    for k in (1, 2, 3):
        if len(w) - k < 3 or w[k - 1] not in PREF:
            break
        if VOCAB[w[k:]] >= 2:
            best = w[k:]
    return best


def terms(t, skip=()):
    """המילים והצמדים של טקסט אחד, כגזעים (בלי תחיליות). מחזיר {גזע: הכתיב כמו שהופיע}."""
    ws = _words(t)
    st = [_stem(w) for w in ws]
    out = {}
    for w, s in zip(ws, st):
        if len(s) >= 3 and s not in STOP and s not in skip:
            out.setdefault(s, w)
    for i in range(len(st) - 1):
        a, b = st[i], st[i + 1]
        if len(a) >= 2 and len(b) >= 2 and a not in STOP | set(skip) and b not in STOP | set(skip) and (len(a) >= 3 or len(b) >= 3):
            out.setdefault(a + ' ' + b, ws[i] + ' ' + ws[i + 1])
    return out


def pick(texts, months, skip=(), min_n=8):
    """texts, months: רשימות מקבילות (חודש 'MM'). מחזיר {MM: {'stem','show','n','lift','score','cands'}}."""
    VOCAB.clear()
    VOCAB.update(w.replace('׳', "'").replace('״', '"') for t in texts for w in _words(t))
    tk = [terms(t, skip) for t in texts]
    allc = collections.Counter(s for d in tk for s in d)
    N = len(tk)
    res = {}
    for m in sorted(set(months)):
        idx = [i for i, x in enumerate(months) if x == m]
        if not idx:
            continue
        mc = collections.Counter(s for i in idx for s in tk[i])
        surf = collections.defaultdict(collections.Counter)
        for i in idx:
            for s, w in tk[i].items():
                surf[s][w] += 1
        sc = {}
        for s, n in mc.items():
            if n < min_n:
                continue
            lift = (n / len(idx)) / ((allc[s] - n + 1) / max(1, N - len(idx)))
            if lift >= 3:   # פי 3 לפחות משאר השנה; פחות מזה זו מילה של כל השנה ("איראן" במרץ: פי 2)
                sc[s] = (n * math.log(lift), n, lift)
        # צמד שמכסה את רוב הפריטים של המילה שלו מחליף אותה
        for s in list(sc):
            if ' ' in s:
                for part in s.split(' '):
                    if part in sc and sc[s][1] >= .7 * sc[part][1] and sc[part][0] >= sc[s][0]:
                        sc[s] = (sc[part][0] + .01, sc[s][1], sc[s][2])
        order = sorted(sc, key=lambda s: -sc[s][0])
        # בלי צמד וגם המילה שלו ברשימת המועמדים
        cands = []
        for s in order:
            if any(s in c.split(' ') or c in s.split(' ') for c in cands):
                continue
            cands.append(s)
        if not cands:
            continue
        best = cands[0]
        # שני צמדים על אותו סיפור ("טיסת פליי" / "פליי דובאי"): אם השני כמעט באותה כמות, זה שהמילה הנוספת שלו נדירה יותר בשנה
        if ' ' in best:
            for c in order[1:8]:
                sh = set(c.split(' ')) & set(best.split(' '))
                if ' ' in c and sh and sc[c][1] >= .8 * sc[best][1]:
                    ob, oc = [w for w in best.split(' ') if w not in sh], [w for w in c.split(' ') if w not in sh]
                    if ob and oc and allc[oc[0]] < allc[ob[0]]:
                        cands = [c] + [x for x in cands if x not in (c, best)]
                        best = c
                    break
        res[m] = {'stem': best, 'show': show(best, surf[best]), 'form': form(best, surf[best]), 'n': sc[best][1],
                  'lift': round(sc[best][2], 1), 'score': round(sc[best][0], 1), 'n_month': len(idx),
                  'cands': [[show(s, surf[s]), sc[s][1], round(sc[s][2], 1)] for s in cands[:6]]}
    return res


def show(stem, surfaces):
    """איך לכתוב על המסך: הכתיב הנפוץ שאין בו תחילית חוץ מה' הידיעה ("נפאל" ולא "בנפאל", "העצרת" ולא "בעצרת")."""
    first = stem.split(' ')[0]
    ok = [(c, w) for w, c in surfaces.items() if w.split(' ')[0].replace('׳', "'") in (first, 'ה' + first)]
    return max(ok)[1] if ok else stem


def form(stem, surfaces):
    """מה סופרים: המילה בלי תחיליות (הספירה מרשה ו/ה/ב/ל/מ/ש לפניה), כמו שהיא כתובה בטקסט."""
    w = show(stem, surfaces).split(' ')
    return ' '.join([_stem(w[0])] + w[1:])


def has_stem(t, stem):
    """האם הטקסט מכיל את הגזע (מילה או צמד), עם תחיליות."""
    return stem in terms(t)
