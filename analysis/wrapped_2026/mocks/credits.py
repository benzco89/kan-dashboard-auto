"""מי קיבל קרדיט בכיתוב של פריט. משותף ל-make_people.py ולבדיקת הכיסוי.

הקרדיט מופיע בכמה צורות, וכולן בסוף הכיתוב, אחרי קרדיט הצילום שמוסר קודם:
  @handle                          אינסטגרם, טיקטוק (בכל מקום בטקסט)
  Liran Kogahinoff                 פייסבוק: שם מלא באנגלית בסוף
  (גיא מעיין, איתמר מרגלית)        סוגריים בסוף: עברית, אחד או כמה
  ...לא מומשו.  רובי המרשלג        שם בעברית אחרי רווח כפול
  איציק זוארץ, כתב כאן11 בדרום     שם ואחריו תפקיד
  אילה חסון - Ayala Hasson          שם בעברית ובאנגלית
  urilevy11kan                     handle בלי @

מחזיר שמות גולמיים (handle באותיות קטנות, או שם מלא כפי שנכתב); איחוד הכתיבים של אותו
אדם נעשה ב-make_people.py.
"""
import re

BIDI = re.compile(r'[‎‏‪-‮⁦-⁩]')
# קרדיט צילום / קישור / האשטגים / אימוג'י בסוף — נחתך לפני שמחפשים את שם הכתב
PHOTO = re.compile(r'\s*(📸|📷|🎥|צילום|צילומים|קרדיט|תמונה|תמונות|וידאו|קרדיט צילום)\s*[:׃].*$', re.S)
TAIL_JUNK = re.compile(r'(\s*(\|?\s*https?://\S+|#\S+|[\U0001F000-\U0001FAFF☀-➿️]+|[|•·]))+\s*$')
HEB = "א-ת"
HEB_WORD = r"[%s][%s'\"׳״]{1,11}" % (HEB, HEB)
HEB_NAME = re.compile(r"^%s(?:[ \-]%s){1,2}$" % (HEB_WORD, HEB_WORD))
LAT_NAME = re.compile(r"^[A-Z][a-z]+(?:[ \-][A-Z][a-z]+){1,2}$")
# מילים שלא מופיעות בשם של אדם: גופים, סוכנויות, תיאורים
NOT_NAME = set('''כאן חדשות ברשת רשת פלאש רויטרס אילוסטרציה מתוך דוברות צה"ל צה״ל משטרת משטרה
שימוש סעיף באדיבות רשתות חברתיות ארכיון החדשות מהדורת מהדורה תוכנית הסכת פודקאסט עם הפרק
צילום צילומים צלם עריכה לפי ז"ל ז״ל שלום ישראל המלחמה איראן עזה הממשלה לבנון בכל יישומוני ההסכתים זמין באתר בתוך כך
אצלנו בסטורי עכשיו גם כל'''.split())
ROLE = re.compile(r'\s*[,\-–]\s*(כתב|כתבת|כתבי|עורך|עורכת|הפרשן|פרשן|פרשנית|מגיש|מגישה)\b.*$')


def _clean(t):
    t = BIDI.sub('', t or '').strip()
    t = PHOTO.sub('', t)
    for _ in range(3):
        t = TAIL_JUNK.sub('', t).rstrip(' .')
    return t


def _name(s):
    s = ROLE.sub('', s.strip(' ,.-–')).strip()
    if HEB_NAME.match(s) and not (set(re.split(r'[ \-]', s)) & NOT_NAME):
        return s.replace('-', ' ')
    if LAT_NAME.match(s):
        return s.replace('-', ' ')
    return None


def _names(segment):
    """'גיא מעיין, איתמר מרגלית' / 'אילה חסון - Ayala Hasson' / 'Ram Eli Brandts Eran Mor-Cicurel'"""
    out = []
    parts = []
    for part in re.split(r'\s*,\s*', segment):
        # "מיכל וסרמן ושיר דבש": ו' החיבור, רק במקום שבו שני הצדדים הם שמות (לא "וסרמן")
        for m in re.finditer(r'\s+ו(?=[%s])' % HEB, part):
            left, right = part[:m.start()], part[m.end():]
            if _name(left) and _name(right):
                parts += [left, right]
                break
        else:
            parts.append(part)
    for part in parts:
        part = part.strip()
        if not part:
            continue
        both = re.split(r'\s+[\-–]\s+', part)            # עברית - English
        got = [n for n in map(_name, both) if n]
        if got:
            out += got
            continue
        run = _latin_run(part)
        if run:
            out.append(run)
    return out


def _latin_run(s):
    """'Liran Kogahinoff' -> השם. כמה שמות ברצף בלי מפריד ('Ram Eli Brandts Eran Mor-Cicurel')
    אי אפשר לחתוך בלי לדעת את השמות, אז הם חוזרים כ-'RUN:...' ו-split_runs חותך אותם."""
    words = s.replace('-', ' ').split()
    if not words or not all(re.match(r'^[A-Z][a-z]+$', w) for w in words):
        return None
    if len(words) <= 3:
        return ' '.join(words)
    return 'RUN:' + ' '.join(words)


def split_runs(found, known):
    """חותך כל RUN לשמות מתוך known (שמות שהופיעו לבד), החמדני הארוך קודם. מה שלא נחתך נזרק."""
    out = set()
    for k in found:
        if not k.startswith('RUN:'):
            out.add(k)
            continue
        w = k[4:].split()
        i = 0
        while i < len(w):
            for n in (3, 2):
                cand = ' '.join(w[i:i + n])
                if len(w[i:i + n]) == n and cand in known:
                    out.add(cand)
                    i += n
                    break
            else:
                i += 1
    return out


def credits(text):
    """הקרדיטים בכיתוב: set של שמות גולמיים."""
    raw = BIDI.sub(' ', text or '')   # תו כיוון באמצע handle הוא גבול, לא חלק ממנו
    found = {'@' + h.lower().rstrip('.') for h in re.findall(r'@([A-Za-z0-9_.]{3,})', raw)}
    t = _clean(raw)
    t = re.sub(r'\s*@[A-Za-z0-9_.]+', '', t).rstrip()
    m = re.search(r'\(([^()]{3,90})\)\s*$', t)                 # (שם, שם) בסוף
    if m:
        found |= set(_names(m.group(1)))
    else:
        tail = re.split(r'\s{2,}|\n', t)[-1] if re.search(r'\s{2,}|\n', t) else ''
        # כשיש @handle, הוא הקרדיט; מה שנשאר בסוף אחרי שהוסר הוא משפט מהכיתוב, לא שם
        if tail and not found:
            found |= set(_names(tail))
        m = re.search(r'(?:^|[^A-Za-z\s])\s*((?:[A-Z][a-z]+(?:-[A-Z][a-z]+)?\s*){2,12})$', t)   # שמות באנגלית בסוף
        if m and _latin_run(m.group(1).strip()):
            found.add(_latin_run(m.group(1).strip()))
        m = re.search(r'\s([a-z][a-z0-9_.]{5,})\s*$', t)            # handle בלי @
        if m:
            found.add('@' + m.group(1))
    return found


# יוטיוב: הקרדיט בתיאור, במשפט קבוע — "הכתבה של אופיר הלפרין, מתוך מהדורת כאן חדשות 03.08.26",
# ובתוכניות דיגיטל — "פרק חדש של "בשכונה שלנו" עם רועי קייס, בשיתוף כאן חדשות בדיגיטל"
YT_REPORT = re.compile(r'(?:ה|ב)?(?:כתבה|כתבות|כתבתו|כתבתה|תחקיר|דיווח|תחזית)\s+של\s+(.+?)(?=\s*,|\s+מתוך|\s+ב?מהדורת|\s*\.|\s*\n|$)')
# "עם <שם>" רק לפני בשיתוף/בעריכת/במהדורת/מתוך: "הריאיון עם טלי מורנו במהדורת" (המראיינת),
# לא "הריאיון הראשון של נועם בתן" (המרואיין)
YT_HOST = re.compile(r'(?:ה?ריאיון|פרק[^,\n]{0,40})\s+עם\s+([%s][^,\n]{3,30}?),?\s+(?:בשיתוף|בעריכת|במהדורת|מתוך)' % HEB)


def yt_credits(description):
    t = BIDI.sub(' ', description or '')
    found = set()
    for m in list(YT_REPORT.finditer(t)) + list(YT_HOST.finditer(t)):
        found |= set(_names(m.group(1)))
    return found | credits(t)   # גם @handle ו"(שם)" בסוף, כמו בשאר הרשתות
