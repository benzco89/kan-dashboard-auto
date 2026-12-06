#!/usr/bin/env python3
"""מוריד את תמונות הפוסטים ש-wrapped.html מציג אל `mocks/img/`. התמונות לא נכנסות לגיט.

הרשימה היא `images.json`, ש-`make_data.py` כותב לפי מה שהדף מציג בפועל.

    python analysis/wrapped_2026/mocks/fetch_images.py            # יוטיוב + טיקטוק, וכותב wanted.json
    python analysis/wrapped_2026/mocks/fetch_images.py --meta     # + פייסבוק ואינסטגרם דרך GitHub Actions
    python analysis/wrapped_2026/mocks/fetch_images.py --from-dir <artifact dir>   # ריצה שכבר הורדה

* יוטיוב: התמונה הציבורית של הסרטון (maxresdefault, ואם אין — hqdefault).
* טיקטוק: oEmbed הציבורי והחינמי (`thumbnail_url`). בלי TikHub ובלי שום ספק בתשלום.
  **נכון ל-6.12.2026 ה-oEmbed כבר לא מחזיר `thumbnail_url`** (רק iframe של הנגן), ולכן
  סיפור שהוביל בטיקטוק מוצג בתמונה של אותו סרטון בפייסבוק/אינסטגרם/יוטיוב, ואם אין —
  במסגרת המעוצבת. הניסיון נשאר כאן למקרה שזה יחזור.
* פייסבוק ואינסטגרם: צריך את הטוקן של הפייפליין, שחי רק ב-GitHub Actions. `--meta` מריץ את
  `fetch_post_thumbs.yml` (קריאה בלבד) על `wanted.json` — **שצריך להיות מקומט ודחוף לענף** —
  מחכה לו ומוריד את התוצאה. באינסטגרם `thumbnail_url` קיים רק לרילס; לתמונות זה `media_url`.

בסוף נכתב `img/available.js` עם המפתחות שקיימים, כדי שהדף יבקש רק תמונות שיש,
ויציג מסגרת מעוצבת במקום כל תמונה חסרה.
"""
import argparse
import glob
import json
import os
import shutil
import subprocess
import sys
import tempfile
import time

import requests

HERE = os.path.dirname(os.path.abspath(__file__))
IMG = os.path.join(HERE, 'img')
WANTED_REL = 'analysis/wrapped_2026/mocks/wanted.json'
UA = {'User-Agent': 'Mozilla/5.0 (wrapped-2026 thumbnail fetch)'}

if hasattr(sys.stdout, 'reconfigure'):
    sys.stdout.reconfigure(encoding='utf-8', errors='replace')


def save(key, content):
    with open(os.path.join(IMG, key + '.jpg'), 'wb') as f:
        f.write(content)


def youtube(e):
    for size in ('maxresdefault', 'hqdefault'):
        r = requests.get('https://i.ytimg.com/vi/%s/%s.jpg' % (e['id'], size), headers=UA, timeout=30)
        if r.status_code == 200 and len(r.content) > 2000:
            save(e['key'], r.content)
            return size
    return None


def tiktok(e):
    j = requests.get('https://www.tiktok.com/oembed', params={'url': e['permalink']}, headers=UA, timeout=30)
    if j.status_code != 200:
        return None
    url = j.json().get('thumbnail_url')
    if not url:
        return None
    r = requests.get(url, headers=UA, timeout=30)
    if r.status_code == 200 and len(r.content) > 2000:
        save(e['key'], r.content)
        return 'oembed'
    return None


def from_dir(d):
    n = 0
    for p in glob.glob(os.path.join(d, '**', '*.jpg'), recursive=True):
        shutil.copyfile(p, os.path.join(IMG, os.path.basename(p)))
        n += 1
    print('copied', n, 'images from', d)


def meta(branch):
    def gh(*a):
        return subprocess.run(['gh', *a], check=True, capture_output=True, text=True).stdout.strip()
    gh('workflow', 'run', 'fetch_post_thumbs.yml', '--ref', branch, '-f', 'wanted=' + WANTED_REL)
    time.sleep(8)
    run = json.loads(gh('run', 'list', '--workflow', 'fetch_post_thumbs.yml', '--branch', branch,
                        '--limit', '1', '--json', 'databaseId'))[0]['databaseId']
    print('run', run, '— waiting')
    subprocess.run(['gh', 'run', 'watch', str(run), '--exit-status'], check=True)
    d = tempfile.mkdtemp(prefix='wrapped_thumbs_')
    gh('run', 'download', str(run), '-n', 'post-thumbs', '-D', d)
    from_dir(d)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument('--meta', action='store_true', help='also Facebook/Instagram via GitHub Actions')
    ap.add_argument('--branch', default='claude/wrapped-2026-findings')
    ap.add_argument('--from-dir', help='copy an already-downloaded post-thumbs artifact')
    args = ap.parse_args()

    os.makedirs(IMG, exist_ok=True)
    entries = json.load(open(os.path.join(HERE, 'images.json'), encoding='utf-8'))
    wanted = [{'key': e['key'], 'platform': e['platform'], 'id': e['id']}
              for e in entries if e['platform'] in ('facebook', 'instagram')]
    with open(os.path.join(HERE, 'wanted.json'), 'w', encoding='utf-8', newline='\n') as f:
        json.dump(wanted, f, ensure_ascii=False, indent=1)
        f.write('\n')

    for e in entries:
        fn = {'youtube': youtube, 'tiktok': tiktok}.get(e['platform'])
        if not fn:
            continue
        try:
            print(e['key'], fn(e) or 'MISSING')
        except requests.RequestException as ex:
            print(e['key'], 'FAILED', str(ex)[:100])

    if args.from_dir:
        from_dir(args.from_dir)
    elif args.meta:
        meta(args.branch)
    else:
        print(len(wanted), 'Facebook/Instagram posts in wanted.json — run again with --meta after pushing it')

    have = sorted(os.path.splitext(os.path.basename(p))[0] for p in glob.glob(os.path.join(IMG, '*.jpg')))
    with open(os.path.join(IMG, 'available.js'), 'w', encoding='utf-8', newline='\n') as f:
        f.write('window.IMG_OK=' + json.dumps({k: 1 for k in have}) + ';\n')
    missing = [e['key'] for e in entries if e['key'] not in have]
    print('have %d of %d; missing: %s' % (len(entries) - len(missing), len(entries), ', '.join(missing) or 'none'))


if __name__ == '__main__':
    main()
