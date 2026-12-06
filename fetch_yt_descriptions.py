# -*- coding: utf-8 -*-
"""מושך את התיאור (description) של סרטוני יוטיוב לפי רשימת מזהים, לקרדיטים של סיכום השנה.

רץ ב-GitHub Actions (fetch_yt_descriptions.yml) עם YOUTUBE_API_KEY מהסודות.
קלט: CSV עם עמודת video_id. פלט: CSV עם video_id, description.
קריאה בלבד: videos.list, 50 מזהים בקריאה (יחידת מכסה אחת לקריאה). לא נוגע בגיליונות ולא בטלגרם.

python fetch_yt_descriptions.py analysis/wrapped_2026/youtube_2026.csv yt_out/youtube_descriptions.csv
"""
import csv
import os
import sys
import time

import requests

KEY = os.environ["YOUTUBE_API_KEY"]
API = "https://www.googleapis.com/youtube/v3/videos"
src, dst = sys.argv[1], sys.argv[2]

with open(src, encoding="utf-8-sig") as fh:
    ids = [r["video_id"] for r in csv.DictReader(fh) if r.get("video_id")]
ids = list(dict.fromkeys(ids))
print("מזהים:", len(ids), flush=True)

rows, calls = [], 0
for i in range(0, len(ids), 50):
    for attempt in range(3):
        r = requests.get(API, params={"part": "snippet", "id": ",".join(ids[i:i + 50]), "key": KEY}, timeout=60)
        calls += 1
        if r.status_code == 200:
            break
        print("ניסיון", attempt + 1, "נכשל:", r.status_code, r.text[:200], flush=True)
        time.sleep(5)
    r.raise_for_status()
    for v in r.json().get("items", []):
        rows.append({"video_id": v["id"], "description": (v.get("snippet") or {}).get("description", "")})

os.makedirs(os.path.dirname(dst) or ".", exist_ok=True)
with open(dst, "w", encoding="utf-8", newline="") as fh:
    w = csv.DictWriter(fh, fieldnames=["video_id", "description"])
    w.writeheader()
    w.writerows(rows)
missing = len(ids) - len(rows)
print("נשמרו %d תיאורים מתוך %d (%d לא חזרו — נמחקו או הוסתרו), %d קריאות" % (len(rows), len(ids), missing, calls))
