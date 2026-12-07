# -*- coding: utf-8 -*-
"""מוריד תמונות של פוסטים בפייסבוק ובאינסטגרם דרך Graph API, לדוחות.

רץ ב-GitHub Actions (fetch_post_thumbs.yml) כדי להשתמש ב-FACEBOOK_TOKEN במקום להוציא אותו מהסודות.
קלט: קובץ JSON עם רשימת {key, platform, id}; פלט: תיקייה עם <key>.jpg ו-index.json.
קריאה בלבד: לא כותב לגיליונות ולא לטלגרם.

python fetch_post_thumbs.py analysis/elections_2026/thumbs/wanted.json thumbs_out
"""
import json, os, sys, requests

TOKEN = os.environ.get("FACEBOOK_TOKEN", "")
TIKHUB = os.environ.get("TIKHUB_TOKEN", "")
G = "https://graph.facebook.com/v25.0"
TH = "https://api.tikhub.io/api/v1"
# ה-CDN של טיקטוק מחזיר 403 ל-User-Agent של requests
UA = {"User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0 Safari/537.36"}
wanted_path, out_dir = sys.argv[1], sys.argv[2]
os.makedirs(out_dir, exist_ok=True)
wanted = json.load(open(wanted_path, encoding="utf-8"))
index = {}


def tikhub_balance():
    """יתרת TikHub (endpoint חינמי), כדי לראות בלוג כמה עלתה הריצה."""
    try:
        j = requests.get(f"{TH}/tikhub/user/get_user_info", headers={"Authorization": f"Bearer {TIKHUB}"}, timeout=30).json()
        d = j.get("data") or {}
        u = d.get("user_data") or d
        return u.get("balance")
    except Exception as e:
        return f"? ({str(e)[:60]})"


def tiktok_cover(aweme_id):
    """קריאה אחת בתשלום (~$0.001) ל-fetch_one_video; הכריכה מ-origin_cover או cover."""
    j = requests.get(f"{TH}/tiktok/app/v3/fetch_one_video", params={"aweme_id": aweme_id},
                     headers={"Authorization": f"Bearer {TIKHUB}"}, timeout=60).json()
    d = j.get("data") or {}
    aw = d.get("aweme_detail") or (d.get("aweme_details") or [{}])[0] or {}
    v = aw.get("video") or {}
    for k in ("origin_cover", "cover", "dynamic_cover"):
        urls = [u for u in ((v.get(k) or {}).get("url_list") or []) if "heic" not in u]
        # עדיף jpeg; webp גם מוצג בדפדפן גם כשהקובץ נשמר כ-.jpg
        urls = [u for u in urls if "jpeg" in u or ".jpg" in u] or urls
        if urls:
            return urls[0], None
    return None, f"no cover (code {j.get('code')}, {str(j.get('message'))[:80]})"


if any(w["platform"] == "tiktok" for w in wanted):
    print("TikHub balance before:", tikhub_balance())
for w in wanted:
    key, plat, pid = w["key"], w["platform"], w.get("id")
    if not pid:
        print(key, "no id"); continue
    try:
        if plat == "tiktok":
            url, err = tiktok_cover(pid)
            if err:
                print(key, err); continue
            img = requests.get(url, headers=UA, timeout=60); img.raise_for_status()
            fn = os.path.join(out_dir, key + ".jpg")
            open(fn, "wb").write(img.content)
            index[key] = {"file": key + ".jpg", "bytes": len(img.content)}
            print(key, "ok", len(img.content))
            continue
        if plat == "facebook":
            j = requests.get(f"{G}/{pid}", params={"fields": "full_picture", "access_token": TOKEN}, timeout=60).json()
            url = j.get("full_picture")
        else:
            j = requests.get(f"{G}/{pid}", params={"fields": "media_type,media_url,thumbnail_url", "access_token": TOKEN}, timeout=60).json()
            url = j.get("thumbnail_url") or j.get("media_url")
        if "error" in j:
            print(key, "api error:", j["error"].get("message", "")[:100]); continue
        if not url:
            print(key, "no picture field"); continue
        img = requests.get(url, timeout=60); img.raise_for_status()
        fn = os.path.join(out_dir, key + ".jpg")
        open(fn, "wb").write(img.content)
        index[key] = {"file": key + ".jpg", "bytes": len(img.content)}
        print(key, "ok", len(img.content))
    except Exception as e:
        print(key, "fail", str(e)[:120])
json.dump(index, open(os.path.join(out_dir, "index.json"), "w", encoding="utf-8"), ensure_ascii=False, indent=1)
print("saved", len(index), "of", len(wanted))
if any(w["platform"] == "tiktok" for w in wanted):
    print("TikHub balance after:", tikhub_balance())
