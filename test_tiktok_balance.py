"""Locks the TikTok collector's balance alerts — the hole that ate 25-30.11.2026.

TikHub answers an empty balance with HTTP 402 and {'detail': {'code': 402}}.
The old collector printed the error, wrote nothing and exited 0, so the step
in daily_update.yml stayed green and no alert went out. The only signal was the
nightly health check saying "the collector did not run today", with no cause,
for five days running.

The rules now:
  - a 402 anywhere (secUid or any page) -> stop=no_balance, a Telegram message
    that says the balance ran out, and exit 1;
  - any other failed collection -> exit 1, so "Notify on failures" fires;
  - a successful run with balance under the threshold -> a low-balance warning,
    exit 0.

    python test_tiktok_balance.py
"""

import os
import sys
from unittest import mock

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
# הקולקטור מדפיס אמוג'ים; קונסולת Windows ברירת-מחדל היא cp1255 ונופלת עליהם
sys.stdout.reconfigure(encoding='utf-8', errors='replace')
os.environ.setdefault('TIKHUB_TOKEN', 'test')
import pandas as pd  # noqa: E402
import tiktok_collector as tc  # noqa: E402

PASS = FAIL = 0


def check(name, got, want):
    global PASS, FAIL
    if got == want:
        PASS += 1
        print(f"  ok   {name}")
    else:
        FAIL += 1
        print(f"  FAIL {name}: got {got!r}, want {want!r}")


# The exact body TikHub returned on 30.11.2026 (request_id trimmed)
REAL_402 = {'detail': {'code': 402, 'request_id': 'x',
                       'message': 'Insufficient balance, this endpoint requires payment '
                                  'and does not accept free credit'}}

print("is_out_of_balance")
check("real 402 body", tc.is_out_of_balance(REAL_402), True)
check("code as string", tc.is_out_of_balance({'detail': {'code': '402'}}), True)
check("other error", tc.is_out_of_balance({'detail': {'code': 400}}), False)
check("normal page", tc.is_out_of_balance({'data': {'aweme_list': []}}), False)
check("not a dict", tc.is_out_of_balance(None), False)

print("parse_balance")
check("top-level user_data", tc.parse_balance({'user_data': {'balance': 4.37}}), 4.37)
check("nested under data", tc.parse_balance({'data': {'user_data': {'balance': '0.5'}}}), 0.5)
check("zero is a balance, not missing", tc.parse_balance({'user_data': {'balance': 0}}), 0.0)
check("unknown shape", tc.parse_balance({'foo': 1}), None)

print("balance_alert")
msg = tc.balance_alert(0.0, out_of_balance=True, threshold=1.0)
check("out of balance says so", msg is not None and 'נגמרה היתרה' in msg, True)
msg = tc.balance_alert(None, out_of_balance=True, threshold=1.0)
check("out of balance even if balance unreadable", msg is not None and 'נגמרה היתרה' in msg, True)
msg = tc.balance_alert(0.73, out_of_balance=False, threshold=1.0)
check("low balance warns", msg is not None and 'נמוכה' in msg and '$0.73' in msg, True)
check("healthy balance is silent", tc.balance_alert(4.2, out_of_balance=False, threshold=1.0), None)
check("unreadable balance on a good run is silent",
      tc.balance_alert(None, out_of_balance=False, threshold=1.0), None)

print("get_videos stops on 402 mid-pagination (the 25.11 run)")
page1 = {'data': {'aweme_list': [{'aweme_id': '1', 'create_time': 2_000_000_000}],
                  'has_more': True, 'max_cursor': 5}}
with mock.patch.object(tc, 'http_get_json', side_effect=[page1, REAL_402]):
    from datetime import datetime
    import pytz
    vids, stop = tc.get_videos('sec', datetime(2020, 1, 1, tzinfo=pytz.utc), max_pages=5)
check("keeps the page it got", len(vids), 1)
check("stop reason", stop, 'no_balance')

print("get_sec_uid raises OutOfBalance on 402 (26-30.11)")
with mock.patch.object(tc, 'http_get_json', return_value=REAL_402):
    try:
        tc.get_sec_uid('kan_news')
        check("raised", False, True)
    except tc.OutOfBalance:
        check("raised", True, True)


def run_main(df, stop, balance):
    """Runs main() with the network mocked; returns (exit_code, alerts_sent)."""
    sent = []
    with mock.patch.object(tc, 'fetch_tiktok_data', return_value=(df, stop)), \
         mock.patch.object(tc, 'save_to_sheets'), \
         mock.patch.object(tc, 'get_balance', return_value=balance), \
         mock.patch.object(tc, 'send_telegram_alert', side_effect=lambda m: sent.append(m)), \
         mock.patch.object(tc, 'LOW_BALANCE_USD', 1.0):
        try:
            tc.main()
            code = 0
        except SystemExit as e:
            code = e.code
    return code, sent


rows = pd.DataFrame([{'video_id': '1', 'views': 10}])

print("main: exit codes and alerts")
code, sent = run_main(pd.DataFrame(), 'no_balance', 0.0)
check("no balance -> exit 1", code, 1)
check("no balance -> one 'ran out' alert", [('נגמרה היתרה' in m) for m in sent], [True])

code, sent = run_main(rows, 'no_balance', 0.0)
check("partial then 402 -> still exit 1", code, 1)

code, sent = run_main(pd.DataFrame(), 'error', 4.0)
check("other failure -> exit 1", code, 1)
check("other failure, healthy balance -> no balance alert", sent, [])

code, sent = run_main(rows, 'cutoff', 0.6)
check("good run, low balance -> exit 0", code, 0)
check("good run, low balance -> one warning", [('נמוכה' in m) for m in sent], [True])

code, sent = run_main(rows, 'cutoff', 4.0)
check("good run, healthy balance -> exit 0", code, 0)
check("good run, healthy balance -> silent", sent, [])

print(f"\n{PASS} passed, {FAIL} failed")
sys.exit(1 if FAIL else 0)
