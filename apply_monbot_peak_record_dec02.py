#!/usr/bin/env python3
"""MONBOT_PEAK_RECORD_DEC02 (final fix for missed X alerts):

Root cause (christophersgamble 1000x, Dec 2): monbot recorded peak 994x but
created NO milestones. The GUARD in the milestone loop skipped every level
because the LIVE ratio had already dumped to 0.17x by the check tick
(`if ratio < ms: continue`). The milestone was lost entirely: no record,
no points, no alert. The user forbids stale (post-dump) ALERTS, but a
milestone that was really reached must not vanish from the record.

Fix: when the peak crossed a level but live has dumped below it, queue the
milestone as record_only=True instead of skipping it. record_only is sealed
(points/record preserved) and xalertbot never posts it
(_xalert_send_posted returns early for record_only; the post-time live
guard still protects real alerts). A live level still queues normally.

Also extends the HOT window 180s -> 900s in /opt/monbot/.env (separate step,
same deploy) so new calls are checked every tick for 15 min, not 3.
"""
import sys

PATH = "/opt/monbot/monbot.py"
MARKER = "MONBOT_PEAK_RECORD_DEC02"

OLD = """        # GUARD RULE: queue a level ONLY if the LIVE ratio this tick is at
        # or above it. Peak above + live below = do not queue this tick.
        # A token that dumped back below the level never fires a stale alert.
        for ms in pending:
            if ratio < ms:
                logger.info(
                    f"monbot: GUARD hold {ms}X {call.get('symbol', '?')} "
                    f"@{call.get('channel', '?')} peak={peak_ratio:.2f} live={ratio:.2f}")
                continue"""

NEW = """        # MONBOT_PEAK_RECORD_DEC02: a level the PEAK crossed must not vanish
        # from the record just because live dumped before this tick. Queue it
        # as record_only (sealed for points/record, xalertbot never posts a
        # record_only entry) instead of skipping it. A live level still
        # queues normally and posts. The post-time live guard in xalertbot
        # remains the only gate for actual alerts, so no stale alert fires.
        for ms in pending:
            _rec_only = bool(record_only)
            if ratio < ms:
                logger.info(
                    f"monbot: PEAK-RECORD {ms}X {call.get('symbol', '?')} "
                    f"@{call.get('channel', '?')} peak={peak_ratio:.2f} live={ratio:.2f} (record_only)")
                _rec_only = True"""

def main():
    with open(PATH, encoding="utf-8") as f:
        src = f.read()
    if MARKER in src:
        print("already applied")
        return 0
    if OLD not in src:
        print("ANCHOR NOT FOUND")
        return 1
    src = src.replace(OLD, NEW, 1)
    # _queue_entry call below uses record_only=record_only; switch it to the
    # per-level flag so a dumped level is recorded but a live one posts.
    old_call = "                         ms_mc_fmt, record_only=record_only)"
    new_call = "                         ms_mc_fmt, record_only=_rec_only)"
    if old_call not in src:
        print("QUEUE-CALL ANCHOR NOT FOUND")
        return 1
    src = src.replace(old_call, new_call, 1)
    with open(PATH + ".bak_PEAK_RECORD_DEC02", "w", encoding="utf-8") as f:
        f.write(open(PATH, encoding="utf-8").read())
    with open(PATH, "w", encoding="utf-8") as f:
        f.write(src)
    print("patched OK")
    return 0

if __name__ == "__main__":
    sys.exit(main())
