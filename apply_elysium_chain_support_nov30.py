#!/usr/bin/env python3
"""ELYSIUM_CHAIN_SUPPORT_NOV30: add Elysium to the chain whitelist.

Same root cause as HYPE (proven 2026-11-30): a token on a new chain is
never tracked because the dropbot's _parse_dex_pairs filters DexScreener
pairs by SUPPORTED_CHAINS. Elysium must be whitelisted or its calls are
dropped before any emoji is ever shown. Emoji patches alone do not fix
tracking.

DexScreener chainId for Elysium is "elysium" (verified 2026-11-30 via the
$PYR pair: chainId monad, CA 0x72f7A5b01DB645e7F631CAe40398c494464A0Bc2,
MC ~$2,769, DEX uniswap).

Adds to each given file:
  SUPPORTED_CHAINS: "elysium": "ELYSIUM"
  CHAIN_TO_DEXPATH: "ELYSIUM": "elysium"
Files that carry these dicts (all five are needed for full Elysium support):
  core.py (main bot, shared by all its pieces), dropbot.py, monbot.py,
  dipbot.py, xalertbot.py.
Usage: python3 apply_monad_chain_support_nov30.py <file> [file ...]
Method: dict-insertion by NAME (robust to value/comment changes). All edits
computed in memory first; if ANY file fails, NOTHING is written. Backups
per file. Idempotent. GitHub code (wizu / droppedcall / monbot / dipbot /
xalert repos).
"""
import re
import sys

MARKER = "ELYSIUM_CHAIN_SUPPORT_NOV30"
EDITS = [
    ("SUPPORTED_CHAINS", "elysium", '"ELYSIUM"'),
    ("CHAIN_TO_DEXPATH", "ELYSIUM", '"elysium"'),
]


def _find_dict_span(lines, name):
    pat = re.compile(r"^\s*" + re.escape(name) + r"\s*=\s*\{")
    for i, l in enumerate(lines):
        if pat.search(l):
            depth = 0
            for j in range(i, len(lines)):
                depth += lines[j].count("{") - lines[j].count("}")
                if depth == 0 and j > i:
                    return i, j
            return None
    return None


def _insert_into_dict(lines, name, key, value_repr):
    span = _find_dict_span(lines, name)
    if span is None:
        return None
    oi, ci = span
    body = "".join(lines[oi:ci + 1])
    if '"%s"' % key in body:
        return lines
    close_line = lines[ci]
    stripped = close_line.strip()
    if stripped == "}" or stripped.startswith("}"):
        ref = lines[ci - 1] if ci > oi else lines[oi]
    else:
        ref = close_line
    indent = ref[:len(ref) - len(ref.lstrip())] or "    "
    entry = '%s"%s": %s,\n' % (indent, key, value_repr)
    return lines[:ci] + [entry] + lines[ci:]


def main():
    files = sys.argv[1:]
    if not files:
        print("Usage: python3 %s <file> [file ...]" % sys.argv[0])
        return 2
    new_texts = {}
    for path in files:
        with open(path, encoding="utf-8") as f:
            text = f.read()
        if MARKER in text:
            new_texts[path] = text
            print("SKIP %s (already applied)" % path)
            continue
        lines = text.splitlines(keepends=True)
        done = []
        for name, key, val in EDITS:
            new = _insert_into_dict(lines, name, key, val)
            if new is None:
                print("E-FAILED: %s in %s NOT FOUND (nothing written)" % (name, path))
                return 1
            if new is not lines:
                lines = new
            done.append(name)
        new_texts[path] = "".join(lines) + "\n# %s applied\n" % MARKER
        print("E1 OK %s: %s" % (path, done))
    for path, new_text in new_texts.items():
        with open(path, encoding="utf-8") as f:
            old = f.read()
        if MARKER not in old:
            with open(path + ".bak_" + MARKER, "w", encoding="utf-8") as f:
                f.write(old)
            print("Backup: %s.bak_%s" % (path, MARKER))
            with open(path, "w", encoding="utf-8") as f:
                f.write(new_text)
    print("DONE %s" % MARKER)
    return 0


if __name__ == "__main__":
    sys.exit(main())
