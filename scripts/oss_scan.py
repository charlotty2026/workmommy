#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""开源前敏感词扫描：对给定目录跑一遍私有的词表，报命中文件与位置。

用法:
    python scripts/oss_scan.py <目录> --terms <词表文件> [--context 3]

词表文件格式（UTF-8，一行一个词，# 开头为注释）:
    词A
    词B
    regex:模式

退出码: 0 = 0 命中；1 = 有命中。
"""
import argparse
import os
import re
import sys

SKIP_DIRS = {"__pycache__", "node_modules", ".git", ".pytest_cache", "dist", "build"}
TEXT_EXT = (".py", ".js", ".html", ".css", ".json", ".ps1", ".vbs", ".md", ".txt",
            ".bat", ".cmd", ".yml", ".yaml", ".toml", ".ini", ".cfg")


def load_terms(path):
    terms = []
    with open(path, encoding="utf-8") as f:
        for ln in f:
            ln = ln.rstrip("\n")
            if not ln.strip() or ln.strip().startswith("#"):
                continue
            if ln.startswith("regex:"):
                terms.append(("re:" + ln[6:], re.compile(ln[6:])))
            else:
                terms.append((ln, re.compile(re.escape(ln))))
    return terms


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("root")
    ap.add_argument("--terms", required=True)
    ap.add_argument("--context", type=int, default=0)
    a = ap.parse_args()

    terms = load_terms(a.terms)
    total = 0
    for dp, dn, fn in os.walk(a.root):
        dn[:] = [d for d in dn if d not in SKIP_DIRS]
        for f in fn:
            if not f.lower().endswith(TEXT_EXT):
                continue
            p = os.path.join(dp, f)
            try:
                txt = open(p, encoding="utf-8", errors="ignore").read()
            except Exception:
                continue
            lines = txt.splitlines()
            for name, rx in terms:
                ms = list(rx.finditer(txt))
                if not ms:
                    continue
                total += len(ms)
                rel = os.path.relpath(p, a.root)
                print(f"[{len(ms):4d}] {rel}  <- {name}")
                if a.context:
                    for i, ln in enumerate(lines, 1):
                        if rx.search(ln):
                            print(f"        {i}: {ln.strip()[:200]}")

    print(f"\nTOTAL hits: {total}")
    sys.exit(1 if total else 0)


if __name__ == "__main__":
    main()
