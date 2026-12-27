#!/usr/bin/env python3
"""Rewrite the shared `repo-writes` concurrency group in every workflow to one group per workflow+ref.

Only the `group:` line under `concurrency:` changes. Triggers, jobs, steps and cancel-in-progress are
left byte-identical. Dry run by default; --write applies.
"""
import glob, re, sys, os

NEW = "group: ${{ github.workflow }}-${{ github.ref }}"
PATTERNS = (re.compile(r"^(\s*)group:\s*repo-writes\s*$"),
            re.compile(r"^(\s*)group:\s*repo-writes-\$\{\{\s*github\.workflow\s*\}\}\s*$"))

def rewrite(text):
    out, changed = [], False
    for line in text.splitlines(keepends=True):
        for p in PATTERNS:
            m = p.match(line.rstrip("\n"))
            if m:
                out.append("%s%s\n" % (m.group(1), NEW))
                changed = True
                break
        else:
            out.append(line)
    return "".join(out), changed

def main():
    write = "--write" in sys.argv
    root = sys.argv[sys.argv.index("--root") + 1] if "--root" in sys.argv else "."
    files = sorted(glob.glob(os.path.join(root, ".github/workflows/*.yml")) +
                   glob.glob(os.path.join(root, ".github/workflows/*.yaml")))
    touched = []
    for f in files:
        t = open(f, encoding="utf-8").read()
        new, changed = rewrite(t)
        if changed:
            touched.append(f)
            if write:
                open(f, "w", encoding="utf-8").write(new)
    print("workflows scanned: %d" % len(files))
    print("workflows whose group line changes: %d" % len(touched))
    if not write:
        print("dry run - pass --write to apply")
    return 0

if __name__ == "__main__":
    sys.exit(main())
