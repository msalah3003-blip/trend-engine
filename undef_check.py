#!/usr/bin/env python3
"""Undefined-name check for Python files: every Name load that no scope binds.

Scope-aware the way Python's own name resolution is: a name bound anywhere in a function
body is local to that function for the whole body; a nested function also sees its
enclosing functions' locals; a class body sees its own bindings and nothing inside it sees
them. Builtins and module-level bindings close the search.

Usage: python3 undef_check.py FILE [FILE...]
Exit 0 when clean, 1 when a name is used that nothing binds.
"""
import ast
import builtins
import sys

BUILTINS = set(dir(builtins)) | {"__file__", "__name__", "__doc__", "__spec__", "__loader__",
                                 "__package__", "__builtins__", "__debug__"}
FUNCS = (ast.FunctionDef, ast.AsyncFunctionDef)


def collect(nodes, into):
    """Every name these statements bind, without descending into nested scopes."""
    stack = list(nodes)
    while stack:
        n = stack.pop()
        if isinstance(n, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)):
            into.add(n.name)
            for d in getattr(n, "decorator_list", []) or []:
                stack.append(d)
            for b in getattr(n, "bases", []) or []:
                stack.append(b)
            for k in getattr(n, "keywords", []) or []:
                stack.append(k.value)
            a = getattr(n, "args", None)
            if a is not None:
                for x in list(a.posonlyargs) + list(a.args) + list(a.kwonlyargs):
                    into.add(x.arg)
                if a.vararg:
                    into.add(a.vararg.arg)
                if a.kwarg:
                    into.add(a.kwarg.arg)
                for d in list(a.defaults) + [x for x in a.kw_defaults if x is not None]:
                    stack.append(d)
            continue
        if isinstance(n, ast.Lambda):
            a = n.args
            for x in list(a.posonlyargs) + list(a.args) + list(a.kwonlyargs):
                into.add(x.arg)
            if a.vararg:
                into.add(a.vararg.arg)
            if a.kwarg:
                into.add(a.kwarg.arg)
            continue
        if isinstance(n, (ast.Import, ast.ImportFrom)):
            for al in n.names:
                into.add((al.asname or al.name).split(".")[0])
            continue
        if isinstance(n, ast.Name) and isinstance(n.ctx, (ast.Store, ast.Del)):
            into.add(n.id)
        elif isinstance(n, ast.arg):
            into.add(n.arg)
        elif isinstance(n, ast.ExceptHandler) and n.name:
            into.add(n.name)
        elif isinstance(n, (ast.Global, ast.Nonlocal)):
            into.update(n.names)
        for ch in ast.iter_child_nodes(n):
            stack.append(ch)
    return into


def visit(node, scopes, path, out):
    if isinstance(node, FUNCS):
        for d in node.decorator_list:
            visit(d, scopes, path, out)
        a = node.args
        for d in list(a.defaults) + [x for x in a.kw_defaults if x is not None]:
            visit(d, scopes, path, out)
        inner = scopes + [collect(node.body, set())]
        for stmt in node.body:
            visit(stmt, inner, "%s.%s" % (path, node.name), out)
        return
    if isinstance(node, ast.ClassDef):
        for b in node.bases:
            visit(b, scopes, path, out)
        inner = scopes + [collect(node.body, set())]
        for stmt in node.body:
            visit(stmt, inner, "%s.%s" % (path, node.name), out)
        return
    if isinstance(node, ast.Lambda):
        visit(node.body, scopes + [collect([node], set())], path, out)
        return
    if isinstance(node, ast.Name) and isinstance(node.ctx, ast.Load):
        if not any(node.id in s for s in scopes) and node.id not in BUILTINS:
            out.append((node.lineno, path, node.id))
        return
    for child in ast.iter_child_nodes(node):
        visit(child, scopes, path, out)


def check_file(fn):
    tree = ast.parse(open(fn, encoding="utf-8").read(), fn)
    module = collect(tree.body, set())
    out = []
    for node in tree.body:
        visit(node, [module], "<module>", out)
    return sorted(set(out))


if __name__ == "__main__":
    # 26 Dec, #290 on the board: a gate that reports success after reading nothing is not a clean
    # gate, it is an unmeasured one. Handed no files, this exited 0 and said nothing - the same shape
    # as page_exists reading inst["url"] from a producer that never wrote it. Zero inputs is failure,
    # and the summary says what was read so the number can be checked against what was expected.
    files = [fn for fn in sys.argv[1:] if fn]
    if not files:
        print("undef_check: no files given - nothing was checked, so this is a failure, not a pass")
        sys.exit(2)
    bad = 0
    checked = 0
    for fn in files:
        rows = check_file(fn)
        checked += 1
        print("%s: %d undefined name use(s)" % (fn, len(rows)))
        for ln, path, name in rows:
            print("  line %-6d %-45s %s" % (ln, path, name))
        bad += len(rows)
    print("undef_check: checked %d file(s), %d undefined name use(s)" % (checked, bad))
    sys.exit(1 if bad else 0)
