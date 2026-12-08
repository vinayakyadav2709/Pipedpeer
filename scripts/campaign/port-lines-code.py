#!/usr/bin/env python3
"""port-lines-code.py: adds a code_only column to port-lines.csv.

port-lines.sh counts every changed line of a port's diff against its original,
header comments included. code_only applies the same count (unified diff,
lines starting with one + or -) after removing, from both files, comments,
blank lines and the module docstring, so it counts only changed code.
Usage: port-lines-code.py <repo> <port-lines.csv>   # CSV on stdout
"""
import ast, csv, difflib, io, sys, tokenize
def code_lines(path):
    src = open(path).read()
    tree = ast.parse(src)
    drop = set()
    if tree.body and isinstance(tree.body[0], ast.Expr) and isinstance(getattr(tree.body[0], "value", None), ast.Constant) and isinstance(tree.body[0].value.value, str):
        drop |= set(range(tree.body[0].lineno, tree.body[0].end_lineno + 1))
    toks = []
    for tok in tokenize.generate_tokens(io.StringIO(src).readline):
        if tok.type != tokenize.COMMENT:
            toks.append(tok)
    text = tokenize.untokenize(toks)
    lines = text.splitlines()
    return [l.rstrip() for i, l in enumerate(lines, 1) if i not in drop and l.strip()]
repo = sys.argv[1]
rows = list(csv.DictReader(open(sys.argv[2])))
print("port,original,changed_lines,code_only")
for r in rows:
    if not r["original"] or not r["port"].endswith(".py"):
        print("%s,%s,%s," % (r["port"], r["original"], r["changed_lines"])); continue
    a = code_lines(repo + "/" + r["original"]); b = code_lines(repo + "/docs/benchmarks/workloads/" + r["port"])
    n = sum(1 for l in difflib.unified_diff(a, b, lineterm="", n=0) if l[:1] in "+-" and l[1:2] not in ("+", "-"))
    print("%s,%s,%s,%d" % (r["port"], r["original"], r["changed_lines"], n))
