#!/usr/bin/env python3
"""Updates the exports of the C API v2 functions in the symbol lists of the native library (duckdb_java.map,
duckdb_java.exp, duckdb_java.def): all the functions of src/duckdb/src/include/duckdb_v2.h are exported, so that they
can be called directly with the Foreign Function and Memory API.

Usage: python3 scripts/update_exports.py
"""
import re

HEADER = 'src/duckdb/src/include/duckdb_v2.h'

header = open(HEADER).read()
functions = sorted(set(re.findall(r'^DUCKDB_C_API\s+[\w ]+?\*?\s*(duckdb_v2_[a-z0-9_]+)\(', header, re.M | re.S)))

for path, fmt in [('duckdb_java.map', '    %s;'), ('duckdb_java.exp', '_%s'), ('duckdb_java.def', '%s')]:
    lines = open(path).read().split('\n')
    pattern = re.compile(r'^\s*_?duckdb_v2_\w+;?$')
    idx = [i for i, line in enumerate(lines) if pattern.match(line)]
    assert idx and idx == list(range(idx[0], idx[-1] + 1)), path
    lines[idx[0]:idx[-1] + 1] = [fmt % name for name in functions]
    open(path, 'w').write('\n'.join(lines))
    print(path, len(functions), 'functions')
