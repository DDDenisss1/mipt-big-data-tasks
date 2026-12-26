#!/usr/bin/env python
# -*- coding: utf-8 -*-

import sys
from heapq import nsmallest

def read_results():

    for line in sys.stdin:
        line = line.strip()
        if not line:
            continue

        try:
            word, count = line.split('\t')
            yield word, int(count)
        except (ValueError, IndexError):
            continue


results = nsmallest(10, read_results(), key=lambda x: (-x[1], x[0]))

for word, count in results[:10]:
    print("{}\t{}".format(word, count))
