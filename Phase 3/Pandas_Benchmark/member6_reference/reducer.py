#!/usr/bin/env python3

import sys

current_cause = None
total = 0

for line in sys.stdin:
    line = line.strip()

    if not line:
        continue

    cause, count = line.rsplit("\t", 1)
    count = int(count)

    if cause == current_cause:
        total += count
    else:
        if current_cause is not None:
            print(f"{current_cause}\t{total}")

        current_cause = cause
        total = count

if current_cause is not None:
    print(f"{current_cause}\t{total}")
