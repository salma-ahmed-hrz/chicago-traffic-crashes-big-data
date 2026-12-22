#!/usr/bin/env python3

import sys

for line in sys.stdin:
    cause = line.strip()

    if not cause:
        continue

    if cause == "primary_contributory_cause":
        continue

    print(f"{cause}\t1")

