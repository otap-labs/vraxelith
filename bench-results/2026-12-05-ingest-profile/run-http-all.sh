#!/bin/bash
# Part 2 schedule: two blocks; in each, 50 records then 500 records per
# request, each in the order A B B A (8 runs per size in total).
set -u
D=$(cd "$(dirname "$0")" && pwd)
for blk in 1 2; do
  for size in 50 500; do
    n=0
    for arm in A B B A; do
      n=$((n + 1))
      "$D/run-http.sh" "$size" "$arm" "s$size-b$blk-$n$arm"
    done
  done
done
