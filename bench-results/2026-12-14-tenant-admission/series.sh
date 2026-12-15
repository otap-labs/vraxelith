#!/usr/bin/env bash
# Three fresh replicas per arm, alternating which arm leads each pair.
set -euo pipefail
if [[ $# != 5 ]]; then
    echo "usage: bash series.sh CONTROL_SERVER CANDIDATE_SERVER DRIVER SCRATCH OUT" >&2
    exit 2
fi
here=$(cd "$(dirname "$0")" && pwd)
for spec in candidate:1 control:1 control:2 candidate:2 candidate:3 control:3; do
    arm=${spec%:*}; n=${spec#*:}
    binary=$1
    if [[ $arm = candidate ]]; then binary=$2; fi
    for mode in retry load; do
        name=$arm-$n
        if [[ $mode = retry ]]; then name=$arm-retry-$n; fi
        python3 "$here/run.py" --server "$binary" --driver "$3" --scratch "$4" --out "$5" "$name" "$mode"
    done
done
