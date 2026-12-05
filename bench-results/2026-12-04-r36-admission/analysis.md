Runs: base-1, base-2, base-3, base-4, base-5 (5 fresh processes)

## Outcomes

| Case | Room bytes | Valid / invalid records | Accepted batch bytes | Result | Client sees | WAL record | Reopen: records replayed, rows (expected) | Same in all runs |
|---|---|---|---|---|---|---|---|---|
| A fits exactly | 3636349 | 8500 / 0 | 3636349 | ok: accepted 8500, rejected 0 | 200 / OK | yes | 5, 42500 (42500) | yes |
| B exceeds by 1 byte | 3636348 | 8500 / 0 | 3636349 | ResourceExhausted (retryable) | 503 + Retry-After: 1 / UNAVAILABLE | no | 4, 34000 (34000) | yes |
| C small request, room of B | 3636348 | 1 / 0 | 5702 | ok: accepted 1, rejected 0 | 200 / OK | yes | 5, 34001 (34001) | yes |
| C' small request fits exactly | 5702 | 1 / 0 | 5702 | ok: accepted 1, rejected 0 | 200 / OK | yes | 5, 34001 (34001) | yes |
| D1 partially valid, accepted rows fit | 367832 | 850 / 7650 | 367832 | ok: accepted 850, rejected 7650 ("log record trace_id has invalid length 3...") | 200 / OK with partial_success | yes | 5, 34850 (34850) | yes |
| D2 partially valid, accepted rows exceed by 1 byte | 367831 | 850 / 7650 | 367832 | ResourceExhausted (retryable) | 503 + Retry-After: 1 / UNAVAILABLE | no | 4, 34000 (34000) | yes |
| E all invalid, room 0 | 0 | 0 / 8500 | 5260 | ok: accepted 0, rejected 8500 ("log record trace_id has invalid length 3...") | 200 / OK with partial_success | no | 4, 34000 (34000) | yes |
| H headroom | 1 GiB limit | - / - | - | ok: accepted 8500, rejected 0 | 200 / OK | yes | - | yes |

Partially valid request (D1/D2): accepted rows charge 367,832 bytes; the same request with every record valid would charge 3,637,714 bytes.

Filler: 4 col8k logs requests, 14,543,384 bytes, 34,000 rows (checked against `memtable_bytes` in every pressured engine).

## Thread CPU per request, us: median of per-process medians (min-max across processes)

| Shape | Signal | Rows | Wire / gzip bytes | Charged batch bytes | gunzip | prost decode | convert | ingest, refused | ingest, accepted (headroom) | accepted wall (incl. WAL sync) |
|---|---|---|---|---|---|---|---|---|---|---|
| gen500 | logs | 500 | 88,552 / 23,394 | 219,019 | 99 (99-100) | 283 (278-441) | 203 (201-342) | 296 (294-300) | 703 (648-788) | 3,322 (3,069-6,482) |
| gen500 | spans | 496 | 68,476 / 19,268 | 224,879 | 79 (79-80) | 285 (283-308) | 254 (253-258) | 355 (354-371) | 820 (777-844) | 3,387 (3,298-6,555) |
| gen500 | metrics | 500 | 47,909 / 4,343 | 234,854 | 30 (30-30) | 151 (149-255) | 284 (283-291) | 351 (345-354) | 775 (733-790) | 3,295 (3,013-3,784) |
| col8k | logs | 8,500 | 1,505,028 / 389,419 | 3,639,220 | 1,736 (1,701-1,795) | 4,974 (4,881-5,022) | 3,497 (3,425-3,763) | 5,076 (5,052-5,170) | 13,044 (12,414-19,038) | 19,457 (18,691-26,553) |
| col8k | spans | 8,432 | 1,147,185 / 416,263 | 3,674,731 | 1,699 (1,666-2,151) | 4,629 (4,590-9,607) | 4,604 (4,328-9,319) | 6,168 (5,675-9,853) | 10,866 (10,415-12,167) | 15,528 (15,376-18,180) |
| col8k | metrics | 8,500 | 808,500 / 51,647 | 3,828,954 | 333 (326-341) | 2,446 (2,416-2,491) | 4,809 (4,651-5,574) | 5,609 (5,428-5,913) | 10,102 (9,536-10,298) | 14,254 (13,725-15,041) |

Every refused iteration returned `ResourceExhausted` and wrote no WAL record (refused WAL records across all runs: 0).

## Share of a refused request's server CPU (transport decoding + `Engine::ingest`)

Per process: convert / (gunzip + prost decode + ingest refused). `ingest refused` includes the conversion, the batch size, the check and dropping the request and batch.

| Shape | Signal | Refused total us | Conversion share | Non-conversion part of ingest refused us |
|---|---|---|---|---|
| gen500 | logs | 678 (671-837) | 30% (29%-41%) | 92 (-46-99) |
| gen500 | spans | 719 (718-744) | 35% (34%-35%) | 102 (100-112) |
| gen500 | metrics | 532 (527-634) | 53% (45%-54%) | 64 (62-68) |
| col8k | logs | 11,795 (11,745-11,833) | 30% (29%-32%) | 1,555 (1,330-1,745) |
| col8k | spans | 12,498 (11,935-21,610) | 37% (35%-43%) | 1,343 (534-1,875) |
| col8k | metrics | 8,358 (8,217-8,684) | 58% (56%-64%) | 788 (339-930) |

## Lower bounds on the charged bytes knowable before building the batch

(1) fixed-width top-level columns x accepted rows: needs the accepted row count (a validation pass). (2) adds the value bytes of top-level string/binary columns: needs a pass over the accepted records' string fields. Attribute maps and nested lists are not counted. An exact early refusal may only refuse when the free room is below the bound, so the fraction is the most of a request's size it can decide on.

| Shape | Signal | Charged bytes | (1) fixed width | (2) + top-level strings |
|---|---|---|---|---|
| gen500 | logs | 219,019 | 18,500 (8.4%) | 72,581 (33.1%) |
| gen500 | spans | 224,879 | 27,776 (12.4%) | 74,029 (32.9%) |
| gen500 | metrics | 234,854 | 58,000 (24.7%) | 81,800 (34.8%) |
| col8k | logs | 3,639,220 | 314,500 (8.6%) | 1,231,758 (33.8%) |
| col8k | spans | 3,674,731 | 472,192 (12.8%) | 1,258,907 (34.3%) |
| col8k | metrics | 3,828,954 | 986,000 (25.8%) | 1,390,600 (36.3%) |

## Criteria

- col8k logs: conversion share 30%; conversion per refused batch 3.50 ms; at the modeled 2 refusals/s the avoidable conversion CPU is 0.0070 core; 0.25 core is reached at 71 refusals/s.
- col8k spans: conversion share 37%; conversion per refused batch 4.60 ms; at the modeled 2 refusals/s the avoidable conversion CPU is 0.0092 core; 0.25 core is reached at 54 refusals/s.
- col8k metrics: conversion share 58%; conversion per refused batch 4.81 ms; at the modeled 2 refusals/s the avoidable conversion CPU is 0.0096 core; 0.25 core is reached at 52 refusals/s.
- gen500 stress bound (50/30/20 mix): 235 us of conversion per refused request; 9 cores of conversion alone would need 38,350 refusals/s.
