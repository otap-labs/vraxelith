## base-1

| Phase | Tenant | Offered req | 200 | 503 | Other | Refused % | Ack p99 (max of per-second p99) ms | Light q ok / other | Heavy q ok / other, max ms |
|---|---|---|---|---|---|---|---|---|---|
| warm | noisy | 1,741 | 1,740 | 0 | 0 | 0.0% | 17 | 57 / 0 | 15 / 0, 56 |
| warm | steady | 291 | 290 | 0 | 0 | 0.0% | 15 | 58 / 0 | 6 / 0, 334 |
| burst | noisy | 53,484 | 48,801 | 4,673 | 0 | 8.7% | 255 | 134 / 0 | 35 / 0, 1113 |
| burst | steady | 900 | 822 | 79 | 0 | 8.8% | 214 | 168 / 0 | 17 / 0, 609 |
| recover | noisy | 3,219 | 3,094 | 135 | 0 | 4.2% | 111 | 67 / 0 | 18 / 0, 899 |
| recover | steady | 450 | 448 | 2 | 0 | 0.4% | 86 | 84 / 0 | 8 / 0, 404 |
| idle | noisy | 56 | 57 | 0 | 0 | 0.0% | 12 | 24 / 0 | 6 / 0, 957 |
| idle | steady | 9 | 9 | 0 | 0 | 0.0% | 9 | 30 / 0 | 3 / 0, 891 |

Steady refused in 33 one-second windows (81 requests). In those windows steady held 10-73 MiB of accounted memtable (limit 1024 MiB, half = 512 MiB); noisy held 900-1012 MiB; total 964-1024 MiB.

Peak samples: max RSS at t=123.5 s (recover), max live heap at t=112.8 s (burst). MiB.

| Counter | at max RSS | at max live heap | burst mean | burst max |
|---|---|---|---|---|
| RSS | 5,849 | 5,112 | 3,299 | 5,603 |
| RSS anon | 5,773 | 5,035 | 3,222 | 5,526 |
| RSS file | 77 | 77 | 77 | 77 |
| live heap | 1,198 | 2,396 | 1,210 | 2,396 |
| malloc in use | 1,165 | 2,391 | 1,248 | 2,430 |
| malloc free in arenas | 9,671 | 7,740 | 5,704 | 9,039 |
| malloc mmapped | 50 | 92 | 19 | 155 |
| memtable (accounted) | 639 | 1,024 | 693 | 1,024 |
|   noisy | 591 | 994 | 656 | 1,013 |
|   steady | 48 | 30 | 36 | 74 |
| snapshot-retained | 64 | 0 | 7 | 64 |
| WAL in flight | 0 | 0 | 0 | 11 |
| ingest bodies in flight | 0 | 0 | 1 | 11 |
| query pool reserved | 1 | 140 | 9 | 140 |
| maintenance reserved | 790 | 1,030 | 589 | 1,052 |
| unattributed live (excl. reservations) | 494 | 1,232 | 501 | 1,232 |
| unattributed live (minus reservations too) | -296 | 202 | -88 | 202 |
| RSS - live heap | 4,651 | 2,716 | 2,089 | 4,149 |

Snapshot-retained: max 64 MiB; 38 of 670 samples non-zero; longest continuous stretch 0.50 s (250 ms samples).

## base-2

| Phase | Tenant | Offered req | 200 | 503 | Other | Refused % | Ack p99 (max of per-second p99) ms | Light q ok / other | Heavy q ok / other, max ms |
|---|---|---|---|---|---|---|---|---|---|
| warm | noisy | 1,741 | 1,740 | 0 | 0 | 0.0% | 27 | 57 / 0 | 15 / 0, 38 |
| warm | steady | 291 | 290 | 0 | 0 | 0.0% | 21 | 58 / 0 | 6 / 0, 332 |
| burst | noisy | 53,481 | 49,697 | 3,773 | 0 | 7.1% | 341 | 134 / 0 | 35 / 0, 1208 |
| burst | steady | 900 | 838 | 63 | 0 | 7.0% | 326 | 169 / 0 | 17 / 0, 663 |
| recover | noisy | 3,221 | 3,036 | 197 | 0 | 6.1% | 197 | 66 / 0 | 17 / 0, 1234 |
| recover | steady | 450 | 447 | 3 | 0 | 0.7% | 165 | 85 / 0 | 8 / 0, 478 |
| idle | noisy | 57 | 57 | 0 | 0 | 0.0% | 19 | 24 / 0 | 6 / 0, 683 |
| idle | steady | 9 | 9 | 0 | 0 | 0.0% | 10 | 31 / 0 | 3 / 0, 287 |

Steady refused in 30 one-second windows (66 requests). In those windows steady held 15-78 MiB of accounted memtable (limit 1024 MiB, half = 512 MiB); noisy held 888-1006 MiB; total 960-1024 MiB.

Peak samples: max RSS at t=123.1 s (recover), max live heap at t=119.6 s (burst). MiB.

| Counter | at max RSS | at max live heap | burst mean | burst max |
|---|---|---|---|---|
| RSS | 5,533 | 4,627 | 3,155 | 5,362 |
| RSS anon | 5,456 | 4,551 | 3,078 | 5,286 |
| RSS file | 76 | 76 | 76 | 76 |
| live heap | 1,406 | 2,406 | 1,172 | 2,406 |
| malloc in use | 1,758 | 2,503 | 1,211 | 2,610 |
| malloc free in arenas | 8,608 | 7,444 | 5,384 | 8,392 |
| malloc mmapped | 16 | 16 | 22 | 155 |
| memtable (accounted) | 683 | 1,024 | 637 | 1,024 |
|   noisy | 633 | 981 | 599 | 1,009 |
|   steady | 50 | 43 | 37 | 78 |
| snapshot-retained | 0 | 64 | 8 | 128 |
| WAL in flight | 0 | 0 | 0 | 14 |
| ingest bodies in flight | 0 | 0 | 1 | 15 |
| query pool reserved | 0 | 12 | 9 | 137 |
| maintenance reserved | 859 | 1,142 | 597 | 1,142 |
| unattributed live (excl. reservations) | 723 | 1,306 | 517 | 1,306 |
| unattributed live (minus reservations too) | -136 | 164 | -79 | 357 |
| RSS - live heap | 4,127 | 2,221 | 1,983 | 3,632 |

Snapshot-retained: max 128 MiB; 43 of 680 samples non-zero; longest continuous stretch 1.00 s (250 ms samples).

## base-3

| Phase | Tenant | Offered req | 200 | 503 | Other | Refused % | Ack p99 (max of per-second p99) ms | Light q ok / other | Heavy q ok / other, max ms |
|---|---|---|---|---|---|---|---|---|---|
| warm | noisy | 1,741 | 1,740 | 0 | 0 | 0.0% | 21 | 57 / 0 | 15 / 0, 56 |
| warm | steady | 291 | 290 | 0 | 0 | 0.0% | 18 | 58 / 0 | 6 / 0, 328 |
| burst | noisy | 53,488 | 49,175 | 4,311 | 0 | 8.1% | 296 | 134 / 0 | 35 / 0, 1096 |
| burst | steady | 900 | 828 | 73 | 0 | 8.1% | 249 | 167 / 0 | 17 / 0, 549 |
| recover | noisy | 3,216 | 3,125 | 93 | 0 | 2.9% | 147 | 65 / 0 | 17 / 0, 1161 |
| recover | steady | 450 | 448 | 2 | 0 | 0.4% | 127 | 85 / 0 | 8 / 0, 479 |
| idle | noisy | 55 | 56 | 0 | 0 | 0.0% | 23 | 25 / 0 | 6 / 0, 646 |
| idle | steady | 9 | 9 | 0 | 0 | 0.0% | 34 | 31 / 0 | 3 / 0, 316 |

Steady refused in 30 one-second windows (75 requests). In those windows steady held 13-76 MiB of accounted memtable (limit 1024 MiB, half = 512 MiB); noisy held 901-1009 MiB; total 961-1024 MiB.

Peak samples: max RSS at t=122.0 s (recover), max live heap at t=119.2 s (burst). MiB.

| Counter | at max RSS | at max live heap | burst mean | burst max |
|---|---|---|---|---|
| RSS | 5,741 | 5,130 | 3,237 | 5,487 |
| RSS anon | 5,664 | 5,053 | 3,160 | 5,410 |
| RSS file | 77 | 77 | 77 | 77 |
| live heap | 1,513 | 2,412 | 1,182 | 2,412 |
| malloc in use | 1,524 | 2,511 | 1,216 | 2,511 |
| malloc free in arenas | 8,882 | 7,644 | 5,512 | 8,060 |
| malloc mmapped | 16 | 16 | 20 | 124 |
| memtable (accounted) | 830 | 1,024 | 647 | 1,024 |
|   noisy | 783 | 983 | 610 | 1,010 |
|   steady | 46 | 41 | 37 | 77 |
| snapshot-retained | 0 | 0 | 8 | 128 |
| WAL in flight | 0 | 0 | 1 | 10 |
| ingest bodies in flight | 0 | 0 | 1 | 10 |
| query pool reserved | 1 | 93 | 10 | 130 |
| maintenance reserved | 824 | 1,103 | 605 | 1,120 |
| unattributed live (excl. reservations) | 682 | 1,295 | 516 | 1,295 |
| unattributed live (minus reservations too) | -142 | 192 | -90 | 305 |
| RSS - live heap | 4,228 | 2,718 | 2,056 | 4,200 |

Snapshot-retained: max 128 MiB; 39 of 674 samples non-zero; longest continuous stretch 0.75 s (250 ms samples).

