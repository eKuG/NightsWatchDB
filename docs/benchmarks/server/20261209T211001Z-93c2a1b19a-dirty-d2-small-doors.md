# Doors: d2, profile small, commit 93c2a1b19a (tree had uncommitted changes)

Collector 0.166.0 in front of one server container (2 CPUs, 4g), batch processor of 512 items, 200 ms; OTLP door compression gzip; rate flag: 25000 (0 is unlimited). Items are spans, log records and metric points the server stored.

| Measure (median of N ok runs; range) | OTLP | Arrow | Arrow / OTLP |
|---|---|---|---|
| Runs used (discarded) | 3 (0) | 3 (0) |  |
| Items stored | 10000039 (10000039 to 10000039) | 10000039 (10000039 to 10000039) | 1.00 |
| Wire bytes to the server | 474514448 (474512171 to 474531595) | 372681625 (372653578 to 372742423) | 0.79 |
| Server CPU s, load | 59.76 (58.54 to 61.84) | 56.04 (54.15 to 56.52) | 0.94 |
| Server CPU s, settling | 0.84 (0.81 to 0.86) | 0.92 (0.91 to 0.92) | 1.10 |
| Server peak memory, MiB | 1161.1 (1141.1 to 1161.9) | 1171.1 (1169.9 to 1175.0) | 1.01 |
| Collector CPU s | 64.27 (62.92 to 65.48) | 88.95 (88.44 to 89.45) | 1.38 |
| Generator send s | 400.2 (400.2 to 400.2) | 400.2 (400.2 to 400.2) | 1.00 |
| Drain after the last send s | 0.6 (0.6 to 0.8) | 1.7 (1.5 to 1.9) | 2.83 |
| Wall s | 400.8 (400.8 to 401.1) | 402.0 (401.7 to 402.1) | 1.00 |

Runs, one line each (door, run, items, wire bytes, server CPU s, peak memory bytes, Collector CPU s, wall s, status, settle CPU s, send s, drain s):

```
otlp	1	10000039	474514448	61.84	1218363392	65.48	401.1	ok	0.86	400.2	0.8
arrow	1	10000039	372681625	56.04	1226739712	89.45	402.1	ok	0.92	400.2	1.9
arrow	2	10000039	372653578	56.52	1232060416	88.95	402.0	ok	0.92	400.2	1.7
otlp	2	10000039	474531595	59.76	1196580864	64.27	400.8	ok	0.84	400.2	0.6
otlp	3	10000039	474512171	58.54	1217490944	62.92	400.8	ok	0.81	400.2	0.6
arrow	3	10000039	372742423	54.15	1227956224	88.44	401.7	ok	0.91	400.2	1.5
```
