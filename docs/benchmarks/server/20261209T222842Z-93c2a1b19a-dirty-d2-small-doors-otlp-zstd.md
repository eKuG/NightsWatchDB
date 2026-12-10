# Doors: d2, profile small, commit 93c2a1b19a (tree had uncommitted changes)

Collector 0.166.0 in front of one server container (2 CPUs, 4g), batch processor of 512 items, 200 ms; OTLP door compression zstd; rate flag: 25000 (0 is unlimited). Items are spans, log records and metric points the server stored.

| Measure (median of N ok runs; range) | OTLP | Arrow | Arrow / OTLP |
|---|---|---|---|
| Runs used (discarded) | 3 (0) | 0 (0) |  |
| Items stored | 10000039 (10000039 to 10000039) | n/a | n/a |
| Wire bytes to the server | 457695011 (457693448 to 457703125) | n/a | n/a |
| Server CPU s, load | 60.01 (59.45 to 60.21) | n/a | n/a |
| Server CPU s, settling | 0.81 (0.80 to 0.83) | n/a | n/a |
| Server peak memory, MiB | 1151.2 (1140.4 to 1162.1) | n/a | n/a |
| Collector CPU s | 59.66 (58.73 to 60.11) | n/a | n/a |
| Generator send s | 400.2 (400.2 to 400.2) | n/a | n/a |
| Drain after the last send s | 0.6 (0.5 to 0.6) | n/a | n/a |
| Wall s | 400.8 (400.8 to 400.8) | n/a | n/a |

Runs, one line each (door, run, items, wire bytes, server CPU s, peak memory bytes, Collector CPU s, wall s, status, settle CPU s, send s, drain s):

```
otlp	1	10000039	457703125	60.21	1218592768	59.66	400.8	ok	0.80	400.2	0.6
otlp	2	10000039	457695011	59.45	1207087104	58.73	400.8	ok	0.81	400.2	0.5
otlp	3	10000039	457693448	60.01	1195786240	60.11	400.8	ok	0.83	400.2	0.6
```
