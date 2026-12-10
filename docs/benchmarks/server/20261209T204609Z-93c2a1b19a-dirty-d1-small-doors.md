# Doors: d1, profile small, commit 93c2a1b19a (tree had uncommitted changes)

Collector 0.166.0 in front of one server container (2 CPUs, 4g), batch processor of 32 items, 200 ms; OTLP door compression gzip; rate flag: 600 (0 is unlimited). Items are spans, log records and metric points the server stored.

| Measure (median of N ok runs; range) | OTLP | Arrow | Arrow / OTLP |
|---|---|---|---|
| Runs used (discarded) | 3 (0) | 3 (0) |  |
| Items stored | 91419 (91419 to 91419) | 91419 (91419 to 91419) | 1.00 |
| Wire bytes to the server | 1410710522 (1410709669 to 1410712772) | 80294868 (80206658 to 80300644) | 0.06 |
| Server CPU s, load | 26.87 (26.80 to 27.20) | 17.88 (17.56 to 17.89) | 0.67 |
| Server CPU s, settling | 0.51 (0.51 to 0.52) | 0.50 (0.45 to 0.56) | 0.98 |
| Server peak memory, MiB | 1019.6 (1018.7 to 1059.0) | 1401.5 (1328.2 to 1434.9) | 1.37 |
| Collector CPU s | 49.43 (49.34 to 49.62) | 24.10 (23.38 to 24.21) | 0.49 |
| Generator send s | 152.6 (152.6 to 152.6) | 152.6 (152.6 to 152.7) | 1.00 |
| Drain after the last send s | 0.4 (0.4 to 0.4) | 1.3 (1.3 to 1.4) | 3.25 |
| Wall s | 153.0 (153.0 to 153.0) | 153.9 (153.9 to 154.0) | 1.01 |

Runs, one line each (door, run, items, wire bytes, server CPU s, peak memory bytes, Collector CPU s, wall s, status, settle CPU s, send s, drain s):

```
otlp	1	91419	1410709669	27.20	1110401024	49.43	153.0	ok	0.51	152.6	0.4
arrow	1	91419	80206658	17.88	1392754688	24.21	153.9	ok	0.50	152.6	1.3
arrow	2	91419	80300644	17.56	1469583360	24.10	154.0	ok	0.56	152.6	1.4
otlp	2	91419	1410710522	26.80	1068179456	49.62	153.0	ok	0.52	152.6	0.4
otlp	3	91419	1410712772	26.87	1069113344	49.34	153.0	ok	0.51	152.6	0.4
arrow	3	91419	80294868	17.89	1504563200	23.38	153.9	ok	0.45	152.7	1.3
```
