# Doors: l1, profile small, commit 93c2a1b19a (tree had uncommitted changes)

Collector 0.166.0 in front of one server container (2 CPUs, 4g), batch processor of 512 items, 200 ms; OTLP door compression gzip; rate flag: 100000 (0 is unlimited). Items are spans, log records and metric points the server stored.

| Measure (median of N ok runs; range) | OTLP | Arrow | Arrow / OTLP |
|---|---|---|---|
| Runs used (discarded) | 3 (0) | 3 (0) |  |
| Items stored | 5090582 (5090582 to 5090582) | 5090582 (5090582 to 5090582) | 1.00 |
| Wire bytes to the server | 127357940 (127357807 to 127358244) | 104137183 (104134973 to 104153896) | 0.82 |
| Server CPU s, load | 13.12 (13.05 to 13.26) | 15.22 (15.21 to 15.68) | 1.16 |
| Server CPU s, settling | 1.80 (1.80 to 1.83) | 2.85 (2.83 to 2.89) | 1.58 |
| Server peak memory, MiB | 868.8 (867.9 to 878.3) | 843.4 (838.2 to 908.3) | 0.97 |
| Collector CPU s | 10.58 (10.16 to 10.71) | 16.42 (16.35 to 16.83) | 1.55 |
| Generator send s | 50.8 (50.8 to 50.8) | 50.8 (50.8 to 50.9) | 1.00 |
| Drain after the last send s | 0.3 (0.3 to 0.3) | 1.3 (1.3 to 1.3) | 4.33 |
| Wall s | 51.1 (51.1 to 51.2) | 52.1 (52.1 to 52.2) | 1.02 |

Runs, one line each (door, run, items, wire bytes, server CPU s, peak memory bytes, Collector CPU s, wall s, status, settle CPU s, send s, drain s):

```
otlp	1	5090582	127357807	13.12	921001984	10.16	51.1	ok	1.83	50.8	0.3
arrow	1	5090582	104153896	15.21	878931968	16.35	52.1	ok	2.83	50.9	1.3
arrow	2	5090582	104134973	15.22	884342784	16.42	52.1	ok	2.85	50.8	1.3
otlp	2	5090582	127357940	13.05	910024704	10.71	51.1	ok	1.80	50.8	0.3
otlp	3	5090582	127358244	13.26	910950400	10.58	51.2	ok	1.80	50.8	0.3
arrow	3	5090582	104137183	15.68	952406016	16.83	52.2	ok	2.89	50.8	1.3
```
