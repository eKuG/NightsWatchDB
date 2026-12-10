# Doors: m1, profile small, commit 93c2a1b19a (tree had uncommitted changes)

Collector 0.166.0 in front of one server container (2 CPUs, 4g), batch processor of 512 items, 200 ms; OTLP door compression gzip; rate flag: 60000 (0 is unlimited). Items are spans, log records and metric points the server stored.

| Measure (median of N ok runs; range) | OTLP | Arrow | Arrow / OTLP |
|---|---|---|---|
| Runs used (discarded) | 3 (0) | 3 (0) |  |
| Items stored | 14799767 (14799767 to 14799767) | 14799767 (14799767 to 14799767) | 1.00 |
| Wire bytes to the server | 181525508 (181524139 to 181526792) | 118958557 (118955218 to 118960876) | 0.66 |
| Server CPU s, load | 32.50 (32.39 to 33.25) | 42.34 (42.24 to 42.43) | 1.30 |
| Server CPU s, settling | 0.82 (0.79 to 0.83) | 1.03 (1.02 to 1.05) | 1.26 |
| Server peak memory, MiB | 802.2 (785.7 to 823.6) | 869.6 (857.4 to 872.7) | 1.08 |
| Collector CPU s | 34.64 (34.46 to 34.97) | 46.61 (45.96 to 47.10) | 1.35 |
| Generator send s | 240.8 (240.8 to 240.8) | 240.8 (240.8 to 240.9) | 1.00 |
| Drain after the last send s | 0.4 (0.3 to 0.4) | 1.1 (1.1 to 1.2) | 2.75 |
| Wall s | 241.2 (241.1 to 241.2) | 241.9 (241.9 to 242.0) | 1.00 |

Runs, one line each (door, run, items, wire bytes, server CPU s, peak memory bytes, Collector CPU s, wall s, status, settle CPU s, send s, drain s):

```
otlp	1	14799767	181524139	32.39	863596544	34.64	241.1	ok	0.83	240.8	0.3
arrow	1	14799767	118958557	42.43	915095552	45.96	241.9	ok	1.05	240.8	1.2
arrow	2	14799767	118960876	42.34	899059712	47.10	242.0	ok	1.03	240.9	1.1
otlp	2	14799767	181525508	32.50	841187328	34.97	241.2	ok	0.79	240.8	0.4
otlp	3	14799767	181526792	33.25	823873536	34.46	241.2	ok	0.82	240.8	0.4
arrow	3	14799767	118955218	42.24	911872000	46.61	241.9	ok	1.02	240.8	1.1
```
