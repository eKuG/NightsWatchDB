# Experiment G: results

What `summarize.py` printed on 2026-12-30 from the files beside this one: the tables of
two repetitions (`run1`, `run2`) for each of the four data sets, and the notes to read
with them. `python3 -I summarize.py` prints the same from the files kept here.

- **What was measured.** NightsWatchDB is release 0.1.0 (the image built from commit
  `98ccf22`), GreptimeDB is 1.3.3, OpenObserve 1.3.0. No later tree of this database was
  measured.
- **How.** [SPEC.md](../SPEC.md) has the method, every setting that is not a default, the
  meaning of each query, and what each store does by its own rule.
- **The machine.** 27 of the 42 sets ran on battery power, all of the second repetition
  among them. The host was busier in the second repetition while GreptimeDB's default
  sets ran (the column "GreptimeDB" under "traces (run2)", "narrow (run2)" and "logs
  (run2)") and while OpenObserve settled after its load of metrics and answered the
  queries (its column under "metrics (run2)": the queries, the CPU with settling, the
  count after the restart). There the first repetition is the fairer one to the store,
  except for the disk, which differs by at most 1.4 MiB between the runs. The README marks
  those figures with `*`. GreptimeDB's load of `traces`, repeated alone later that day,
  took 101.85 s; it is in no table here, and its files are in
  [repeat/greptimedb-traces-default](repeat/greptimedb-traces-default). See "The
  published results" in SPEC.md.
- **What is not here.** The stores' logs, the query plans, the line for each request, the
  generator's summary and the expected answers are not in the repository (SPEC.md says
  why). Trees after release 0.1.0 have tokens with rights and TLS, and still no users.

## traces (run1)

|  | NightsWatchDB | GreptimeDB | GreptimeDB, text index on message columns | GreptimeDB, log synced | OpenObserve | OpenObserve, text index on message columns | OpenObserve, log synced |
|---|---|---|---|---|---|---|---|
| items | 91,419 | 91,419 | 91,419 | 91,419 | 91,419 | 91,419 | 91,419 |
| load s, every request acknowledged | 93.15 | 100.93 | 99.01 | 103.85 | 103.68 | 108.74 | 106.72 |
| the same requests into a sink that only acknowledges, s | 75.93 | 75.20 | 75.20 | 75.20 | 75.93 | 75.93 | 75.93 |
| s from the last acknowledgement until the store counted every item | 0.1 (1 polls) | 0.1 (1 polls) | 0.2 (1 polls) | 0.1 (1 polls) | 0.1 (1 polls) | 0.1 (1 polls) | 0.1 (1 polls) |
| items a second, one request at a time | 981 | 906 | 923 | 880 | 882 | 841 | 857 |
| MiB of requests a second, before compression | 82.1 | 75.8 | 77.2 | 73.6 | 73.8 | 70.3 | 71.7 |
| CPU s, load | 22.3 | 31.8 | 31.3 | 32.1 | 39.5 | 78.3 | 39.9 |
| CPU s, load and settling | 24.4 | 32.2 | 65.5 |  | 51.4 | 139.9 |  |
| peak of the process's own memory MiB, load and settling | 444 | 947 | 1010 |  | 2313 | 3146 |  |
| peak with file cache MiB (bounded by the limit of 4096) | 893 | 3499 | 3439 |  | 3462 | 4096 |  |
| kills for lack of memory | 0 | 0 | 0 | 0 | 0 | 0 | 0 |
| background merges finished before the disk was measured | yes | yes | yes |  | yes | yes |  |
| disk MiB, without write-ahead logs | 84.7 | 193.4 | 193.7 |  | 823.7 | 898.9 |  |
| the same, bytes an item | 971.3 | 2217.8 | 2222.2 |  | 9447.5 | 10310.9 |  |
| disk MiB, with write-ahead logs | 84.7 | 1742.2 | 1742.5 |  | 823.7 | 899.0 |  |
| disk by directory, MiB | manifest 0.3, parts 84.3 | data 191.3, logs 1.0, metadata 2.0, wal 1548.8 | data 191.7, logs 2.4, metadata 2.0, wal 1548.7 |  | db 7.4, mmdb 56.7, stream 816.3 | db 7.4, mmdb 56.7, stream 891.6 |  |
| s from start to ready, and to the right count, after the last restart | 0.21 + 0.13 | 0.35 + 0.1 | 0.24 + 0.12 |  | 2.53 + 0.12 | 2.39 + 0.11 |  |

Queries, ms to the last byte: median (least to greatest) of the timed requests [first request of the kind after the restart]. Where the stores had different numbers of requests, these are in the order of the columns.

| query | timed requests | NightsWatchDB | GreptimeDB | GreptimeDB, text index on message columns | OpenObserve | OpenObserve, text index on message columns |
|---|---|---|---|---|---|---|
| open_trace | 50 different | 1.7 (0.9 to 161.3) [2.3] | 4.8 (2.6 to 38.9) [6.9] | 4.8 (2.3 to 39.5) [7.3] | 10.1 (7.4 to 422.4) [16.2] | 10.1 (6.9 to 414.3) [16.1] |
| list_service | 11 different | 0.7 (0.5 to 1.0) [1.0] | 10.7 (10.4 to 14.0) [23.1] | 11.0 (10.7 to 14.4) [24.2] | 5.5 (5.2 to 6.2) [8.0] | 5.2 (5.1 to 6.4) [8.4] |
| list_error_model | 7 different | 1.5 (0.7 to 2.3) [0.9] | 14.8 (14.4 to 16.8) [18.8] | 14.0 (13.8 to 14.5) [19.3] | 5.3 (5.0 to 5.5) [7.0] | 5.4 (5.1 to 5.7) [6.2] |
| tokens_by_model | 1, 50 times | 3.3 (3.2 to 3.4) [3.7] | 11.1 (10.8 to 11.8) [16.5] | 11.1 (10.8 to 12.6) [16.4] | 6.1 (5.9 to 6.5) [5.1]; result cache off: 6.1 (5.8 to 6.8) | 6.0 (5.8 to 6.6) [5.2]; result cache off: 6.0 (5.7 to 6.5) |
| search_word | 50 different | 0.5 (0.3 to 0.8) [0.9] | scanned: 807.7 (689.7 to 1277.8) [939.2] | 3083.6 (1640.1 to 4294.8) [3812.4] | scanned: 707.8 (619.2 to 1772.7) [696.7] | 2.8 (2.5 to 3.5) [3.4] |
| search_phrase | 50 different | 9.8 (0.8 to 97.5) [32.8] | scanned: 1066.4 (850.4 to 3446.0) [1275.1] | 4644.5 (215.3 to 5070.5) [4524.5] | scanned: 6757.4 (679.2 to 10091.1) [7332.5] | 1482.6 (15.2 to 5701.3) [2194.3] |
| search_id | 50 different | 0.3 (0.2 to 0.5) [0.3] | scanned: 1058.6 (778.5 to 5609.8) [802.8] | 195.7 (51.7 to 655.1) [216.5] | scanned: 7330.8 (6332.1 to 7572.7) [7317.9] | 4.4 (2.6 to 5.3) [5.8] |
| open_trace_sql | 49 different | no answer: see the notes |  |  |  |  |
| list_service_sql | 11 different | 4.4 (4.4 to 4.6) [5.5] |  |  |  |  |
| list_error_model_sql | 7 different | 4.5 (4.3 to 4.5) [4.5] |  |  |  |  |
| tokens_by_model_sql | 1, 50 times | 3.3 (3.1 to 4.5) [3.7] |  |  |  |  |
| search_word_sql | 15 different | 42871.8 (41865.9 to 43345.2) [42020.2] |  |  |  |  |
| search_phrase_sql | 14 different | 43865.3 (43595.2 to 44899.9) [43629.5] |  |  |  |  |
| search_id_sql | 13 different | 46887.1 (44535.4 to 53183.4) [46312.7] |  |  |  |  |
| search_word_matches_term | 50 different |  | scanned: 4062.1 (3484.9 to 4946.3) [4044.6] |  |  |  |
| search_phrase_matches_term | 50 different |  | scanned: 5140.3 (4281.5 to 5346.4) [5254.7] |  |  |  |
| search_id_matches_term | 50 different |  | scanned: 5270.1 (5108.9 to 5448.6) [5156.6] |  |  |  |

The same requests with the client's work of taking the reply apart, median ms.

| query | NightsWatchDB | GreptimeDB | GreptimeDB, text index on message columns | OpenObserve | OpenObserve, text index on message columns |
|---|---|---|---|---|---|
| open_trace | 4.4 | 6.9 | 6.7 | 13.6 | 13.8 |
| list_service | 0.9 | 10.7 | 11.0 | 5.6 | 5.3 |
| list_error_model | 1.7 | 14.8 | 14.0 | 5.4 | 5.4 |
| tokens_by_model | 3.3 | 11.1 | 11.1 | 6.2 | 6.1 |
| search_word | 0.6 | 807.7 | 3083.7 | 707.9 | 2.9 |
| search_phrase | 9.9 | 1066.5 | 4644.5 | 6757.5 | 1482.7 |
| search_id | 0.4 | 1058.6 | 195.8 | 7331.0 | 4.5 |
| open_trace_sql |  |  |  |  |  |
| list_service_sql | 4.5 |  |  |  |  |
| list_error_model_sql | 4.5 |  |  |  |  |
| tokens_by_model_sql | 3.3 |  |  |  |  |
| search_word_sql | 42871.8 |  |  |  |  |
| search_phrase_sql | 43865.3 |  |  |  |  |
| search_id_sql | 46887.1 |  |  |  |  |
| search_word_matches_term |  | 4062.1 |  |  |  |
| search_phrase_matches_term |  | 5140.4 |  |  |  |
| search_id_matches_term |  | 5270.1 |  |  |  |

Notes:

- list_service, GreptimeDB: hits and misses of its caches of results over the 12 requests: `index_result` 2 and 961, `prefilter_result` 793 and 1025.
- list_service, GreptimeDB, text index on message columns: hits and misses of its caches of results over the 12 requests: `index_result` 3 and 1011, `prefilter_result` 837 and 1077.
- tokens_by_model, GreptimeDB: hits and misses of its caches of results over the 51 requests: `index_result` 4304 and 86, `prefilter_result` 5950 and 119.
- tokens_by_model, GreptimeDB, text index on message columns: hits and misses of its caches of results over the 51 requests: `index_result` 4505 and 90, `prefilter_result` 6150 and 123.
- search_word, GreptimeDB, text index on message columns: right by the store's own rule; requests with the same rows as by the rule of the expected answers: 48 of 50.
- search_word, GreptimeDB, text index on message columns: hits and misses of its caches of results over the 51 requests: `index_result` 1302 and 54120.
- search_word, OpenObserve, text index on message columns: right by the store's own rule; requests with the same rows as by the rule of the expected answers: 44 of 50.
- search_phrase, GreptimeDB, text index on message columns: right by the store's own rule; requests with the same rows as by the rule of the expected answers: 41 of 50.
- search_phrase, GreptimeDB, text index on message columns: hits and misses of its caches of results over the 51 requests: `index_result` 1416 and 55080.
- search_id, GreptimeDB, text index on message columns: hits and misses of its caches of results over the 51 requests: `index_result` 1381 and 55080.
- open_trace_sql, NightsWatchDB: request 50: the trace needs 91023538 bytes of state, over the limit of 67108864 (code 53200).
- search_word_matches_term, GreptimeDB: right by the store's own rule; requests with the same rows as by the rule of the expected answers: 48 of 50.
- search_phrase_matches_term, GreptimeDB: right by the store's own rule; requests with the same rows as by the rule of the expected answers: 41 of 50.

## narrow (run1)

|  | NightsWatchDB | GreptimeDB | GreptimeDB, log synced | OpenObserve | OpenObserve, log synced |
|---|---|---|---|---|---|
| items | 10,000,039 | 10,000,039 | 10,000,039 | 10,000,039 | 10,000,039 |
| load s, every request acknowledged | 268.12 | 134.05 | 221.12 | 202.90 | 213.91 |
| the same requests into a sink that only acknowledges, s | 20.24 | 20.89 | 20.89 | 20.24 | 20.24 |
| s from the last acknowledgement until the store counted every item | 0.2 (1 polls) | 0.1 (1 polls) | 0.1 (1 polls) | 0.1 (1 polls) | 0.1 (1 polls) |
| items a second, one request at a time | 37,297 | 74,599 | 45,225 | 49,285 | 46,748 |
| MiB of requests a second, before compression | 12.9 | 25.8 | 15.6 | 17.0 | 16.1 |
| CPU s, load | 48.5 | 143.4 | 151.5 | 213.6 | 216.7 |
| CPU s, load and settling | 51.0 | 144.1 |  | 243.1 |  |
| peak of the process's own memory MiB, load and settling | 510 | 1037 |  | 1168 |  |
| peak with file cache MiB (bounded by the limit of 4096) | 1145 | 3369 |  | 2679 |  |
| kills for lack of memory | 0 | 0 | 0 | 0 | 0 |
| background merges finished before the disk was measured | yes | yes |  | yes |  |
| disk MiB, without write-ahead logs | 413.3 | 445.0 |  | 891.0 |  |
| the same, bytes an item | 43.3 | 46.7 |  | 93.4 |  |
| disk MiB, with write-ahead logs | 413.3 | 1981.1 |  | 891.1 |  |
| disk by directory, MiB | manifest 0.5, parts 412.8 | data 443.0, logs 0.8, metadata 2.0, wal 1536.1 |  | db 7.4, mmdb 56.7, stream 883.7 |  |
| s from start to ready, and to the right count, after the last restart | 0.35 + 0.11 | 0.64 + 0.11 |  | 2.49 + 0.09 |  |

Queries, ms to the last byte: median (least to greatest) of the timed requests [first request of the kind after the restart]. Where the stores had different numbers of requests, these are in the order of the columns.

| query | timed requests | NightsWatchDB | GreptimeDB | OpenObserve |
|---|---|---|---|---|
| open_trace | 50 different | 0.6 (0.5 to 1.6) [1.6] | 7.1 (3.6 to 10.0) [11.1] | 10.5 (7.0 to 21.5) [20.3] |
| list_service | 11 different | 0.5 (0.4 to 1.1) [0.8] | 38.8 (20.3 to 44.8) [38.1] | 8.4 (8.0 to 8.9) [10.5] |
| list_error_model | 7 different | 1.1 (0.5 to 1.4) [0.6] | 230.2 (229.2 to 246.5) [257.3] | 158.7 (156.1 to 168.4) [160.2] |
| tokens_by_model | 1, 50 times | 277.0 (273.4 to 287.1) [272.1] | 319.8 (312.5 to 330.3) [366.8] | 100.9 (99.6 to 115.4) [100.0]; result cache off: 100.9 (99.8 to 115.9) |
| open_trace_sql | 50 different | 1.7 (1.6 to 2.5) [3.3] |  |  |
| list_service_sql | 11 different | 176.4 (165.9 to 189.0) [203.2] |  |  |
| list_error_model_sql | 7 different | 201.4 (175.0 to 204.6) [177.7] |  |  |
| tokens_by_model_sql | 1, 50 times | 102.2 (99.8 to 109.0) [100.9] |  |  |

The same requests with the client's work of taking the reply apart, median ms.

| query | NightsWatchDB | GreptimeDB | OpenObserve |
|---|---|---|---|
| open_trace | 0.6 | 7.1 | 10.6 |
| list_service | 0.7 | 38.8 | 8.5 |
| list_error_model | 1.4 | 230.2 | 158.8 |
| tokens_by_model | 277.0 | 319.8 | 100.9 |
| open_trace_sql | 1.8 |  |  |
| list_service_sql | 176.4 |  |  |
| list_error_model_sql | 201.5 |  |  |
| tokens_by_model_sql | 102.2 |  |  |

Notes:

- list_service, GreptimeDB: hits and misses of its caches of results over the 12 requests: `prefilter_result` 103 and 1133.
- tokens_by_model, GreptimeDB: hits and misses of its caches of results over the 51 requests: `index_result` 3000 and 60, `prefilter_result` 6200 and 124.

## logs (run1)

|  | NightsWatchDB | GreptimeDB | GreptimeDB, log synced | OpenObserve | OpenObserve, log synced |
|---|---|---|---|---|---|
| items | 5,060,388 | 5,060,388 | 5,060,388 | 5,060,388 | 5,060,388 |
| load s, every request acknowledged | 32.29 | 22.78 | 23.06 | 16.90 | 17.94 |
| the same requests into a sink that only acknowledges, s | 7.14 | 7.17 | 7.17 | 7.14 | 7.14 |
| s from the last acknowledgement until the store counted every item | 0.1 (1 polls) | 0.1 (1 polls) | 0.1 (1 polls) | 0.1 (1 polls) | 0.1 (1 polls) |
| items a second, one request at a time | 156,741 | 222,184 | 219,447 | 299,438 | 282,094 |
| MiB of requests a second, before compression | 20.6 | 29.2 | 28.9 | 39.4 | 37.1 |
| CPU s, load | 7.9 | 34.8 | 34.8 | 11.0 | 11.4 |
| CPU s, load and settling | 12.8 | 35.1 |  | 32.1 |  |
| peak of the process's own memory MiB, load and settling | 429 | 1258 |  | 770 |  |
| peak with file cache MiB (bounded by the limit of 4096) | 817 | 1617 |  | 1116 |  |
| kills for lack of memory | 0 | 0 | 0 | 0 | 0 |
| background merges finished before the disk was measured | yes | yes |  | yes |  |
| disk MiB, without write-ahead logs | 163.7 | 96.1 |  | 112.9 |  |
| the same, bytes an item | 33.9 | 19.9 |  | 23.4 |  |
| disk MiB, with write-ahead logs | 163.7 | 290.2 |  | 113.0 |  |
| disk by directory, MiB | manifest 0.5, parts 163.2 | data 94.1, metadata 2.0, wal 194.0 |  | db 7.3, mmdb 56.7, stream 105.5 |  |
| s from start to ready, and to the right count, after the last restart | 0.37 + 0.12 | 0.23 + 0.14 |  | 2.41 + 0.1 |  |

Queries, ms to the last byte: median (least to greatest) of the timed requests [first request of the kind after the restart]. Where the stores had different numbers of requests, these are in the order of the columns.

| query | timed requests | NightsWatchDB | GreptimeDB | OpenObserve |
|---|---|---|---|---|
| logs_newest | 1, 50 times | 0.5 (0.4 to 0.6) [0.9] | 9.8 (9.2 to 11.9) [18.0] | 0.5 (0.5 to 4.1) [6.8]; result cache off: 2.9 (2.8 to 3.9) |
| logs_service | 16 different | 5.8 (0.5 to 18.2) [1.9] | 4.5 (3.0 to 10.7) [3.8] | 4.6 (2.9 to 7.0) [5.7] |
| logs_errors | 1, 50 times | 1.6 (1.6 to 2.1) [1.8] | 30.3 (27.5 to 39.8) [39.1] | 0.6 (0.5 to 0.8) [4.6]; result cache off: 3.9 (3.6 to 4.6) |
| logs_trace | 50 different | 1.9 (1.0 to 5.3) [2.9] | 3.2 (2.3 to 4.0) [3.6] | 3.7 (2.7 to 4.8) [5.3] |
| logs_word | 50 different | 8.9 (0.5 to 31.8) [0.5] | 18.3 (5.2 to 200.5) [12.8] | 5.5 (2.8 to 10.3) [3.3] |
| logs_phrase | 50 different | 13.5 (0.6 to 22.3) [13.3] | 253.9 (11.6 to 269.5) [248.9] | 12.2 (11.3 to 14.4) [12.3] |
| logs_id | 50 different | 1.9 (0.7 to 5.5) [8.3] | 13.7 (4.5 to 38.7) [14.9] | 7.5 (6.4 to 11.4) [9.5] |
| logs_page10 | 1, 50 times | 1.2 (1.1 to 1.4) [1.2] | 10.3 (9.2 to 13.0) [10.8] | 3.9 (3.7 to 4.2) [4.5]; result cache off: 3.6 (3.4 to 4.4) |
| logs_newest_sql | 1, 50 times | 3920.1 (3709.1 to 4027.5) [3707.2] |  |  |
| logs_service_sql | 16 different | 3950.7 (3890.4 to 4015.6) [4015.0] |  |  |
| logs_errors_sql | 1, 50 times | 3951.2 (3856.4 to 4048.6) [3981.7] |  |  |
| logs_trace_sql | 50 different | 3992.2 (3946.4 to 4094.8) [3990.2] |  |  |
| logs_word_sql | 50 different | 4035.8 (3909.4 to 4115.7) [4086.3] |  |  |
| logs_phrase_sql | 50 different | 4099.4 (4024.8 to 4185.4) [4052.6] |  |  |
| logs_id_sql | 50 different | 4092.7 (3914.5 to 4122.1) [4125.0] |  |  |
| logs_page10_sql | 1, 50 times | 4078.8 (3935.8 to 4113.8) [4092.9] |  |  |
| logs_word_regex | 50 different |  |  | scanned: 14.0 (4.5 to 49.0) [5.6] |
| logs_phrase_regex | 50 different |  |  | scanned: 11.7 (9.4 to 17.1) [11.7] |

The same requests with the client's work of taking the reply apart, median ms.

| query | NightsWatchDB | GreptimeDB | OpenObserve |
|---|---|---|---|
| logs_newest | 1.1 | 9.9 | 1.0 |
| logs_service | 6.3 | 4.6 | 5.1 |
| logs_errors | 2.3 | 30.5 | 1.1 |
| logs_trace | 2.1 | 3.3 | 3.7 |
| logs_word | 9.6 | 18.5 | 6.0 |
| logs_phrase | 14.5 | 254.1 | 12.7 |
| logs_id | 1.9 | 13.7 | 7.6 |
| logs_page10 | 1.8 | 10.4 | 4.4 |
| logs_newest_sql | 3920.2 |  |  |
| logs_service_sql | 3951.0 |  |  |
| logs_errors_sql | 3951.4 |  |  |
| logs_trace_sql | 3992.4 |  |  |
| logs_word_sql | 4036.0 |  |  |
| logs_phrase_sql | 4099.6 |  |  |
| logs_id_sql | 4092.8 |  |  |
| logs_page10_sql | 4078.9 |  |  |
| logs_word_regex |  |  | 14.4 |
| logs_phrase_regex |  |  | 12.2 |

Notes:

- logs_newest, OpenObserve: 49 of 50 timed requests answered from its result cache.
- logs_errors, GreptimeDB: hits and misses of its caches of results over the 51 requests: `prefilter_result` 355 and 8.
- logs_errors, OpenObserve: 50 of 50 timed requests answered from its result cache.
- logs_page10, GreptimeDB: hits and misses of its caches of results over the 51 requests: `prefilter_result` 100 and 2.

## metrics (run1)

|  | NightsWatchDB | GreptimeDB | GreptimeDB, log synced | OpenObserve |
|---|---|---|---|---|
| items | 14,434,560 | 14,434,560 | 14,434,560 | 14,434,560 |
| load s, every request acknowledged | 97.39 | 47.41 | 48.42 | 32.01 |
| the same requests into a sink that only acknowledges, s | 8.18 | 8.29 | 8.29 | 8.18 |
| s from the last acknowledgement until the store counted every item | 3.2 (1 polls) | 0.4 (1 polls) | 0.4 (1 polls) | 0.6 (1 polls) |
| items a second, one request at a time | 148,221 | 304,477 | 298,102 | 450,921 |
| MiB of requests a second, before compression | 10.6 | 21.7 | 21.3 | 32.1 |
| CPU s, load | 24.5 | 50.0 | 49.5 | 38.0 |
| CPU s, load and settling | 27.2 | 50.8 |  | 52.7 |
| peak of the process's own memory MiB, load and settling | 416 | 743 |  | 1398 |
| peak with file cache MiB (bounded by the limit of 4096) | 591 | 1467 |  | 2203 |
| kills for lack of memory | 0 | 0 | 0 | 0 |
| background merges finished before the disk was measured | yes | yes |  | yes |
| disk MiB, without write-ahead logs | 39.6 | 95.7 |  | 225.4 |
| the same, bytes an item | 2.9 | 6.9 |  | 16.4 |
| disk MiB, with write-ahead logs | 39.6 | 545.8 |  | 225.5 |
| disk by directory, MiB | manifest 0.1, parts 39.5 | data 93.6, logs 0.1, metadata 2.0, wal 450.1 |  | db 8.0, mmdb 56.7, stream 217.4 |
| s from start to ready, and to the right count, after the last restart | 0.22 + 2.22 | 0.26 + 0.34 |  | 2.55 + 0.2 |

Queries, ms to the last byte: median (least to greatest) of the timed requests [first request of the kind after the restart]. Where the stores had different numbers of requests, these are in the order of the columns.

| query | timed requests | NightsWatchDB | GreptimeDB | OpenObserve |
|---|---|---|---|---|
| metrics_list | 1, 50 times | 0.1 (0.1 to 0.2) [0.3] | 0.8 (0.7 to 1.1) [2.2] | 0.1 (0.1 to 0.3) [0.3] |
| metrics_series | 1, 50 times | 2.3 (2.3 to 3.0) [3.2] | 0.9 (0.8 to 1.2) [2.6] | 2.9 (2.6 to 3.5) [5.5]; result cache off: 2.8 (2.5 to 3.2) |
| metrics_last | 50 different | 5.8 (5.1 to 10.1) [6.8] | 42.9 (33.9 to 49.6) [42.8] | 27.5 (21.8 to 28.5) [29.6] |
| metrics_rate | 50 different | 7.1 (4.1 to 8.3) [8.0] | 9.8 (8.5 to 15.1) [12.6] | 8.1 (7.6 to 10.7) [10.5] |
| metrics_quantile | 50 different | 0.9 (0.8 to 1.4) [1.0] | 7.0 (6.3 to 8.1) [7.6] | 8.6 (7.8 to 9.5) [9.1] |
| metrics_exemplars | 50 different | 0.6 (0.5 to 0.6) [0.7] | not expressible | 2.2 (2.0 to 3.1) [2.9] |
| metrics_list_sql | 1, 50 times | 62.1 (60.7 to 67.8) [63.1] |  |  |
| metrics_series_sql | 1, 50 times | 65.1 (62.8 to 72.1) [66.3] |  |  |
| metrics_last_sql | 50 different | 325.5 (231.8 to 425.0) [284.5] |  |  |
| metrics_rate_sql | 50 different | 324.5 (248.2 to 373.5) [332.8] |  |  |
| metrics_quantile_sql | 50 different | 284.6 (256.6 to 376.4) [274.1] |  |  |
| metrics_exemplars_sql | 50 different | 97.3 (84.8 to 114.3) [85.4] |  |  |
| metrics_last_range | 50 different |  | 44.7 (31.0 to 53.8) [45.1] |  |
| metrics_last_promql | 50 different |  | 8.8 (7.9 to 14.0) [10.0] | 3.7 (2.4 to 4.5) [12.7]; result cache off: 3.8 (3.1 to 4.1) |
| metrics_rate_promql | 50 different |  | 10.1 (8.7 to 13.3) [9.6] | 2.0 (1.7 to 2.8) [3.1]; result cache off: 1.9 (1.8 to 2.3) |
| metrics_quantile_promql | 50 different |  | 5.6 (5.1 to 6.5) [7.0] | 1.4 (1.3 to 2.0) [2.0]; result cache off: 1.5 (1.3 to 2.5) |

The same requests with the client's work of taking the reply apart, median ms.

| query | NightsWatchDB | GreptimeDB | OpenObserve |
|---|---|---|---|
| metrics_list | 0.1 | 0.8 | 0.4 |
| metrics_series | 2.4 | 0.9 | 2.9 |
| metrics_last | 5.9 | 42.9 | 27.6 |
| metrics_rate | 8.0 | 10.7 | 9.9 |
| metrics_quantile | 1.2 | 9.3 | 13.9 |
| metrics_exemplars | 0.7 |  | 2.5 |
| metrics_list_sql | 62.1 |  |  |
| metrics_series_sql | 65.1 |  |  |
| metrics_last_sql | 325.5 |  |  |
| metrics_rate_sql | 325.3 |  |  |
| metrics_quantile_sql | 286.7 |  |  |
| metrics_exemplars_sql | 97.5 |  |  |
| metrics_last_range |  | 44.8 |  |
| metrics_last_promql |  | 8.8 | 3.7 |
| metrics_rate_promql |  | 11.3 | 3.2 |
| metrics_quantile_promql |  | 5.9 | 1.7 |

Notes:

- metrics_series, GreptimeDB: hits and misses of its caches of results over the 51 requests: `index_result` 10 and 0, `prefilter_result` 5 and 0, `range_result` 7450 and 149.
- metrics_last, GreptimeDB: hits and misses of its caches of results over the 51 requests: `index_result` 55 and 55, `prefilter_result` 193 and 386.
- metrics_rate, GreptimeDB: hits and misses of its caches of results over the 51 requests: `index_result` 53 and 61, `prefilter_result` 276 and 615.
- metrics_quantile, GreptimeDB: hits and misses of its caches of results over the 51 requests: `index_result` 55 and 65, `prefilter_result` 93 and 210.
- metrics_exemplars, GreptimeDB: the OTLP metrics mapping keeps no exemplars: no table or column of the loaded data holds them.
- metrics_last_range, GreptimeDB: hits and misses of its caches of results over the 51 requests: `index_result` 110 and 0, `prefilter_result` 579 and 0.
- metrics_last_promql, GreptimeDB: hits and misses of its caches of results over the 51 requests: `index_result` 55 and 55, `prefilter_result` 386 and 193.
- metrics_rate_promql, GreptimeDB: right by the store's own rule; values within 0.1 % as by the rule of the expected answers: 114000 of 114000, largest relative difference 0.00017.
- metrics_rate_promql, GreptimeDB: hits and misses of its caches of results over the 51 requests: `index_result` 56 and 56, `prefilter_result` 586 and 293.
- metrics_rate_promql, OpenObserve: right by the store's own rule; values within 0.1 % as by the rule of the expected answers: 114000 of 114000, largest relative difference 0.00017.
- metrics_quantile_promql, GreptimeDB: hits and misses of its caches of results over the 51 requests: `index_result` 59 and 59, `prefilter_result` 198 and 99.

## traces (run2)

|  | NightsWatchDB | GreptimeDB | GreptimeDB, text index on message columns | GreptimeDB, log synced | OpenObserve | OpenObserve, text index on message columns | OpenObserve, log synced |
|---|---|---|---|---|---|---|---|
| items | 91,419 | 91,419 | 91,419 | 91,419 | 91,419 | 91,419 | 91,419 |
| load s, every request acknowledged | 94.36 | 113.72 | 101.80 | 105.77 | 105.51 | 108.82 | 106.38 |
| the same requests into a sink that only acknowledges, s | 75.93 | 75.20 | 75.20 | 75.20 | 75.93 | 75.93 | 75.93 |
| s from the last acknowledgement until the store counted every item | 0.1 (1 polls) | 0.2 (1 polls) | 0.2 (1 polls) | 0.1 (1 polls) | 0.1 (1 polls) | 0.1 (1 polls) | 0.1 (1 polls) |
| items a second, one request at a time | 969 | 804 | 898 | 864 | 866 | 840 | 859 |
| MiB of requests a second, before compression | 81.0 | 67.2 | 75.1 | 72.3 | 72.5 | 70.3 | 71.9 |
| CPU s, load | 22.6 | 37.3 | 32.0 | 32.6 | 39.8 | 78.5 | 39.9 |
| CPU s, load and settling | 24.8 | 38.0 | 68.1 |  | 53.4 | 140.8 |  |
| peak of the process's own memory MiB, load and settling | 444 | 956 | 917 |  | 2583 | 3567 |  |
| peak with file cache MiB (bounded by the limit of 4096) | 902 | 3475 | 3487 |  | 3544 | 4096 |  |
| kills for lack of memory | 0 | 0 | 0 | 0 | 0 | 0 | 0 |
| background merges finished before the disk was measured | yes | yes | yes |  | yes | yes |  |
| disk MiB, without write-ahead logs | 84.7 | 194.8 | 198.3 |  | 823.7 | 911.2 |  |
| the same, bytes an item | 971.3 | 2234.6 | 2274.0 |  | 9448.1 | 10451.8 |  |
| disk MiB, with write-ahead logs | 84.7 | 1735.3 | 1736.9 |  | 823.8 | 911.3 |  |
| disk by directory, MiB | manifest 0.3, parts 84.3 | data 192.8, logs 1.0, metadata 2.0, wal 1540.5 | data 196.2, logs 2.4, metadata 2.0, wal 1538.7 |  | db 7.4, mmdb 56.7, stream 816.4 | db 7.4, mmdb 56.7, stream 903.9 |  |
| s from start to ready, and to the right count, after the last restart | 0.26 + 0.12 | 0.45 + 0.13 | 0.23 + 0.11 |  | 2.41 + 0.11 | 2.52 + 0.11 |  |

Queries, ms to the last byte: median (least to greatest) of the timed requests [first request of the kind after the restart]. Where the stores had different numbers of requests, these are in the order of the columns.

| query | timed requests | NightsWatchDB | GreptimeDB | GreptimeDB, text index on message columns | OpenObserve | OpenObserve, text index on message columns |
|---|---|---|---|---|---|---|
| open_trace | 50 different | 1.7 (1.0 to 166.4) [2.5] | 6.1 (3.2 to 58.5) [9.1] | 5.0 (2.6 to 39.0) [7.1] | 9.7 (7.0 to 400.9) [12.0] | 10.6 (7.1 to 409.4) [15.4] |
| list_service | 11 different | 0.7 (0.5 to 0.9) [1.1] | 14.5 (12.8 to 17.1) [29.0] | 11.0 (10.3 to 13.6) [23.9] | 5.3 (5.1 to 6.1) [7.4] | 5.4 (5.0 to 6.4) [10.1] |
| list_error_model | 7 different | 1.5 (0.7 to 2.4) [0.8] | 19.2 (16.9 to 19.7) [22.4] | 13.9 (13.8 to 14.5) [20.0] | 5.4 (5.0 to 5.6) [6.5] | 5.6 (5.3 to 6.0) [6.6] |
| tokens_by_model | 1, 50 times | 3.2 (3.1 to 3.8) [3.8] | 14.5 (13.3 to 16.5) [20.4] | 11.2 (10.8 to 12.5) [16.2] | 5.8 (5.5 to 6.2) [5.6]; result cache off: 5.8 (5.5 to 7.8) | 6.4 (6.0 to 8.9) [5.4]; result cache off: 6.8 (5.9 to 7.9) |
| search_word | 50 different | 0.4 (0.3 to 0.8) [0.9] | scanned: 853.5 (675.5 to 1402.2) [1016.5] | 3460.2 (1542.6 to 3921.7) [3916.5] | scanned: 709.3 (614.2 to 1766.0) [704.6] | 3.2 (2.7 to 4.0) [3.8] |
| search_phrase | 50 different | 10.0 (0.9 to 99.2) [33.5] | scanned: 1139.0 (958.8 to 3715.9) [1367.7] | 4765.4 (347.4 to 5293.1) [4797.8] | scanned: 6735.0 (673.1 to 9820.9) [7314.6] | 1535.8 (15.6 to 5754.5) [2204.1] |
| search_id | 50 different | 0.3 (0.2 to 0.4) [0.3] | scanned: 1106.3 (825.7 to 6077.1) [823.5] | 207.5 (49.5 to 781.2) [220.5] | scanned: 7352.6 (6317.1 to 7413.4) [7347.8] | 4.6 (2.8 to 10.4) [6.1] |
| open_trace_sql | 49 different | no answer: see the notes |  |  |  |  |
| list_service_sql | 11 different | 4.5 (4.4 to 4.8) [5.9] |  |  |  |  |
| list_error_model_sql | 7 different | 4.4 (4.3 to 4.6) [4.7] |  |  |  |  |
| tokens_by_model_sql | 1, 50 times | 3.2 (3.1 to 3.5) [3.9] |  |  |  |  |
| search_word_sql | 14 different | 43276.7 (42393.9 to 43838.3) [42210.3] |  |  |  |  |
| search_phrase_sql | 14 different | 44241.1 (43890.6 to 44508.2) [44149.5] |  |  |  |  |
| search_id_sql | 14 different | 46314.5 (44272.7 to 47839.9) [44327.0] |  |  |  |  |
| search_word_matches_term | 50 different |  | scanned: 4235.8 (3675.6 to 5390.2) [4135.7] |  |  |  |
| search_phrase_matches_term | 50 different |  | scanned: 5470.0 (4712.5 to 5655.1) [5442.9] |  |  |  |
| search_id_matches_term | 50 different |  | scanned: 5508.1 (5397.1 to 5709.4) [5436.9] |  |  |  |

The same requests with the client's work of taking the reply apart, median ms.

| query | NightsWatchDB | GreptimeDB | GreptimeDB, text index on message columns | OpenObserve | OpenObserve, text index on message columns |
|---|---|---|---|---|---|
| open_trace | 4.3 | 8.4 | 6.8 | 13.2 | 14.6 |
| list_service | 0.9 | 14.6 | 11.1 | 5.3 | 5.5 |
| list_error_model | 1.8 | 19.3 | 14.0 | 5.5 | 5.7 |
| tokens_by_model | 3.2 | 14.5 | 11.2 | 5.9 | 6.4 |
| search_word | 0.6 | 853.6 | 3460.3 | 709.5 | 3.3 |
| search_phrase | 10.1 | 1139.1 | 4765.5 | 6735.1 | 1535.9 |
| search_id | 0.3 | 1106.3 | 207.6 | 7352.7 | 4.7 |
| open_trace_sql |  |  |  |  |  |
| list_service_sql | 4.5 |  |  |  |  |
| list_error_model_sql | 4.5 |  |  |  |  |
| tokens_by_model_sql | 3.2 |  |  |  |  |
| search_word_sql | 43276.9 |  |  |  |  |
| search_phrase_sql | 44241.2 |  |  |  |  |
| search_id_sql | 46314.6 |  |  |  |  |
| search_word_matches_term |  | 4235.8 |  |  |  |
| search_phrase_matches_term |  | 5470.2 |  |  |  |
| search_id_matches_term |  | 5508.1 |  |  |  |

Notes:

- open_trace, GreptimeDB, text index on message columns: hits and misses of its caches of results over the 51 requests: `index_result` 2 and 515.
- list_service, GreptimeDB: hits and misses of its caches of results over the 12 requests: `index_result` 1 and 934, `prefilter_result` 782 and 1016.
- list_service, GreptimeDB, text index on message columns: hits and misses of its caches of results over the 12 requests: `index_result` 1 and 961, `prefilter_result` 793 and 1025.
- tokens_by_model, GreptimeDB: hits and misses of its caches of results over the 51 requests: `index_result` 4250 and 85, `prefilter_result` 6000 and 120.
- tokens_by_model, GreptimeDB, text index on message columns: hits and misses of its caches of results over the 51 requests: `index_result` 4302 and 86, `prefilter_result` 5950 and 119.
- search_word, GreptimeDB, text index on message columns: right by the store's own rule; requests with the same rows as by the rule of the expected answers: 48 of 50.
- search_word, GreptimeDB, text index on message columns: hits and misses of its caches of results over the 51 requests: `index_result` 894 and 51690.
- search_word, OpenObserve, text index on message columns: right by the store's own rule; requests with the same rows as by the rule of the expected answers: 44 of 50.
- search_phrase, GreptimeDB, text index on message columns: right by the store's own rule; requests with the same rows as by the rule of the expected answers: 41 of 50.
- search_phrase, GreptimeDB, text index on message columns: hits and misses of its caches of results over the 51 requests: `index_result` 924 and 52632.
- search_id, GreptimeDB, text index on message columns: hits and misses of its caches of results over the 51 requests: `index_result` 918 and 52632.
- open_trace_sql, NightsWatchDB: request 50: the trace needs 91023538 bytes of state, over the limit of 67108864 (code 53200).
- search_word_matches_term, GreptimeDB: right by the store's own rule; requests with the same rows as by the rule of the expected answers: 48 of 50.
- search_phrase_matches_term, GreptimeDB: right by the store's own rule; requests with the same rows as by the rule of the expected answers: 41 of 50.

## narrow (run2)

|  | NightsWatchDB | GreptimeDB | GreptimeDB, log synced | OpenObserve | OpenObserve, log synced |
|---|---|---|---|---|---|
| items | 10,000,039 | 10,000,039 | 10,000,039 | 10,000,039 | 10,000,039 |
| load s, every request acknowledged | 247.81 | 154.29 | 221.78 | 198.71 | 212.92 |
| the same requests into a sink that only acknowledges, s | 20.24 | 20.89 | 20.89 | 20.24 | 20.24 |
| s from the last acknowledgement until the store counted every item | 0.2 (1 polls) | 0.1 (1 polls) | 0.1 (1 polls) | 0.1 (1 polls) | 0.1 (1 polls) |
| items a second, one request at a time | 40,353 | 64,814 | 45,091 | 50,325 | 46,966 |
| MiB of requests a second, before compression | 13.9 | 22.4 | 15.6 | 17.4 | 16.2 |
| CPU s, load | 45.7 | 164.1 | 152.9 | 210.3 | 215.2 |
| CPU s, load and settling | 48.1 | 164.9 |  | 241.3 |  |
| peak of the process's own memory MiB, load and settling | 519 | 1151 |  | 1116 |  |
| peak with file cache MiB (bounded by the limit of 4096) | 1146 | 3503 |  | 2588 |  |
| kills for lack of memory | 0 | 0 | 0 | 0 | 0 |
| background merges finished before the disk was measured | yes | yes |  | yes |  |
| disk MiB, without write-ahead logs | 413.3 | 445.0 |  | 891.0 |  |
| the same, bytes an item | 43.3 | 46.7 |  | 93.4 |  |
| disk MiB, with write-ahead logs | 413.3 | 1979.1 |  | 891.1 |  |
| disk by directory, MiB | manifest 0.5, parts 412.8 | data 443.0, logs 0.8, metadata 2.0, wal 1534.1 |  | db 7.4, mmdb 56.7, stream 883.6 |  |
| s from start to ready, and to the right count, after the last restart | 0.35 + 0.11 | 0.61 + 0.11 |  | 2.68 + 0.11 |  |

Queries, ms to the last byte: median (least to greatest) of the timed requests [first request of the kind after the restart]. Where the stores had different numbers of requests, these are in the order of the columns.

| query | timed requests | NightsWatchDB | GreptimeDB | OpenObserve |
|---|---|---|---|---|
| open_trace | 50 different | 0.6 (0.5 to 1.7) [1.6] | 8.1 (4.1 to 10.4) [10.5] | 10.5 (7.1 to 21.9) [20.1] |
| list_service | 11 different | 0.5 (0.4 to 1.0) [0.9] | 44.0 (22.7 to 49.9) [45.2] | 8.5 (8.2 to 9.1) [10.7] |
| list_error_model | 7 different | 1.2 (0.5 to 1.4) [0.6] | 262.3 (256.8 to 269.5) [271.8] | 153.9 (147.9 to 157.3) [160.7] |
| tokens_by_model | 1, 50 times | 290.6 (287.0 to 306.3) [287.2] | 340.7 (335.1 to 354.3) [393.0] | 99.9 (99.3 to 104.2) [96.6]; result cache off: 100.2 (99.4 to 109.8) |
| open_trace_sql | 50 different | 1.8 (1.6 to 2.5) [3.3] |  |  |
| list_service_sql | 11 different | 173.8 (165.1 to 181.1) [168.2] |  |  |
| list_error_model_sql | 7 different | 175.1 (169.3 to 179.2) [171.4] |  |  |
| tokens_by_model_sql | 1, 50 times | 95.2 (92.7 to 106.4) [94.2] |  |  |

The same requests with the client's work of taking the reply apart, median ms.

| query | NightsWatchDB | GreptimeDB | OpenObserve |
|---|---|---|---|
| open_trace | 0.6 | 8.4 | 10.5 |
| list_service | 0.7 | 44.0 | 8.6 |
| list_error_model | 1.3 | 262.4 | 154.0 |
| tokens_by_model | 290.6 | 340.7 | 99.9 |
| open_trace_sql | 1.8 |  |  |
| list_service_sql | 173.9 |  |  |
| list_error_model_sql | 175.2 |  |  |
| tokens_by_model_sql | 95.2 |  |  |

Notes:

- list_service, GreptimeDB: hits and misses of its caches of results over the 12 requests: `prefilter_result` 104 and 1130.
- tokens_by_model, GreptimeDB: hits and misses of its caches of results over the 51 requests: `index_result` 3000 and 60, `prefilter_result` 6200 and 124.

## logs (run2)

|  | NightsWatchDB | GreptimeDB | GreptimeDB, log synced | OpenObserve | OpenObserve, log synced |
|---|---|---|---|---|---|
| items | 5,060,388 | 5,060,388 | 5,060,388 | 5,060,388 | 5,060,388 |
| load s, every request acknowledged | 32.79 | 23.98 | 23.34 | 16.89 | 17.98 |
| the same requests into a sink that only acknowledges, s | 7.14 | 7.17 | 7.17 | 7.14 | 7.14 |
| s from the last acknowledgement until the store counted every item | 0.1 (1 polls) | 0.1 (1 polls) | 0.1 (1 polls) | 0.1 (1 polls) | 0.1 (1 polls) |
| items a second, one request at a time | 154,348 | 211,025 | 216,844 | 299,621 | 281,430 |
| MiB of requests a second, before compression | 20.3 | 27.7 | 28.5 | 39.4 | 37.0 |
| CPU s, load | 8.0 | 36.5 | 35.3 | 10.9 | 11.4 |
| CPU s, load and settling | 12.9 | 36.8 |  | 29.3 |  |
| peak of the process's own memory MiB, load and settling | 432 | 1239 |  | 817 |  |
| peak with file cache MiB (bounded by the limit of 4096) | 821 | 1776 |  | 1157 |  |
| kills for lack of memory | 0 | 0 | 0 | 0 | 0 |
| background merges finished before the disk was measured | yes | yes |  | yes |  |
| disk MiB, without write-ahead logs | 163.7 | 96.1 |  | 112.8 |  |
| the same, bytes an item | 33.9 | 19.9 |  | 23.4 |  |
| disk MiB, with write-ahead logs | 163.7 | 290.2 |  | 112.9 |  |
| disk by directory, MiB | manifest 0.5, parts 163.2 | data 94.1, metadata 2.0, wal 194.0 |  | db 7.3, mmdb 56.7, stream 105.5 |  |
| s from start to ready, and to the right count, after the last restart | 0.36 + 0.12 | 0.25 + 0.12 |  | 2.39 + 0.11 |  |

Queries, ms to the last byte: median (least to greatest) of the timed requests [first request of the kind after the restart]. Where the stores had different numbers of requests, these are in the order of the columns.

| query | timed requests | NightsWatchDB | GreptimeDB | OpenObserve |
|---|---|---|---|---|
| logs_newest | 1, 50 times | 0.5 (0.4 to 0.8) [1.0] | 11.8 (5.1 to 13.4) [18.1] | 0.6 (0.4 to 4.0) [6.4]; result cache off: 3.0 (2.6 to 4.5) |
| logs_service | 16 different | 5.7 (0.5 to 18.5) [2.0] | 5.2 (3.5 to 12.8) [14.0] | 4.6 (3.2 to 6.6) [5.5] |
| logs_errors | 1, 50 times | 1.6 (1.6 to 1.9) [1.8] | 35.1 (33.4 to 38.0) [39.1] | 0.5 (0.5 to 0.8) [4.6]; result cache off: 3.9 (3.6 to 4.8) |
| logs_trace | 50 different | 1.9 (1.1 to 5.2) [3.0] | 4.0 (2.7 to 5.1) [4.1] | 3.7 (2.5 to 4.7) [4.8] |
| logs_word | 50 different | 8.9 (0.5 to 31.2) [0.6] | 19.5 (5.7 to 214.8) [10.2] | 5.7 (2.8 to 10.3) [3.0] |
| logs_phrase | 50 different | 13.6 (0.5 to 22.3) [13.4] | 253.4 (12.9 to 272.9) [268.9] | 12.3 (11.6 to 14.5) [12.3] |
| logs_id | 50 different | 1.9 (0.7 to 5.5) [8.5] | 15.7 (7.9 to 41.9) [16.7] | 7.8 (6.6 to 10.6) [9.5] |
| logs_page10 | 1, 50 times | 1.2 (1.1 to 1.4) [1.2] | 11.2 (10.4 to 12.9) [10.9] | 3.9 (3.7 to 4.3) [4.4]; result cache off: 3.6 (3.5 to 4.0) |
| logs_newest_sql | 1, 50 times | 3860.1 (3710.3 to 4051.8) [3727.3] |  |  |
| logs_service_sql | 16 different | 4056.9 (4047.7 to 4075.3) [4044.0] |  |  |
| logs_errors_sql | 1, 50 times | 4074.5 (4043.9 to 4145.5) [4079.5] |  |  |
| logs_trace_sql | 50 different | 4040.5 (4004.2 to 4099.9) [4080.8] |  |  |
| logs_word_sql | 50 different | 4085.8 (4029.6 to 4155.8) [4076.5] |  |  |
| logs_phrase_sql | 50 different | 4106.3 (4035.8 to 4136.3) [4075.3] |  |  |
| logs_id_sql | 50 different | 4106.6 (4026.6 to 4131.0) [4085.7] |  |  |
| logs_page10_sql | 1, 50 times | 4058.6 (4023.3 to 4075.7) [4065.5] |  |  |
| logs_word_regex | 50 different |  |  | scanned: 14.3 (4.6 to 49.7) [6.0] |
| logs_phrase_regex | 50 different |  |  | scanned: 11.4 (9.2 to 16.7) [11.5] |

The same requests with the client's work of taking the reply apart, median ms.

| query | NightsWatchDB | GreptimeDB | OpenObserve |
|---|---|---|---|
| logs_newest | 1.1 | 12.1 | 1.0 |
| logs_service | 6.6 | 5.3 | 5.0 |
| logs_errors | 2.3 | 35.4 | 1.0 |
| logs_trace | 2.0 | 4.0 | 3.8 |
| logs_word | 9.6 | 19.9 | 6.3 |
| logs_phrase | 14.3 | 253.5 | 12.8 |
| logs_id | 1.9 | 15.7 | 7.8 |
| logs_page10 | 1.9 | 11.4 | 4.4 |
| logs_newest_sql | 3860.3 |  |  |
| logs_service_sql | 4057.1 |  |  |
| logs_errors_sql | 4074.6 |  |  |
| logs_trace_sql | 4040.6 |  |  |
| logs_word_sql | 4086.0 |  |  |
| logs_phrase_sql | 4106.4 |  |  |
| logs_id_sql | 4106.6 |  |  |
| logs_page10_sql | 4058.7 |  |  |
| logs_word_regex |  |  | 14.8 |
| logs_phrase_regex |  |  | 12.0 |

Notes:

- logs_newest, OpenObserve: 49 of 50 timed requests answered from its result cache.
- logs_errors, GreptimeDB: hits and misses of its caches of results over the 51 requests: `prefilter_result` 350 and 7.
- logs_errors, OpenObserve: 50 of 50 timed requests answered from its result cache.
- logs_page10, GreptimeDB: hits and misses of its caches of results over the 51 requests: `prefilter_result` 100 and 2.

## metrics (run2)

|  | NightsWatchDB | GreptimeDB | GreptimeDB, log synced | OpenObserve |
|---|---|---|---|---|
| items | 14,434,560 | 14,434,560 | 14,434,560 | 14,434,560 |
| load s, every request acknowledged | 98.71 | 46.80 | 49.11 | 31.86 |
| the same requests into a sink that only acknowledges, s | 8.18 | 8.29 | 8.29 | 8.18 |
| s from the last acknowledgement until the store counted every item | 3.2 (1 polls) | 0.3 (1 polls) | 0.4 (1 polls) | 0.4 (1 polls) |
| items a second, one request at a time | 146,235 | 308,462 | 293,895 | 453,085 |
| MiB of requests a second, before compression | 10.4 | 22.0 | 21.0 | 32.3 |
| CPU s, load | 24.9 | 49.7 | 50.1 | 36.8 |
| CPU s, load and settling | 27.7 | 50.4 |  | 54.3 |
| peak of the process's own memory MiB, load and settling | 406 | 688 |  | 1293 |
| peak with file cache MiB (bounded by the limit of 4096) | 583 | 1402 |  | 2002 |
| kills for lack of memory | 0 | 0 | 0 | 0 |
| background merges finished before the disk was measured | yes | yes |  | yes |
| disk MiB, without write-ahead logs | 39.6 | 95.3 |  | 225.4 |
| the same, bytes an item | 2.9 | 6.9 |  | 16.4 |
| disk MiB, with write-ahead logs | 39.6 | 545.4 |  | 225.5 |
| disk by directory, MiB | manifest 0.1, parts 39.5 | data 93.2, logs 0.1, metadata 2.0, wal 450.1 |  | db 8.0, mmdb 56.7, stream 217.4 |
| s from start to ready, and to the right count, after the last restart | 0.2 + 2.23 | 0.25 + 0.34 |  | 2.44 + 0.24 |

Queries, ms to the last byte: median (least to greatest) of the timed requests [first request of the kind after the restart]. Where the stores had different numbers of requests, these are in the order of the columns.

| query | timed requests | NightsWatchDB | GreptimeDB | OpenObserve |
|---|---|---|---|---|
| metrics_list | 1, 50 times | 0.1 (0.1 to 0.2) [0.3] | 0.7 (0.7 to 1.0) [2.3] | 0.2 (0.1 to 0.3) [0.3] |
| metrics_series | 1, 50 times | 2.3 (2.3 to 2.5) [3.2] | 0.9 (0.8 to 1.2) [2.6] | 3.8 (3.2 to 4.9) [6.6]; result cache off: 4.0 (3.2 to 4.9) |
| metrics_last | 50 different | 5.8 (5.2 to 9.8) [6.0] | 43.8 (39.5 to 52.0) [43.2] | 32.1 (24.0 to 40.3) [34.3] |
| metrics_rate | 50 different | 7.5 (4.3 to 8.5) [8.1] | 10.7 (8.9 to 17.5) [11.5] | 9.7 (8.9 to 11.1) [10.9] |
| metrics_quantile | 50 different | 1.0 (0.8 to 1.8) [1.1] | 6.8 (6.1 to 8.0) [7.4] | 10.1 (9.1 to 14.4) [10.2] |
| metrics_exemplars | 50 different | 0.6 (0.5 to 0.9) [0.7] | not expressible | 3.0 (2.5 to 3.9) [3.6] |
| metrics_list_sql | 1, 50 times | 63.1 (61.8 to 70.2) [64.3] |  |  |
| metrics_series_sql | 1, 50 times | 65.0 (63.2 to 69.3) [64.3] |  |  |
| metrics_last_sql | 50 different | 318.4 (237.2 to 426.2) [289.2] |  |  |
| metrics_rate_sql | 50 different | 343.1 (250.4 to 382.9) [348.5] |  |  |
| metrics_quantile_sql | 50 different | 268.3 (250.6 to 353.7) [259.2] |  |  |
| metrics_exemplars_sql | 50 different | 92.9 (79.1 to 107.1) [85.3] |  |  |
| metrics_last_range | 50 different |  | 43.4 (31.4 to 47.9) [44.3] |  |
| metrics_last_promql | 50 different |  | 8.8 (7.7 to 14.0) [10.2] | 4.6 (3.1 to 5.8) [7.7]; result cache off: 4.9 (4.3 to 8.8) |
| metrics_rate_promql | 50 different |  | 9.9 (9.4 to 12.5) [9.9] | 2.8 (2.0 to 3.5) [3.8]; result cache off: 2.9 (2.4 to 3.5) |
| metrics_quantile_promql | 50 different |  | 5.9 (5.3 to 6.9) [6.2] | 2.1 (1.7 to 2.8) [2.9]; result cache off: 1.8 (1.5 to 2.3) |

The same requests with the client's work of taking the reply apart, median ms.

| query | NightsWatchDB | GreptimeDB | OpenObserve |
|---|---|---|---|
| metrics_list | 0.1 | 0.7 | 0.4 |
| metrics_series | 2.4 | 0.9 | 3.8 |
| metrics_last | 5.9 | 43.8 | 32.2 |
| metrics_rate | 8.3 | 11.6 | 11.6 |
| metrics_quantile | 1.2 | 9.2 | 15.7 |
| metrics_exemplars | 0.7 |  | 3.2 |
| metrics_list_sql | 63.1 |  |  |
| metrics_series_sql | 65.0 |  |  |
| metrics_last_sql | 318.4 |  |  |
| metrics_rate_sql | 344.0 |  |  |
| metrics_quantile_sql | 270.5 |  |  |
| metrics_exemplars_sql | 93.1 |  |  |
| metrics_last_range |  | 43.4 |  |
| metrics_last_promql |  | 8.9 | 4.7 |
| metrics_rate_promql |  | 11.1 | 4.0 |
| metrics_quantile_promql |  | 6.2 | 2.4 |

Notes:

- metrics_series, GreptimeDB: hits and misses of its caches of results over the 51 requests: `index_result` 10 and 0, `prefilter_result` 5 and 0, `range_result` 7450 and 149.
- metrics_last, GreptimeDB: hits and misses of its caches of results over the 51 requests: `index_result` 55 and 55, `prefilter_result` 193 and 386.
- metrics_rate, GreptimeDB: hits and misses of its caches of results over the 51 requests: `index_result` 53 and 61, `prefilter_result` 265 and 590.
- metrics_quantile, GreptimeDB: hits and misses of its caches of results over the 51 requests: `index_result` 55 and 65, `prefilter_result` 64 and 146.
- metrics_exemplars, GreptimeDB: the OTLP metrics mapping keeps no exemplars: no table or column of the loaded data holds them.
- metrics_last_range, GreptimeDB: hits and misses of its caches of results over the 51 requests: `index_result` 110 and 0, `prefilter_result` 579 and 0.
- metrics_last_promql, GreptimeDB: hits and misses of its caches of results over the 51 requests: `index_result` 55 and 55, `prefilter_result` 386 and 193.
- metrics_rate_promql, GreptimeDB: right by the store's own rule; values within 0.1 % as by the rule of the expected answers: 114000 of 114000, largest relative difference 0.00017.
- metrics_rate_promql, GreptimeDB: hits and misses of its caches of results over the 51 requests: `index_result` 56 and 56, `prefilter_result` 560 and 280.
- metrics_rate_promql, OpenObserve: right by the store's own rule; values within 0.1 % as by the rule of the expected answers: 114000 of 114000, largest relative difference 0.00017.
- metrics_quantile_promql, GreptimeDB: hits and misses of its caches of results over the 51 requests: `index_result` 59 and 59, `prefilter_result` 138 and 69.

Read with the tables:

1. One laptop, inside Docker's Linux virtual machine. Each store ran alone, as one node, in a container held to a quota of 2 CPUs and to 4 GiB; the client ran without a limit on the same machine. The machine, its load and the order of the runs are in `versions.txt`, `phases.jsonl` and `order.tsv`.
2. Each store ran with its documented single-node defaults. Everything that was changed is in the table of settings in SPEC.md. No partition, block size, cache size or schema was set for any of them, and no index except in the columns that say so.
3. The data is generated, not real, and was sent as the same OTLP requests to all three, one request at a time, compressed with gzip; GreptimeDB takes them over HTTP, the others over gRPC.
4. Load time runs until every request was acknowledged. It is not an ingest rate: the requests came one at a time, and the row of the sink shows how much of the time the client needs by itself (measured once for a set and a transport, and shown for every run). NightsWatchDB syncs its log before it acknowledges; the two others by default do not, so their acknowledgement promises less. The columns "log synced" are with that sync. Such a run ends when the load is counted, and its other cells are empty. For the metrics of OpenObserve 1.3.0 no setting that does it was found.
5. Storage work is not in the load time to the same degree: NightsWatchDB writes and merges parts while it loads, the others write their files when a buffer is full or when the harness asks for it afterwards. The CPU row for load and settling covers all of it, with the quiet waits, in which a store still uses a little. The CPU that a store uses while it starts or stops, and for the work it does by itself after a start, is in no row. OpenObserve's work after the load runs at shorter intervals than by default, so sooner than it would by itself.
6. Memory is the process's own (anonymous) memory, the largest of one sample a second, cut to whole MiB. The two others size their caches from the limit of 4 GiB, so it is what they use when given that much, not the least they need. The row with file cache is bounded by the limit and says little about need.
7. Disk is the allocated size of the data directory after the store was quiet: GreptimeDB flushed by command and with no compaction in flight, OpenObserve flushed by its request, its files in storage, merged hour by hour, and the replaced files deleted, by its own jobs at other times than by default (the settings are in SPEC.md). It includes each store's own metadata; OpenObserve's small helper stream of trace times is not merged (its size is in `merge.txt`). GreptimeDB keeps files of its write-ahead log for reuse (its purge threshold is 1 GiB); the row without write-ahead logs leaves them out, which favours it.
8. Query times are taken in the client, from sending the request to the last byte of the reply, on a store that was started again and had come to rest, with the file cache of the virtual machine warm, which the 4 GiB do not bound. A figure is the median (least to greatest) of N requests that the store had not seen before. A kind with one request repeats it N times. In brackets: the first request of the kind after the restart; the count of all rows and the kinds above it came before.
9. OpenObserve answers a repeated request from its result cache. For kinds with one request, and for PromQL, whose cache serves overlapping ranges, the second figure is with that cache off for the request. GreptimeDB keeps parts of an answer by condition (the rows of a scan, the rows that an index or a filter selects); the notes give its own count of hits. The rows of second forms (`*_sql`, `*_regex`, `*_matches_term`, `*_range`, `*_promql`) come after all others and ask for the same words, traces and ranges, which a store may by then hold in a cache.
10. Every answer was checked, in the run that was timed, against an answer computed from the requests by this project's rules for a word, a rate, a quantile and a page. The other stores were asked in SQL written to follow those rules. Their own functions (PromQL, range SQL, their text search) are in rows of their own, or marked, where they answer by slightly different rules; the notes say how far they agree, and SPEC.md why they cannot agree fully.
11. Search in span text: NightsWatchDB always builds a word index. The two others do not index these columns by default and scanned them with a regular expression for whole words (OpenObserve's function for a part of a text also finds a word inside longer ones, which is another question, and was not timed); the columns "text index on message columns" are with their index turned on, with its default options, and asked through the store's own search function. GreptimeDB's was built after the load and is asked with six searches, one for each column. It is one Bloom filter for each 10,240 rows: it skips blocks that do not hold a word, so it helps for a rare one (`search_id`, `logs_id`) and not for one in every block (`search_word`, `logs_word`). A span here holds about 90 KB of text and one filter covers most of a file; the finer filters (`granularity`) and the other index backend (`tantivy`) that its documentation offers were not tried.
12. Trace lists: NightsWatchDB keeps a row for each trace and lists traces from it. The SQL that the other two were sent finds them among the spans; OpenObserve's stream of trace times and both stores' own trace interfaces were not used. That is a difference of design, not of speed at the same work.
13. NightsWatchDB is asked over its HTTP API. Its rows `*_sql` are the like of the SQL that the others are asked.
14. Metric list: only NightsWatchDB applies the time range. Exemplars: GreptimeDB keeps none; OpenObserve knows an exemplar's own time and not its point's, so its range means something slightly different.
15. What the other two do that NightsWatchDB does not (clustering, PromQL, alerting, dashboards, users; release 0.1.0 has no access control at all) is not in any number.
16. One generated workload on one machine: a comparison of defaults, not a ranking. Raw results, every query text and the script are in `experiments/expG/`; a run also writes the stores' logs there.
