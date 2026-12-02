-- 1_newest_plain
SELECT * FROM otel_logs WHERE Timestamp >= fromUnixTimestamp64Nano(toInt64(1767225600000000000)) AND Timestamp < fromUnixTimestamp64Nano(toInt64(1767315600000000000)) ORDER BY Timestamp DESC LIMIT 100;

-- 1_newest_pkorder
SELECT * FROM otel_logs WHERE Timestamp >= fromUnixTimestamp64Nano(toInt64(1767225600000000000)) AND Timestamp < fromUnixTimestamp64Nano(toInt64(1767315600000000000)) ORDER BY toStartOfFiveMinutes(Timestamp) DESC, Timestamp DESC LIMIT 100;

-- 2_service_plain
SELECT * FROM otel_logs WHERE Timestamp >= fromUnixTimestamp64Nano(toInt64(1767225600000000000)) AND Timestamp < fromUnixTimestamp64Nano(toInt64(1767315600000000000)) AND ServiceName = 'sales-copilot' ORDER BY Timestamp DESC LIMIT 100;

-- 2_service_pkorder
SELECT * FROM otel_logs WHERE Timestamp >= fromUnixTimestamp64Nano(toInt64(1767225600000000000)) AND Timestamp < fromUnixTimestamp64Nano(toInt64(1767315600000000000)) AND ServiceName = 'sales-copilot' ORDER BY toStartOfFiveMinutes(Timestamp) DESC, Timestamp DESC LIMIT 100;

-- 3_errors_plain
SELECT * FROM otel_logs WHERE Timestamp >= fromUnixTimestamp64Nano(toInt64(1767225600000000000)) AND Timestamp < fromUnixTimestamp64Nano(toInt64(1767315600000000000)) AND SeverityNumber >= 17 ORDER BY Timestamp DESC LIMIT 100;

-- 3_errors_pkorder
SELECT * FROM otel_logs WHERE Timestamp >= fromUnixTimestamp64Nano(toInt64(1767225600000000000)) AND Timestamp < fromUnixTimestamp64Nano(toInt64(1767315600000000000)) AND SeverityNumber >= 17 ORDER BY toStartOfFiveMinutes(Timestamp) DESC, Timestamp DESC LIMIT 100;

-- 4_trace
SELECT * FROM otel_logs WHERE Timestamp >= fromUnixTimestamp64Nano(toInt64(1767225600000000000)) AND Timestamp < fromUnixTimestamp64Nano(toInt64(1767315600000000000)) AND TraceId = 'e0cb9be709df61cace697560442c007e' ORDER BY Timestamp DESC LIMIT 100;
SELECT * FROM otel_logs WHERE Timestamp >= fromUnixTimestamp64Nano(toInt64(1767225600000000000)) AND Timestamp < fromUnixTimestamp64Nano(toInt64(1767315600000000000)) AND TraceId = '1f5800d20d55fe7152d4306c634c564f' ORDER BY Timestamp DESC LIMIT 100;
SELECT * FROM otel_logs WHERE Timestamp >= fromUnixTimestamp64Nano(toInt64(1767225600000000000)) AND Timestamp < fromUnixTimestamp64Nano(toInt64(1767315600000000000)) AND TraceId = '09a755120e9baec6d251fdc01c3e12fd' ORDER BY Timestamp DESC LIMIT 100;
SELECT * FROM otel_logs WHERE Timestamp >= fromUnixTimestamp64Nano(toInt64(1767225600000000000)) AND Timestamp < fromUnixTimestamp64Nano(toInt64(1767315600000000000)) AND TraceId = '0205d7fef000c597f4af51be452410f5' ORDER BY Timestamp DESC LIMIT 100;
SELECT * FROM otel_logs WHERE Timestamp >= fromUnixTimestamp64Nano(toInt64(1767225600000000000)) AND Timestamp < fromUnixTimestamp64Nano(toInt64(1767315600000000000)) AND TraceId = '1fb58cfa5f50848ebf37556bf5221c38' ORDER BY Timestamp DESC LIMIT 100;

-- 5_word_index
SELECT * FROM otel_logs WHERE Timestamp >= fromUnixTimestamp64Nano(toInt64(1767225600000000000)) AND Timestamp < fromUnixTimestamp64Nano(toInt64(1767315600000000000)) AND hasToken(lower(Body), 'order') ORDER BY Timestamp DESC LIMIT 100;

-- 5_word_ilike
SELECT * FROM otel_logs WHERE Timestamp >= fromUnixTimestamp64Nano(toInt64(1767225600000000000)) AND Timestamp < fromUnixTimestamp64Nano(toInt64(1767315600000000000)) AND Body ILIKE '%order%' ORDER BY Timestamp DESC LIMIT 100;

-- 6_phrase_hasphrase
SELECT * FROM otel_logs WHERE Timestamp >= fromUnixTimestamp64Nano(toInt64(1767225600000000000)) AND Timestamp < fromUnixTimestamp64Nano(toInt64(1767315600000000000)) AND hasPhrase(lower(Body), 'scheduler request') ORDER BY Timestamp DESC LIMIT 100;

-- 6_phrase_tokens_match
SELECT * FROM otel_logs WHERE Timestamp >= fromUnixTimestamp64Nano(toInt64(1767225600000000000)) AND Timestamp < fromUnixTimestamp64Nano(toInt64(1767315600000000000)) AND hasAllTokens(lower(Body), ['scheduler', 'request']) AND match(Body, '(^|[^[:alnum:]])scheduler[^[:alnum:]]+request($|[^[:alnum:]])') ORDER BY Timestamp DESC LIMIT 100;

-- 6_phrase_ilike
SELECT * FROM otel_logs WHERE Timestamp >= fromUnixTimestamp64Nano(toInt64(1767225600000000000)) AND Timestamp < fromUnixTimestamp64Nano(toInt64(1767315600000000000)) AND Body ILIKE '%scheduler request%' ORDER BY Timestamp DESC LIMIT 100;

-- 7_page10_offset_plain
SELECT * FROM otel_logs WHERE Timestamp >= fromUnixTimestamp64Nano(toInt64(1767225600000000000)) AND Timestamp < fromUnixTimestamp64Nano(toInt64(1767315600000000000)) ORDER BY Timestamp DESC LIMIT 100 OFFSET 900;

-- 7_page10_offset_pkorder
SELECT * FROM otel_logs WHERE Timestamp >= fromUnixTimestamp64Nano(toInt64(1767225600000000000)) AND Timestamp < fromUnixTimestamp64Nano(toInt64(1767315600000000000)) ORDER BY toStartOfFiveMinutes(Timestamp) DESC, Timestamp DESC LIMIT 100 OFFSET 900;

-- 7_page10_keyset
SELECT * FROM otel_logs WHERE Timestamp >= fromUnixTimestamp64Nano(toInt64(1767225600000000000)) AND Timestamp < fromUnixTimestamp64Nano(toInt64(1767315600000000000)) AND Timestamp < fromUnixTimestamp64Nano(toInt64(1767311783919024620)) ORDER BY Timestamp DESC LIMIT 100;

