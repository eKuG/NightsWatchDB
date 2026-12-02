-- 0_bind_only
SELECT * FROM logs WHERE false LIMIT 100;

-- 1_newest
SELECT * FROM logs WHERE ts >= to_timestamp(1767225600) AND ts < to_timestamp(1767315600) ORDER BY ts DESC LIMIT 100;

-- 2_service
SELECT * FROM logs WHERE ts >= to_timestamp(1767225600) AND ts < to_timestamp(1767315600) AND service_name = 'sales-copilot' ORDER BY ts DESC LIMIT 100;

-- 3_errors
SELECT * FROM logs WHERE ts >= to_timestamp(1767225600) AND ts < to_timestamp(1767315600) AND severity_number >= 17 ORDER BY ts DESC LIMIT 100;

-- 4_trace
SELECT * FROM logs WHERE ts >= to_timestamp(1767225600) AND ts < to_timestamp(1767315600) AND trace_id = unhex('e0cb9be709df61cace697560442c007e') ORDER BY ts DESC LIMIT 100;
SELECT * FROM logs WHERE ts >= to_timestamp(1767225600) AND ts < to_timestamp(1767315600) AND trace_id = unhex('1f5800d20d55fe7152d4306c634c564f') ORDER BY ts DESC LIMIT 100;
SELECT * FROM logs WHERE ts >= to_timestamp(1767225600) AND ts < to_timestamp(1767315600) AND trace_id = unhex('09a755120e9baec6d251fdc01c3e12fd') ORDER BY ts DESC LIMIT 100;
SELECT * FROM logs WHERE ts >= to_timestamp(1767225600) AND ts < to_timestamp(1767315600) AND trace_id = unhex('0205d7fef000c597f4af51be452410f5') ORDER BY ts DESC LIMIT 100;
SELECT * FROM logs WHERE ts >= to_timestamp(1767225600) AND ts < to_timestamp(1767315600) AND trace_id = unhex('1fb58cfa5f50848ebf37556bf5221c38') ORDER BY ts DESC LIMIT 100;

-- 5_word_regex
SELECT * FROM logs WHERE ts >= to_timestamp(1767225600) AND ts < to_timestamp(1767315600) AND regexp_matches(lower(body), '(^|[^a-z0-9])order($|[^a-z0-9])') ORDER BY ts DESC LIMIT 100;

-- 5_word_ilike
SELECT * FROM logs WHERE ts >= to_timestamp(1767225600) AND ts < to_timestamp(1767315600) AND body ILIKE '%order%' ORDER BY ts DESC LIMIT 100;

-- 6_phrase_regex
SELECT * FROM logs WHERE ts >= to_timestamp(1767225600) AND ts < to_timestamp(1767315600) AND regexp_matches(lower(body), '(^|[^a-z0-9])scheduler[^a-z0-9]+request($|[^a-z0-9])') ORDER BY ts DESC LIMIT 100;

-- 6_phrase_ilike
SELECT * FROM logs WHERE ts >= to_timestamp(1767225600) AND ts < to_timestamp(1767315600) AND body ILIKE '%scheduler request%' ORDER BY ts DESC LIMIT 100;

-- 7_page10_offset
SELECT * FROM logs WHERE ts >= to_timestamp(1767225600) AND ts < to_timestamp(1767315600) ORDER BY ts DESC LIMIT 100 OFFSET 900;

-- 7_page10_keyset
SELECT * FROM logs WHERE ts >= to_timestamp(1767225600) AND ts < to_timestamp(1767315600) AND ts < make_timestamp(1767311783919024) ORDER BY ts DESC LIMIT 100;

-- pq_0_bind_only
SELECT * FROM logs_pq WHERE false LIMIT 100;

-- pq_1_newest
SELECT * FROM logs_pq WHERE ts >= to_timestamp(1767225600) AND ts < to_timestamp(1767315600) ORDER BY ts DESC LIMIT 100;

-- pq_2_service
SELECT * FROM logs_pq WHERE ts >= to_timestamp(1767225600) AND ts < to_timestamp(1767315600) AND service_name = 'sales-copilot' ORDER BY ts DESC LIMIT 100;

-- pq_3_errors
SELECT * FROM logs_pq WHERE ts >= to_timestamp(1767225600) AND ts < to_timestamp(1767315600) AND severity_number >= 17 ORDER BY ts DESC LIMIT 100;

-- pq_4_trace
SELECT * FROM logs_pq WHERE ts >= to_timestamp(1767225600) AND ts < to_timestamp(1767315600) AND trace_id = unhex('e0cb9be709df61cace697560442c007e') ORDER BY ts DESC LIMIT 100;
SELECT * FROM logs_pq WHERE ts >= to_timestamp(1767225600) AND ts < to_timestamp(1767315600) AND trace_id = unhex('1f5800d20d55fe7152d4306c634c564f') ORDER BY ts DESC LIMIT 100;
SELECT * FROM logs_pq WHERE ts >= to_timestamp(1767225600) AND ts < to_timestamp(1767315600) AND trace_id = unhex('09a755120e9baec6d251fdc01c3e12fd') ORDER BY ts DESC LIMIT 100;
SELECT * FROM logs_pq WHERE ts >= to_timestamp(1767225600) AND ts < to_timestamp(1767315600) AND trace_id = unhex('0205d7fef000c597f4af51be452410f5') ORDER BY ts DESC LIMIT 100;
SELECT * FROM logs_pq WHERE ts >= to_timestamp(1767225600) AND ts < to_timestamp(1767315600) AND trace_id = unhex('1fb58cfa5f50848ebf37556bf5221c38') ORDER BY ts DESC LIMIT 100;

-- pq_5_word_regex
SELECT * FROM logs_pq WHERE ts >= to_timestamp(1767225600) AND ts < to_timestamp(1767315600) AND regexp_matches(lower(body), '(^|[^a-z0-9])order($|[^a-z0-9])') ORDER BY ts DESC LIMIT 100;

-- pq_5_word_ilike
SELECT * FROM logs_pq WHERE ts >= to_timestamp(1767225600) AND ts < to_timestamp(1767315600) AND body ILIKE '%order%' ORDER BY ts DESC LIMIT 100;

-- pq_6_phrase_regex
SELECT * FROM logs_pq WHERE ts >= to_timestamp(1767225600) AND ts < to_timestamp(1767315600) AND regexp_matches(lower(body), '(^|[^a-z0-9])scheduler[^a-z0-9]+request($|[^a-z0-9])') ORDER BY ts DESC LIMIT 100;

-- pq_6_phrase_ilike
SELECT * FROM logs_pq WHERE ts >= to_timestamp(1767225600) AND ts < to_timestamp(1767315600) AND body ILIKE '%scheduler request%' ORDER BY ts DESC LIMIT 100;

-- pq_7_page10_offset
SELECT * FROM logs_pq WHERE ts >= to_timestamp(1767225600) AND ts < to_timestamp(1767315600) ORDER BY ts DESC LIMIT 100 OFFSET 900;

-- pq_7_page10_keyset
SELECT * FROM logs_pq WHERE ts >= to_timestamp(1767225600) AND ts < to_timestamp(1767315600) AND ts < make_timestamp(1767311783919024) ORDER BY ts DESC LIMIT 100;

