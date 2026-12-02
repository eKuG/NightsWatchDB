-- 1 newest 100
SELECT * FROM otel.otel_logs ORDER BY timestamp DESC LIMIT 100;
-- 1 newest 100, ALLOW FILTERING
SELECT * FROM otel.otel_logs ORDER BY timestamp DESC LIMIT 100 ALLOW FILTERING;
-- 2 one service
SELECT * FROM otel.otel_logs WHERE resourceattributes['service.name'] = 'billing-svc' ORDER BY timestamp DESC LIMIT 100;
-- 2 one service, no ORDER BY, ALLOW FILTERING
SELECT spanid, severitynumber, timestamp FROM otel.otel_logs WHERE resourceattributes['service.name'] = 'billing-svc' LIMIT 100 ALLOW FILTERING;
-- 3 severity >= 17
SELECT * FROM otel.otel_logs WHERE severitynumber >= 17 ORDER BY timestamp DESC LIMIT 100;
-- 3 severity >= 17, no ORDER BY, ALLOW FILTERING
SELECT spanid, severitynumber, timestamp FROM otel.otel_logs WHERE severitynumber >= 17 LIMIT 100 ALLOW FILTERING;
-- 4 one trace
SELECT * FROM otel.otel_logs WHERE traceid = '1f5800d20d55fe7152d4306c634c564f' ORDER BY timestamp DESC LIMIT 100;
-- 4 one trace, no ORDER BY, ALLOW FILTERING
SELECT spanid, severitynumber, timestamp FROM otel.otel_logs WHERE traceid = '1f5800d20d55fe7152d4306c634c564f' LIMIT 100 ALLOW FILTERING;
-- 4 one trace, rows it holds (count)
SELECT count(*) FROM otel.otel_logs WHERE traceid = '1f5800d20d55fe7152d4306c634c564f' ALLOW FILTERING;
-- 5 a word
SELECT * FROM otel.otel_logs WHERE body LIKE '%latest%' ORDER BY timestamp DESC LIMIT 100;
-- 5 a word, no ORDER BY, ALLOW FILTERING
SELECT * FROM otel.otel_logs WHERE body LIKE '%latest%' LIMIT 100 ALLOW FILTERING;
-- 5 a word, CONTAINS
SELECT * FROM otel.otel_logs WHERE body CONTAINS 'latest' LIMIT 100 ALLOW FILTERING;
-- 6 a phrase
SELECT * FROM otel.otel_logs WHERE body LIKE '%ledger updated%' ORDER BY timestamp DESC LIMIT 100;
-- 6 a phrase, ALLOW FILTERING
SELECT * FROM otel.otel_logs WHERE body LIKE '%ledger updated%' LIMIT 100 ALLOW FILTERING;
-- 7 tenth page (OFFSET)
SELECT * FROM otel.otel_logs ORDER BY timestamp DESC LIMIT 100 OFFSET 900;
-- 7 tenth page (OFFSET, no ORDER BY)
SELECT * FROM otel.otel_logs LIMIT 100 OFFSET 900;
-- indexes on the table
SELECT index_name, kind, options FROM system_schema.indexes WHERE keyspace_name = 'otel';
