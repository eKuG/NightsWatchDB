// What each store is asked. Kinds have the same name and the same order in
// every store; second forms of a question follow the main ones.
package main

import (
	"fmt"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"time"
)

const hourNs, fiveNs = 3600 * second, 300 * second

func i64(v int64) string { return strconv.FormatInt(v, 10) }

// wordRegex is the pattern for a word, or two words in a row, in raw text that
// may be JSON. As in the expected answers, a letter, a digit or any character
// outside ASCII beside a word makes it another word; an escape such as \n or
// \u001b is one character that is none of these. The classes list the ASCII
// characters that part words, and only the words ignore case: a class over all of
// Unicode that ignores case can mean the same, but it is many times slower to
// compile, which a store does for each request.
func wordRegex(phrase string) string {
	const other = "[\\x00-/:-@\\[\\]-`{-\\x7f]"
	const escape = `\\([^u]|u[0-9a-fA-F]{4})`
	return `(^|` + other + `|(^|[^\\])(\\\\)*` + escape + `)(?i:` +
		strings.Join(strings.Fields(phrase), `)(`+other+`|`+escape+`)+(?i:`) + ")($|[\\x00-/:-@\\[-`{-\\x7f])"
}

func byKey(x map[string]string, k string) string { return x[k] }

// second marks another form of the question kind.
func (x q) form(suffix string) q {
	x.want = x.kind
	x.kind, x.second = x.kind+suffix, true
	return x
}

// by sets the expected answers of a store that answers by its own rule.
func (x q) by(want, main string) q {
	x.want, x.main = want, main
	return x
}

// ---- NightsWatchDB: its HTTP API, and SQL as the second form ----

func (s *store) nwdb(set string) {
	p := s.ref.Params
	span := "from=" + i64(p.FromNs) + "&to=" + i64(p.ToNs)
	start, one := timeOf("start_ns", 1000), once
	switch set {
	case "traces", "narrow":
		s.list = append(s.list, s.get("open_trace", len(p.TraceIDs), func(i int) string { return "/api/v1/traces/" + p.TraceIDs[i] },
			func(b []byte) ([]string, int, error) {
				var r struct {
					Spans []map[string]any `json:"spans"`
				}
				err := decode(b, &r)
				l := textRows(r.Spans)
				for i, x := range l {
					a, _ := r.Spans[i]["attributes"].(map[string]any)
					for _, k := range textKeys {
						x[k] = text(a[k])
					}
				}
				c := cols{span: "span_id", start: "start_ns", end: "end_ns", name: "name", service: "service_name",
					in: "input_tokens", out: "output_tokens", text: byKey, startScale: func(v string) int64 { return n(v) / 1000 }}
				return c.openShape(l), len(l), err
			}))
		list := func(kind string, variants int, filter func(int) string) q {
			return s.get(kind, variants, func(i int) string { return "/api/v1/traces?" + span + "&limit=50&" + filter(i) }, func(b []byte) ([]string, int, error) {
				var r struct {
					Traces []map[string]any `json:"traces"`
				}
				err := decode(b, &r)
				return pageShape(listLimit, false, start, "trace_id")(textRows(r.Traces)), len(r.Traces), err
			})
		}
		s.list = append(s.list,
			list("list_service", len(p.Services), func(i int) string { return "service=" + url.QueryEscape(p.Services[i]) }),
			list("list_error_model", len(p.Models), func(i int) string { return "error=true&model=" + url.QueryEscape(p.Models[i]) }),
			s.get("tokens_by_model", 1, one("/api/v1/tokens?"+span), func(b []byte) ([]string, int, error) {
				var r struct {
					Models []map[string]any `json:"models"`
				}
				err := decode(b, &r)
				var l rows
				for _, x := range textRows(r.Models) {
					if x["model"] != "" {
						l = append(l, map[string]string{"model": x["model"], "n": x["count"], "i": x["input_tokens"], "o": x["output_tokens"]})
					}
				}
				return tokenShape(l), len(l), err
			}))
		if set == "traces" {
			search := func(kind string, terms []string, quote string) q {
				return s.get(kind, len(terms), func(i int) string {
					return "/api/v1/search?" + span + "&limit=50&q=" + url.QueryEscape(quote+terms[i]+quote)
				}, func(b []byte) ([]string, int, error) {
					var r struct {
						Spans []map[string]any `json:"spans"`
					}
					err := decode(b, &r)
					return pageShape(listLimit, false, start, "trace_id", "span_id")(textRows(r.Spans)), len(r.Spans), err
				})
			}
			s.list = append(s.list, search("search_word", p.Words, ""), search("search_phrase", p.Phrases, `"`), search("search_id", p.IDs, ""))
		}
		c := cols{span: "span_id", start: "start_ns", end: "end_ns", name: "name", service: "service_name",
			in: "in", out: "out", text: byKey, startScale: func(v string) int64 { return n(v) / 1000 }}
		ids := pageShape(listLimit, false, start, "trace_id")
		s.list = append(s.list,
			s.sql("open_trace", len(p.TraceIDs), func(i int) string { return "SELECT * FROM spans WHERE trace_id = '" + p.TraceIDs[i] + "'" },
				func(r rows) []string {
					for _, x := range r {
						var a map[string]any
						decode([]byte(x["attrs"]), &a)
						x["in"], x["out"] = x["input_tokens"], x["output_tokens"]
						for _, k := range textKeys {
							x[k] = text(a[k])
						}
					}
					return c.openShape(r)
				}).form("_sql"),
			s.sql("list_service", len(p.Services), func(i int) string {
				return "SELECT trace_id, start_ns FROM traces WHERE root_service = '" + esc(p.Services[i]) + "' ORDER BY start_ns DESC LIMIT 50"
			}, ids).form("_sql"),
			s.sql("list_error_model", len(p.Models), func(i int) string {
				return "SELECT trace_id, start_ns FROM traces WHERE error AND array_has(models, '" + esc(p.Models[i]) + "') ORDER BY start_ns DESC LIMIT 50"
			}, ids).form("_sql"),
			s.sql("tokens_by_model", 1, one("SELECT request_model AS model, count(*) AS n, sum(input_tokens) AS i, sum(output_tokens) AS o FROM spans WHERE request_model IS NOT NULL GROUP BY request_model"), tokenShape).form("_sql"))
		if set == "traces" {
			search := func(kind string, terms []string) q {
				return s.sql(kind, len(terms), func(i int) string {
					return "SELECT trace_id, span_id, start_ns FROM spans WHERE " + anyText(func(k string) string {
						return "regexp_like(attr(attrs, '" + k + "'), '" + wordRegex(terms[i]) + "')"
					}) + " ORDER BY start_ns DESC LIMIT 50"
				}, pageShape(listLimit, false, start, "trace_id", "span_id")).form("_sql")
			}
			s.list = append(s.list, search("search_word", p.Words), search("search_phrase", p.Phrases), search("search_id", p.IDs))
		}
	case "logs":
		base := "/api/v1/logs?" + span + "&limit=100"
		us := timeOf("time_ns", 1000)
		pages := func(kind string, variants int, skipped bool, filter func(int) string) q {
			return s.get(kind, variants, func(i int) string { return base + filter(i) }, func(b []byte) ([]string, int, error) {
				var r struct {
					Logs []map[string]any `json:"logs"`
				}
				err := decode(b, &r)
				return pageShape(logLimit, skipped, us, "service_name", "body")(textRows(r.Logs)), len(r.Logs), err
			})
		}
		// The tenth page is one request at the cursor that nine pages lead to;
		// they are read just before it and are not timed.
		before := ""
		tenth := pages("logs_page10", 1, true, func(int) string { return "&before=" + url.QueryEscape(before) })
		tenth.prepare = func() error {
			for range 9 {
				path := base
				if before != "" {
					path += "&before=" + url.QueryEscape(before)
				}
				b, _, err := s.do("GET", path, nil)
				if err != nil {
					return err
				}
				var r struct {
					Next string `json:"next"`
				}
				if err := decode(b, &r); err != nil {
					return err
				}
				if before = r.Next; before == "" {
					return fmt.Errorf("fewer than ten pages of logs")
				}
			}
			return nil
		}
		s.list = append(s.list, pages("logs_newest", 1, false, one("")),
			pages("logs_service", len(p.Services), false, func(i int) string { return "&service=" + url.QueryEscape(p.Services[i]) }),
			pages("logs_errors", 1, false, one("&severity_min=17")),
			pages("logs_trace", len(p.TraceIDs), false, func(i int) string { return "&trace_id=" + p.TraceIDs[i] }),
			pages("logs_word", len(p.Words), false, func(i int) string { return "&q=" + url.QueryEscape(p.Words[i]) }),
			pages("logs_phrase", len(p.Phrases), false, func(i int) string { return "&q=" + url.QueryEscape(`"`+p.Phrases[i]+`"`) }),
			pages("logs_id", len(p.IDs), false, func(i int) string { return "&q=" + url.QueryEscape(p.IDs[i]) }),
			tenth)
		for _, x := range s.logSQL("logs", "time_ns", us, func(v int64) string { return i64(v * 1000) },
			func(w string) string { return "regexp_like(body, '" + wordRegex(w) + "')" }) {
			s.list = append(s.list, x.form("_sql").by(x.want, ""))
		}
	case "metrics":
		s.nwdbMetrics()
	}
}

// anyText joins one condition for each message attribute.
func anyText(cond func(key string) string) string {
	var w []string
	for _, k := range textKeys {
		w = append(w, cond(k))
	}
	return strings.Join(w, " OR ")
}

// logSQL is the eight log queries in SQL, for this store and for GreptimeDB.
func (s *store) logSQL(table, col string, us func(map[string]string) int64, lit func(us int64) string, has func(word string) string) []q {
	p := s.ref.Params
	ask := func(kind string, variants int, where func(int) string) q {
		x := s.sql(kind, variants, func(i int) string {
			return "SELECT * FROM " + table + where(i) + " ORDER BY " + col + " DESC LIMIT 100"
		}, pageShape(logLimit, false, us, "service_name", "body"))
		x.want = kind
		return x
	}
	return []q{
		ask("logs_newest", 1, once("")),
		ask("logs_service", len(p.Services), func(i int) string { return " WHERE service_name = '" + esc(p.Services[i]) + "'" }),
		ask("logs_errors", 1, once(" WHERE severity_number >= 17")),
		ask("logs_trace", len(p.TraceIDs), func(i int) string { return " WHERE trace_id = '" + p.TraceIDs[i] + "'" }),
		ask("logs_word", len(p.Words), func(i int) string { return " WHERE " + has(p.Words[i]) }),
		ask("logs_phrase", len(p.Phrases), func(i int) string { return " WHERE " + has(p.Phrases[i]) }),
		ask("logs_id", len(p.IDs), func(i int) string { return " WHERE " + has(p.IDs[i]) }),
		// the like of a cursor: the rows older than the last one of the ninth page
		ask("logs_page10", 1, once(" WHERE "+col+" < "+lit(p.PageBeforeUs))).by("logs_page10_keyset", ""),
	}
}

func (s *store) nwdbMetrics() {
	p := s.ref.Params
	all := "from=" + i64(p.FromNs-1) + "&to=" + i64(p.ToNs)
	window := func(path string, from []int64, width int64) func(int) string {
		return func(i int) string { return path + "&from=" + i64(from[i]) + "&to=" + i64(from[i]+width) }
	}
	// values of a query reply as rows of (key, bucket, value)
	query := func(keys ...string) func([]byte) ([]string, int, error) {
		return func(b []byte) ([]string, int, error) {
			var r struct {
				Groups []struct {
					Key    map[string]any `json:"key"`
					Values []any          `json:"values"`
				} `json:"groups"`
			}
			err := decode(b, &r)
			var a []string
			count := 0
			for _, g := range r.Groups {
				for i, v := range g.Values {
					if v == nil {
						continue
					}
					var parts []any
					for _, k := range keys {
						parts = append(parts, text(g.Key[k]))
					}
					val := text(v)
					if val != "NaN" {
						val = num(f(val))
					}
					a = append(a, row(append(parts, i, val)...))
					count++
				}
			}
			sort.Strings(a)
			return a, count, err
		}
	}
	const step60 = "&step=60000000000"
	ex := s.get("metrics_exemplars", len(p.Exemplars), window("/api/v1/metrics/exemplars?name=gen_ai.client.operation.duration&limit=100", p.Exemplars, fiveNs),
		func(b []byte) ([]string, int, error) {
			var r struct {
				E []map[string]any `json:"exemplars"`
			}
			err := decode(b, &r)
			var a []string
			for _, x := range textRows(r.E) {
				a = append(a, row(x["trace_id"], x["span_id"], f(x["value"])))
			}
			return a, len(r.E), err
		})
	ex.check = exemplarCheck
	s.list = append(s.list,
		s.get("metrics_list", 1, once("/api/v1/metrics?"+all+"&limit=1000"), func(b []byte) ([]string, int, error) {
			var r struct {
				M []map[string]any `json:"metrics"`
			}
			err := decode(b, &r)
			return column("name")(textRows(r.M)), len(r.M), err
		}),
		s.get("metrics_series", 1, once("/api/v1/metrics/series?name=gen_ai.client.token.usage&"+all+"&limit=1000"), func(b []byte) ([]string, int, error) {
			var r struct {
				S []struct {
					A map[string]any `json:"attributes"`
				} `json:"series"`
			}
			err := decode(b, &r)
			var l []map[string]any
			for _, x := range r.S {
				l = append(l, x.A)
			}
			return seriesShape("gen_ai.operation.name", "gen_ai.request.model", "gen_ai.response.model", "gen_ai.token.type")(textRows(l)), len(l), err
		}),
		s.get("metrics_last", len(p.Last), window("/api/v1/metrics/query?name=system.memory.usage&fn=last"+step60, p.Last, hourNs), query()),
		s.get("metrics_rate", len(p.Rate), window("/api/v1/metrics/query?name=system.network.io&fn=rate&by=host.name&attr.cloud.region="+p.Region+step60, p.Rate, hourNs), query("host.name")),
		s.get("metrics_quantile", len(p.Quantile), window("/api/v1/metrics/query?name=gen_ai.client.operation.duration&fn=quantile&q=0.99&by=gen_ai.request.model"+step60, p.Quantile, hourNs), query("gen_ai.request.model")),
		ex)

	// The statements of the two other stores, over a subquery that gives the
	// labels of a series as columns. A histogram point holds its buckets as two
	// lists, which unnest turns into a row for each bucket: its own count, not
	// the cumulative one, and no bound for the last.
	points := func(name, labels, value string) string {
		return "(SELECT " + labels + ", p.time_ns, " + value + " FROM metric_points p JOIN metric_series s ON p.series_id = s.series_id WHERE s.name = '" + name + "') m"
	}
	label := func(of, key string) string {
		return "attr(s." + of + ", '" + key + "') AS " + strings.ReplaceAll(key, ".", "_")
	}
	const number = "coalesce(p.double_value, CAST(p.int_value AS double precision)) AS value"
	models := label("attrs", "gen_ai.operation.name") + ", " + label("attrs", "gen_ai.request.model") + ", " + label("attrs", "gen_ai.response.model")
	m := promSQL{col: "time_ns", time: "time_ns", value: "value", perSec: second, lit: i64,
		last:     points("system.memory.usage", label("resource", "host.name")+", "+label("attrs", "state"), number),
		rate:     points("system.network.io", label("resource", "host.name")+", "+label("resource", "cloud.region")+", "+label("attrs", "device")+", "+label("attrs", "network.io.direction"), number),
		quantile: points("gen_ai.client.operation.duration", models, "unnest(p.bounds) AS le, unnest(p.bucket_counts) AS value"),
	}
	exSQL := s.sql("metrics_exemplars", len(p.Exemplars), func(i int) string {
		from := p.Exemplars[i]
		return fmt.Sprintf("SELECT p.exemplars FROM metric_points p JOIN metric_series s ON p.series_id = s.series_id WHERE s.name = 'gen_ai.client.operation.duration' AND p.exemplars <> '[]' AND p.time_ns > %d AND p.time_ns <= %d LIMIT 100", from, from+fiveNs)
	}, exemplarShape)
	exSQL.check = exemplarCheck
	s.list = append(s.list,
		s.sql("metrics_list", 1, once("SELECT DISTINCT name FROM metric_series ORDER BY name"), column("name")).form("_sql"),
		s.sql("metrics_series", 1, once("SELECT DISTINCT "+models+", "+label("attrs", "gen_ai.token.type")+" FROM metric_series s WHERE name = 'gen_ai.client.token.usage'"), seriesCols).form("_sql"),
		s.sql("metrics_last", len(p.Last), func(i int) string { return m.lastSQL(p.Last[i]) }, cells()).form("_sql"),
		s.sql("metrics_rate", len(p.Rate), func(i int) string { return m.rateSQL(p.Rate[i], p.Region) }, cells("host_name")).form("_sql"),
		s.sql("metrics_quantile", len(p.Quantile), func(i int) string { return m.quantileSQL(p.Quantile[i]) }, quantiles(true)).form("_sql"),
		exSQL.form("_sql"))
}

// ---- metrics in SQL ----

type promSQL struct {
	last, rate, quantile, series string // tables or streams
	col                          string // the time column, for the range of the scan
	time, value                  string // the time as a whole number, and the value
	perSec                       int64  // units of time a second
	lit                          func(int64) string
}

func (m promSQL) span(from int64) (f_, t int64) {
	d := second / m.perSec
	return from / d, (from + hourNs) / d
}

func (m promSQL) lastSQL(from int64) string {
	a, b := m.span(from)
	bucket := fmt.Sprintf("(%s - %d - 1) / %d", m.time, a, 60*m.perSec)
	return fmt.Sprintf("SELECT b, sum(v) AS v FROM (SELECT %s AS b, %s AS v, row_number() OVER (PARTITION BY host_name, state, %s ORDER BY %s DESC) AS rn FROM %s WHERE %s > %s AND %s <= %s) x WHERE rn = 1 GROUP BY b",
		bucket, m.value, bucket, m.time, m.last, m.col, m.lit(a), m.col, m.lit(b))
}

// inner is the points of the range and of the 10 minutes before it, each with
// its predecessor in the series.
func (m promSQL) inner(table string, from int64, series, extra string) string {
	a, b := m.span(from)
	return fmt.Sprintf("SELECT %s, %s AS t, %s AS v, lag(%s) OVER (PARTITION BY %s ORDER BY %s) AS p FROM %s WHERE %s%s > %s AND %s <= %s",
		series, m.time, m.value, m.value, series, m.time, table, extra, m.col, m.lit(a-600*m.perSec), m.col, m.lit(b))
}

const increase = "sum(CASE WHEN v < p THEN v ELSE v - p END)"

func (m promSQL) rateSQL(from int64, region string) string {
	a, _ := m.span(from)
	return fmt.Sprintf("SELECT host_name, (t - %d - 1) / %d AS b, %s / 60 AS v FROM (%s) x WHERE t > %d AND p IS NOT NULL GROUP BY host_name, (t - %d - 1) / %d",
		a, 60*m.perSec, increase, m.inner(m.rate, from, "host_name, device, network_io_direction", "cloud_region = '"+esc(region)+"' AND "), a, a, 60*m.perSec)
}

func (m promSQL) quantileSQL(from int64) string {
	a, _ := m.span(from)
	return fmt.Sprintf("SELECT gen_ai_request_model AS m, (t - %d - 1) / %d AS b, le, %s AS c FROM (%s) x WHERE t > %d AND p IS NOT NULL GROUP BY gen_ai_request_model, (t - %d - 1) / %d, le",
		a, 60*m.perSec, increase, m.inner(m.quantile, from, "gen_ai_operation_name, gen_ai_request_model, gen_ai_response_model, le", ""), a, a, 60*m.perSec)
}

func (m promSQL) seriesSQL() string {
	return "SELECT DISTINCT gen_ai_operation_name, gen_ai_request_model, gen_ai_response_model, gen_ai_token_type FROM " + m.series
}

// promQL is the last value, the rate and the quantile in PromQL.
func promQL(memory, network, duration, region string) (last, rate, quantile string) {
	return "sum(last_over_time(" + memory + "[1m]))",
		"sum by (host_name) (rate(" + network + `{cloud_region="` + region + `"}[2m]))`,
		"histogram_quantile(0.99, sum by (gen_ai_request_model, le) (rate(" + duration + "[2m])))"
}

// metricNames are the reference's names as a Prometheus-style store spells them.
func metricNames(names []string) []string {
	var a []string
	for _, x := range names {
		a = append(a, strings.ReplaceAll(x, ".", "_"))
	}
	return streamNames(a)
}

var seriesCols = seriesShape("gen_ai_operation_name", "gen_ai_request_model", "gen_ai_response_model", "gen_ai_token_type")

// ---- GreptimeDB: SQL over the PostgreSQL protocol ----

func (s *store) greptime(set string) {
	p := s.ref.Params
	const t, model = "opentelemetry_traces", `"span_attributes.gen_ai.request.model"`
	us := timeOf("timestamp", 0)
	switch set {
	case "traces", "narrow":
		c := cols{span: "span_id", start: "timestamp", end: "timestamp_end", name: "span_name", service: "service_name",
			in: "span_attributes.gen_ai.usage.input_tokens", out: "span_attributes.gen_ai.usage.output_tokens", startScale: micros,
			text: func(x map[string]string, k string) string { return x["span_attributes."+k] }}
		s.list = append(s.list,
			s.sql("open_trace", len(p.TraceIDs), func(i int) string { return "SELECT * FROM " + t + " WHERE trace_id = '" + p.TraceIDs[i] + "'" }, c.openShape),
			s.sql("list_service", len(p.Services), func(i int) string {
				return "SELECT trace_id, timestamp FROM " + t + " WHERE parent_span_id IS NULL AND service_name = '" + esc(p.Services[i]) + "' ORDER BY timestamp DESC LIMIT 50"
			}, pageShape(listLimit, false, us, "trace_id")),
			s.sql("list_error_model", len(p.Models), func(i int) string {
				return "SELECT trace_id, min(timestamp) AS s FROM " + t + " GROUP BY trace_id HAVING sum(CASE WHEN span_status_code = 'STATUS_CODE_ERROR' THEN 1 ELSE 0 END) > 0 AND sum(CASE WHEN " + model + " = '" + esc(p.Models[i]) + "' THEN 1 ELSE 0 END) > 0 ORDER BY s DESC LIMIT 50"
			}, pageShape(listLimit, false, timeOf("s", 0), "trace_id")),
			s.sql("tokens_by_model", 1, once("SELECT "+model+` AS model, count(*) AS n, sum("span_attributes.gen_ai.usage.input_tokens") AS i, sum("span_attributes.gen_ai.usage.output_tokens") AS o FROM `+t+" WHERE "+model+" IS NOT NULL GROUP BY "+model), tokenShape))
		if set != "traces" {
			return
		}
		pairs := pageShape(listLimit, false, us, "trace_id", "span_id")
		const sel, newest = "SELECT trace_id, span_id, timestamp FROM " + t + " WHERE ", " ORDER BY timestamp DESC LIMIT 50"
		column := func(k string) string { return `"span_attributes.` + k + `"` }
		// its own word function: the text as it was sent, cut at everything but
		// ASCII letters and digits
		term := func(k, w string) string { return "lower(" + column(k) + ") @@ '" + w + "'" }
		var second []q
		for _, x := range []struct {
			kind  string
			terms []string
		}{{"search_word", p.Words}, {"search_phrase", p.Phrases}, {"search_id", p.IDs}} {
			if s.run == "indexed" {
				// The index serves a condition on one column, or several joined with
				// AND; six columns are therefore six searches.
				s.list = append(s.list, s.sql(x.kind, len(x.terms), func(i int) string {
					var w []string
					for _, k := range textKeys {
						w = append(w, "("+sel+term(k, x.terms[i])+newest+")")
					}
					return "SELECT trace_id, span_id, timestamp FROM (" + strings.Join(w, " UNION ") + ") x" + newest
				}, pairs).by(x.kind+"_raw", x.kind))
				continue
			}
			scan := s.sql(x.kind, len(x.terms), func(i int) string {
				return sel + "(" + anyText(func(k string) string { return "regexp_like(" + column(k) + ", '" + wordRegex(x.terms[i]) + "')" }) + ")" + newest
			}, pairs)
			own := s.sql(x.kind, len(x.terms), func(i int) string {
				return sel + "(" + anyText(func(k string) string { return term(k, x.terms[i]) }) + ")" + newest
			}, pairs).form("_matches_term").by(x.kind+"_raw", x.kind)
			scan.scanned, own.scanned = true, true
			s.list, second = append(s.list, scan), append(second, own)
		}
		s.list = append(s.list, second...)
	case "logs":
		s.list = s.logSQL("opentelemetry_logs", "timestamp", us, func(v int64) string { return "to_timestamp_micros(" + i64(v) + ")" },
			func(w string) string { return "lower(body) @@ '" + w + "'" })
	case "metrics":
		m := promSQL{last: "system_memory_usage_bytes", rate: "system_network_io_bytes_total",
			quantile: "gen_ai_client_operation_duration_seconds_bucket", series: "gen_ai_client_token_usage_count",
			// the range is asked on the column itself, so that the store can skip
			// files and row groups; the cast is only for the arithmetic
			col: "greptime_timestamp", time: "CAST(greptime_timestamp AS BIGINT)", value: "greptime_value", perSec: 1000,
			lit: func(v int64) string { return "to_timestamp_millis(" + i64(v) + ")" }}
		list := s.sql("metrics_list", 1, once("SELECT table_name FROM information_schema.tables WHERE table_schema = 'public' AND engine = 'metric' AND table_name <> 'greptime_physical_table'"),
			func(r rows) []string { return streamNames(column("table_name")(r)) })
		list.check = func(got reply, want []string) string { return diff(got.answer, metricNames(want)) }
		s.list = append(s.list, list,
			s.sql("metrics_series", 1, once(m.seriesSQL()), seriesCols),
			s.sql("metrics_last", len(p.Last), func(i int) string { return m.lastSQL(p.Last[i]) }, cells()).by("metrics_last_ms", "metrics_last"),
			s.sql("metrics_rate", len(p.Rate), func(i int) string { return m.rateSQL(p.Rate[i], p.Region) }, cells("host_name")).by("metrics_rate_ms", "metrics_rate"),
			s.sql("metrics_quantile", len(p.Quantile), func(i int) string { return m.quantileSQL(p.Quantile[i]) }, quantiles(false)).by("metrics_quantile_ms", "metrics_quantile"),
			q{kind: "metrics_exemplars", missing: "the OTLP metrics mapping keeps no exemplars: no table or column of the loaded data holds them"})
		// Its range SQL. A window is [t, t+1m) there; an origin one millisecond
		// after the minute makes it the (from, from+1m] of the question.
		inRange := s.sql("metrics_last", len(p.Last), func(i int) string {
			a, b := m.span(p.Last[i])
			origin := time.UnixMilli(a + 1).UTC().Format("2006-01-02T15:04:05.000+00:00")
			return fmt.Sprintf("SELECT (CAST(ts AS BIGINT) - %d - 1) / 60000 AS b, sum(v) AS v FROM (SELECT greptime_timestamp AS ts, host_name, state, last_value(greptime_value) RANGE '1m' AS v FROM %s WHERE %s > %s AND %s <= %s ALIGN '1m' TO '%s' BY (host_name, state)) x GROUP BY ts",
				a, m.last, m.col, m.lit(a), m.col, m.lit(b), origin)
		}, cells()).form("_range").by("metrics_last_ms", "metrics_last")
		s.list = append(s.list, inRange)
		s.promForms("/v1/prometheus/api/v1", "_ms", m.last, m.rate, m.quantile)
	}
}

// promForms adds the PromQL range queries of a store, checked against what
// PromQL defines, computed from the requests.
func (s *store) promForms(api, res, memory, network, duration string) {
	p := s.ref.Params
	last, rate, quantile := promQL(memory, network, duration, p.Region)
	for _, x := range []struct {
		kind, expr, want string
		from             []int64
		keys             []string
	}{
		{"metrics_last", last, "metrics_last" + res, p.Last, nil},
		{"metrics_rate", rate, "metrics_rate_promql" + res, p.Rate, []string{"host_name"}},
		{"metrics_quantile", quantile, "metrics_quantile_promql" + res, p.Quantile, []string{"gen_ai_request_model"}},
	} {
		y := s.promql(x.kind+"_promql", api, x.expr, x.from, x.keys...).by(x.want, x.kind)
		y.check = closeTo
		if s.name == "greptimedb" {
			y.plan = func() (string, error) {
				return s.explain(fmt.Sprintf("TQL ANALYZE VERBOSE (%d, %d, '60s') %s", x.from[0]/second+60, (x.from[0]+hourNs)/second, x.expr))
			}
		} else {
			y.cacheOff = true
		}
		s.list = append(s.list, y)
	}
}

// ---- OpenObserve: SQL over its search API ----

func (s *store) openobserve(set string) {
	p := s.ref.Params
	all := func(int) (int64, int64) { return p.FromNs / 1000, p.ToNs/1000 + 1 }
	const t = `"default"`
	us := timeOf("_timestamp", 1)
	switch set {
	case "traces", "narrow":
		column := func(k string) string { return strings.ReplaceAll(k, ".", "_") }
		c := cols{span: "span_id", start: "start_time", end: "end_time", name: "operation_name", service: "service_name",
			in: "gen_ai_usage_input_tokens", out: "gen_ai_usage_output_tokens", startScale: func(v string) int64 { return n(v) / 1000 },
			// On a tool span it also puts the arguments and the result into the
			// two message columns, which the sender did not set there.
			text: func(x map[string]string, k string) string {
				if x["gen_ai_operation_name"] == "execute_tool" && (k == "gen_ai.input.messages" || k == "gen_ai.output.messages") {
					return ""
				}
				return x[column(k)]
			}}
		sql := func(kind string, variants int, textOf func(int) string, size int, shape func(rows) []string) q {
			return s.search(kind, "traces", variants, textOf, all, size, shape)
		}
		s.list = append(s.list,
			sql("open_trace", len(p.TraceIDs), func(i int) string { return "SELECT * FROM " + t + " WHERE trace_id = '" + p.TraceIDs[i] + "'" }, 10000, c.openShape),
			sql("list_service", len(p.Services), func(i int) string {
				return "SELECT trace_id, _timestamp FROM " + t + " WHERE reference_parent_span_id IS NULL AND service_name = '" + esc(p.Services[i]) + "' ORDER BY _timestamp DESC LIMIT 50"
			}, 50, pageShape(listLimit, false, us, "trace_id")),
			sql("list_error_model", len(p.Models), func(i int) string {
				return "SELECT trace_id, min(_timestamp) AS s FROM " + t + " GROUP BY trace_id HAVING sum(CASE WHEN span_status = 'ERROR' THEN 1 ELSE 0 END) > 0 AND sum(CASE WHEN gen_ai_request_model = '" + esc(p.Models[i]) + "' THEN 1 ELSE 0 END) > 0 ORDER BY s DESC LIMIT 50"
			}, 50, pageShape(listLimit, false, timeOf("s", 1), "trace_id")),
			sql("tokens_by_model", 1, once("SELECT gen_ai_request_model AS model, count(*) AS n, sum(gen_ai_usage_input_tokens) AS i, sum(gen_ai_usage_output_tokens) AS o FROM "+t+" WHERE gen_ai_request_model IS NOT NULL GROUP BY gen_ai_request_model"), 10000, tokenShape))
		if set != "traces" {
			return
		}
		pairs := pageShape(listLimit, false, us, "trace_id", "span_id")
		const sel, newest = "SELECT trace_id, span_id, _timestamp FROM " + t + " WHERE ", " ORDER BY _timestamp DESC LIMIT 50"
		scan := func(w string) string {
			return "(" + anyText(func(k string) string { return "re_match(" + column(k) + ", '" + wordRegex(w) + "')" }) + ")"
		}
		for _, x := range []struct {
			kind  string
			terms []string
		}{{"search_word", p.Words}, {"search_phrase", p.Phrases}, {"search_id", p.IDs}} {
			// match_all is a search in its text index for every word of its
			// argument; the expression then keeps the spans where the two words of a
			// phrase follow each other.
			where := scan
			if s.run == "indexed" {
				where = func(w string) string {
					has := "match_all('" + w + "')"
					if x.kind == "search_phrase" {
						has += " AND " + scan(w)
					}
					return has
				}
			}
			y := sql(x.kind, len(x.terms), func(i int) string { return sel + where(x.terms[i]) + newest }, 50, pairs)
			if y.scanned = s.run != "indexed"; !y.scanned {
				y = y.by(x.kind+"_tokens", x.kind)
			}
			s.list = append(s.list, y)
		}
	case "logs":
		pages := func(kind string, variants int, span func(int) (int64, int64), where func(int) string) q {
			return s.search(kind, "logs", variants, func(i int) string { return "SELECT * FROM " + t + where(i) + " ORDER BY _timestamp DESC" }, span, 100,
				pageShape(logLimit, false, us, "service_name", "body"))
		}
		match := func(w string) string { return "re_match(body, '" + wordRegex(w) + "')" }
		word := pages("logs_word", len(p.Words), all, func(i int) string { return " WHERE " + match(p.Words[i]) }).form("_regex")
		phrase := pages("logs_phrase", len(p.Phrases), all, func(i int) string { return " WHERE " + match(p.Phrases[i]) }).form("_regex")
		word.scanned, phrase.scanned = true, true
		s.list = append(s.list,
			pages("logs_newest", 1, all, once("")),
			pages("logs_service", len(p.Services), all, func(i int) string { return " WHERE service_name = '" + esc(p.Services[i]) + "'" }),
			pages("logs_errors", 1, all, once(" WHERE severity_number >= 17")),
			pages("logs_trace", len(p.TraceIDs), all, func(i int) string { return " WHERE trace_id = '" + p.TraceIDs[i] + "'" }),
			pages("logs_word", len(p.Words), all, func(i int) string { return " WHERE match_all('" + p.Words[i] + "')" }),
			pages("logs_phrase", len(p.Phrases), all, func(i int) string {
				return " WHERE match_all('" + p.Phrases[i] + "') AND " + match(p.Phrases[i])
			}),
			pages("logs_id", len(p.IDs), all, func(i int) string { return " WHERE match_all('" + p.IDs[i] + "')" }),
			// the like of a cursor: the end of the range is the last row of the
			// ninth page, which is not in the range
			pages("logs_page10", 1, func(int) (int64, int64) { return p.FromNs / 1000, p.PageBeforeUs }, once("")).by("logs_page10_keyset", ""),
			word, phrase)
	case "metrics":
		m := promSQL{last: "system_memory_usage", rate: "system_network_io", quantile: "gen_ai_client_operation_duration_bucket",
			series: "gen_ai_client_token_usage_count", col: "_timestamp", time: "_timestamp", value: "value", perSec: 1_000_000, lit: i64}
		window := func(from []int64, width, before int64) func(int) (int64, int64) {
			return func(i int) (int64, int64) { return (from[i] - before) / 1000, (from[i]+width)/1000 + 1 }
		}
		sql := func(kind string, variants int, textOf func(int) string, span func(int) (int64, int64), shape func(rows) []string) q {
			return s.search(kind, "metrics", variants, textOf, span, 100000, shape)
		}
		list := q{kind: "metrics_list", variants: 1, text: once("GET /api/default/streams?type=metrics"), run: func(int) (reply, error) {
			b, r, err := s.do("GET", "/api/default/streams?type=metrics", nil)
			if err != nil {
				return r, err
			}
			var l struct {
				List []map[string]any `json:"list"`
			}
			err = decode(b, &l)
			r.answer, r.rows = streamNames(column("name")(textRows(l.List))), len(l.List)
			return r, err
		}}
		list.check = func(got reply, want []string) string { return diff(got.answer, metricNames(want)) }
		from := p.Exemplars
		ex := sql("metrics_exemplars", len(from), func(i int) string {
			return fmt.Sprintf("SELECT exemplars FROM gen_ai_client_operation_duration_exemplars WHERE _timestamp > %d AND _timestamp <= %d LIMIT 100", from[i]/1000, (from[i]+fiveNs)/1000)
		}, window(from, fiveNs, 0), exemplarShape)
		ex.want, ex.check = "metrics_exemplars_by_exemplar_time_us", exemplarCheck
		s.list = append(s.list, list,
			sql("metrics_series", 1, once(m.seriesSQL()), all, seriesCols),
			sql("metrics_last", len(p.Last), func(i int) string { return m.lastSQL(p.Last[i]) }, window(p.Last, hourNs, 0), cells()).by("metrics_last_us", "metrics_last"),
			sql("metrics_rate", len(p.Rate), func(i int) string { return m.rateSQL(p.Rate[i], p.Region) }, window(p.Rate, hourNs, 600*second), cells("host_name")).by("metrics_rate_us", "metrics_rate"),
			sql("metrics_quantile", len(p.Quantile), func(i int) string { return m.quantileSQL(p.Quantile[i]) }, window(p.Quantile, hourNs, 600*second), quantiles(false)).by("metrics_quantile_us", "metrics_quantile"),
			ex)
		s.promForms("/api/default/prometheus/api/v1", "_us", m.last, m.rate, m.quantile)
	}
}

// ---- row counts ----

// counts asks the store how much it holds, in the reference's terms.
func (s *store) counts(set string) (map[string]int64, error) {
	out := map[string]int64{}
	var err error
	ask := func(key, stream, table string) {
		if err != nil {
			return
		}
		var got int64
		x := s.search("", stream, 1, once("SELECT count(*) AS c FROM "+table), func(int) (int64, int64) { return s.ref.Params.FromNs / 1000, s.ref.Params.ToNs/1000 + 1 }, 10, func(r rows) []string {
			if len(r) == 1 {
				got = n(r[0]["c"])
			}
			return nil
		})
		if s.name != "openobserve" {
			var r rows
			if r, _, _, err = s.pg.query("SELECT count(*) AS c FROM " + table); err == nil && len(r) == 1 {
				got = n(r[0]["c"])
			}
		} else {
			_, err = x.run(0)
		}
		out[key] += got
	}
	// for metrics the rows of the number series and one row a histogram point
	points := map[string][]string{
		"nwdb": {"metric_points"},
		"greptimedb": {"system_memory_usage_bytes", "system_cpu_time_seconds_total", "system_network_io_bytes_total", "system_filesystem_usage_bytes",
			"gen_ai_client_operation_duration_seconds_count", "gen_ai_client_token_usage_count"},
		"openobserve": {"system_memory_usage", "system_cpu_time", "system_network_io", "system_filesystem_usage",
			"gen_ai_client_operation_duration_count", "gen_ai_client_token_usage_count"},
	}
	switch set {
	case "metrics":
		for _, t := range points[s.name] {
			ask("points", "metrics", t)
		}
	case "logs":
		ask("logs", "logs", map[string]string{"nwdb": "logs", "greptimedb": "opentelemetry_logs", "openobserve": `"default"`}[s.name])
	default:
		ask("spans", "traces", map[string]string{"nwdb": "spans", "greptimedb": "opentelemetry_traces", "openobserve": `"default"`}[s.name])
	}
	return out, err
}
