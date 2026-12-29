#!/bin/sh
# End-to-end check of the container image: load generated traces over OTLP
# gRPC, then check the data through the HTTP API after a normal run, after
# the server is killed with SIGKILL and after a clean stop with SIGTERM. A
# word and a two-word phrase taken from the text of a stored trace must find
# that trace in a search, in each of the three states.
# Everything it creates (containers, network, volume) is removed on exit; the
# two images stay. See scripts/README.md.
set -eu

ROOT=$(cd "$(dirname "$0")/.." && pwd)
SERVER_IMAGE=nightswatchdb:e2e
GEN_IMAGE=nwdb-tracegen:e2e
PSQL_IMAGE=postgres:17-alpine
NAME=nwdb-e2e-$$
SERVER=$NAME-server
TRACES=${E2E_TRACES:-3000}
# The gzip half also sends logs: two for every span and this many without a
# trace. The uncompressed half has none, so that the counts of the sample
# words, which the generator reports for one run, hold for the whole database.
SERVICE_LOGS=${E2E_SERVICE_LOGS:-4000}
# It also sends metrics: this many hosts with 50 series each, every 60 s over
# the one hour window, and the GenAI histograms of its traces.
METRIC_HOSTS=${E2E_METRIC_HOSTS:-5}
METRIC_FLAGS="--metrics --metrics-interval 60s --host-metrics $METRIC_HOSTS"
# The generator's default --start, Unix nanoseconds; its hosts export in the
# hour after it.
T0=1767225600000000000
WHOLE='from=0&to=9000000000000000000'
OUT=$(mktemp -d)
# Every span of the run starts inside this range (nanoseconds).
RANGE='from=0&to=9000000000000000000'

cleanup() {
  docker rm -f "$SERVER" "$NAME-gen" "$NAME-psql" >/dev/null 2>&1 || true
  docker network rm "$NAME" >/dev/null 2>&1 || true
  docker volume rm "$NAME" >/dev/null 2>&1 || true
  rm -rf "$OUT"
}
trap cleanup EXIT
trap 'exit 130' INT TERM

fail() {
  echo "FAIL: $*" >&2
  docker logs "$SERVER" 2>&1 | tail -n 20 >&2 || true
  exit 1
}

start_server() {
  docker run -d --name "$SERVER" --network "$NAME" --cpus 2 --memory 1g -e NWDB_NO_AUTH=1 \
    -v "$NAME":/var/lib/nightswatchdb -p 127.0.0.1::4320 "$SERVER_IMAGE" >/dev/null
  API=$(docker port "$SERVER" 4320/tcp | head -n 1)
  i=0
  until curl -fsS "http://$API/healthz" >/dev/null 2>&1; do
    i=$((i + 1))
    [ "$i" -le 120 ] || fail "the server did not become ready"
    sleep 0.5
  done
}

# Compares the API with what the generator sent.
check() {
  label=$1
  tokens=$(curl -fsS "http://$API/api/v1/tokens?$RANGE")
  got=$(printf '%s' "$tokens" | grep -o '"count":[0-9]*' | cut -d: -f2 | awk '{s += $1} END {print s + 0}')
  [ "$got" = "$SPANS" ] || fail "$label: the API counts $got spans, the generator sent $SPANS"

  list=$(curl -fsS "http://$API/api/v1/traces?$RANGE&limit=5")
  ids=$(printf '%s' "$list" | grep -o '"trace_id":"[0-9a-f]*"' | cut -d'"' -f4)
  counts=$(printf '%s' "$list" | grep -o '"span_count":[0-9]*' | cut -d: -f2)
  [ -n "$ids" ] || fail "$label: no traces listed"
  n=0
  for id in $ids; do
    n=$((n + 1))
    want=$(printf '%s\n' "$counts" | sed -n "${n}p")
    # A span-level annotation carries a span id too: count only what comes
    # before the annotations, which follow the spans.
    have=$(curl -fsS "http://$API/api/v1/traces/$id" | sed 's/\(.*\),"annotations":\[.*/\1/' |
      grep -o '"span_id":"' | wc -l | tr -d ' ')
    [ "$have" = "$want" ] || fail "$label: trace $id has $have spans, its summary says $want"
  done
  echo "ok: $label: $got spans, $n traces opened"
}

# Takes a word and a two-word phrase from the text of a stored trace, read
# through the API: the first run of base64 characters after a "content" key of
# a message (the generator's text is base64, and the API returns a message as
# an escaped JSON string). The first time it finds them it keeps them in
# SEARCH_ID, SEARCH_WORD and SEARCH_PHRASE, and later calls reuse them.
pick_search_text() {
  [ -z "${SEARCH_ID:-}" ] || return 0
  list=$(curl -fsS "http://$API/api/v1/traces?$RANGE&limit=50")
  for id in $(printf '%s' "$list" | grep -o '"trace_id":"[0-9a-f]*"' | cut -d'"' -f4); do
    run=$(curl -fsS "http://$API/api/v1/traces/$id" |
      grep -o 'content\\":\\"[A-Za-z0-9+/]\{40,\}' | head -n 1 | sed 's/.*\\"//')
    [ -n "$run" ] || continue
    tokens=$(printf '%s' "$run" | tr '+/' '\n\n')
    word=$(printf '%s\n' "$tokens" | awk 'length($0) >= 6 {print; exit}')
    phrase=$(printf '%s\n' "$tokens" |
      awk 'NF {n++; t[n] = $0; if (n == 2) {print t[1] "%20" t[2]; exit}} !NF {n = 0}')
    if [ -n "$word" ] && [ -n "$phrase" ]; then
      SEARCH_ID=$id SEARCH_WORD=$word SEARCH_PHRASE=$phrase
      echo "searching trace $id for the word $word and the phrase $phrase"
      return 0
    fi
  done
  fail "no listed trace has message text to search for"
}

# Waits until a search for $2 returns trace $SEARCH_ID. Search covers only
# flushed parts, so after a load or a kill the data becomes searchable at the
# next flush, within 30 seconds.
wait_for_hit() {
  label=$1
  i=0
  until curl -fsS "http://$API/api/v1/search?$RANGE&limit=1000&q=$2" |
    grep -q "\"trace_id\":\"$SEARCH_ID\""; do
    i=$((i + 1))
    [ "$i" -le 150 ] || fail "$label: a search for $3 did not return trace $SEARCH_ID"
    sleep 1
  done
}

check_search() {
  label=$1
  pick_search_text
  wait_for_hit "$label" "$SEARCH_WORD" "the word $SEARCH_WORD"
  wait_for_hit "$label" "%22$SEARCH_PHRASE%22" "the phrase $SEARCH_PHRASE"
  echo "ok: $label: a word and a phrase of trace $SEARCH_ID are found by search"
}

# --- annotations ---------------------------------------------------------------

# Four traces from the listing of the last check (newest first) and a span of
# the first, read from its trace view before it has any annotation.
pick_traces() {
  set -- $ids
  [ $# -ge 4 ] || fail "annotations: the listing has fewer than four traces"
  T1=$1 T2=$2 T3=$3 T4=$4
  SPAN1=$(curl -fsS "http://$API/api/v1/traces/$T1" | grep -o '"span_id":"[0-9a-f]*"' | head -n 1 | cut -d'"' -f4)
  [ -n "$SPAN1" ] || fail "annotations: trace $T1 shows no span"
  echo "annotating traces $T1, $T2, $T3 and $T4 (span $SPAN1 of the first)"
}

# Drops the white space of a JSON text, so that a match does not depend on how
# the server spaces its output.
compact() { tr -d ' \n\r\t'; }

# post_ann BODY: sends the body as JSON; sets REPLY to the answer and fails
# unless it is a 200.
post_ann() {
  code=$(curl -sS -o "$OUT/reply" -w '%{http_code}' -X POST -H 'Content-Type: application/json' \
    -d "$1" "http://$API/api/v1/annotations") || fail "annotations: POST failed: $1"
  REPLY=$(cat "$OUT/reply")
  [ "$code" = 200 ] || fail "annotations: POST got status $code, expected 200: $REPLY (request: $1)"
}

# post_ann_ok BODY: post_ann, and every item must be accepted.
post_ann_ok() {
  post_ann "$1"
  printf '%s' "$REPLY" | compact | grep -q '"rejected":\[\]' ||
    fail "annotations: an item was rejected: $REPLY (request: $1)"
}

# refused CODE BODY CURL_ARGS...: the POST must get status CODE.
refused() {
  want=$1 body=$2; shift 2
  code=$(curl -sS -o "$OUT/reply" -w '%{http_code}' -X POST -d "$body" "$@" \
    "http://$API/api/v1/annotations") || fail "annotations: refused-POST failed: $*"
  [ "$code" = "$want" ] ||
    fail "annotations: POST with $* got status $code, expected $want: $(cat "$OUT/reply")"
}

post_annotations() {
  ann() { printf '{"annotations":[{"trace_id":"%s",%s}]}' "$1" "$2"; }
  post_ann_ok "$(ann "$T1" '"name":"quality","source":"e2e","value":0.9,"label":"good"')"
  post_ann_ok "$(ann "$T1" '"name":"quality","source":"e2e","value":0.2,"label":"bad"')"
  post_ann_ok "$(ann "$T1" '"span_id":"'"$SPAN1"'","name":"thumbs","label":"down","comment":"off-topic"')"
  post_ann_ok "$(ann "$T2" '"name":"quality","source":"e2e","value":0.8')"
  post_ann_ok "$(ann "$T2" '"name":"quality","source":"e2e","delete":true')"
  # Trace 4 has a high score and the label up: the filters for a low score and
  # for the label down must not list it.
  post_ann_ok "$(ann "$T4" '"name":"quality","source":"e2e","value":0.9')"
  post_ann_ok "$(ann "$T4" '"name":"thumbs","label":"up"')"
  # One valid item and one for a trace the server does not have.
  RND=$(od -An -N16 -tx1 /dev/urandom | tr -d ' \n')
  post_ann '{"annotations":[{"trace_id":"'"$T1"'","name":"checked","label":"yes"},{"trace_id":"'"$RND"'","name":"checked","label":"yes"}]}'
  c=$(printf '%s' "$REPLY" | compact)
  case $c in *'"accepted":1,'*|*'"accepted":1}'*) ;; *) fail "annotations: expected accepted 1: $REPLY" ;; esac
  [ "$(printf '%s' "$c" | grep -o '"index":[0-9]*' | tr '\n' ' ')" = '"index":1 ' ] ||
    fail "annotations: expected exactly one rejection, with index 1: $REPLY"
  printf '%s' "$REPLY" | grep -q 'unknown trace' || fail "annotations: the rejection is not 'unknown trace': $REPLY"
  # Refusals; they would change trace 3 if they were let through, and
  # check_annotations looks at trace 3.
  bad=$(ann "$T3" '"name":"quality","source":"e2e","value":0.1,"label":"bad"')
  refused 415 "$bad" -H 'Content-Type: text/plain'
  refused 403 "$bad" -H 'Content-Type: application/json' -H 'Origin: http://evil.example'
  refused 403 "$bad" -H 'Content-Type: application/json' -H 'Sec-Fetch-Site: cross-site'
  echo "ok: annotations written, one unknown trace rejected, three cross-site or wrong-type writes refused"
}

# lists_has LABEL QUERY ID yes|no: a listing over the whole range for QUERY
# must (yes) or must not (no) have trace ID.
lists_has() {
  curl -fsS "http://$API/api/v1/traces?$RANGE&limit=1000&$2" > "$OUT/list" || fail "$1: GET traces?$2 failed"
  if grep -o '"trace_id":"[0-9a-f]*"' "$OUT/list" | grep -q "\"$3\""; then have=yes; else have=no; fi
  [ "$have" = "$4" ] ||
    fail "$1: the listing for '$2' should have trace $3: $4, but has it: $have. Answer: $(head -c 2000 "$OUT/list")"
}

# Needs: T1 T2 T3 T4 SPAN1. The annotations are in the trace view and the list in
# every state: in the memory buffer after the writes, from the replayed log
# after kill -9, from parts after a clean stop.
check_annotations() {
  label=$1
  v1=$(curl -fsS "http://$API/api/v1/traces/$T1" | compact)
  objs=$(printf '%s' "$v1" | sed -n 's/.*"annotations":\[\(.*\)/\1/p' | grep -o '{[^{}]*}' || true)
  [ -n "$objs" ] || fail "$label: trace $T1 shows no annotations: $v1"
  q=$(printf '%s\n' "$objs" | grep '"name":"quality"' || true)
  [ "$(printf '%s\n' "$q" | grep -c .)" = 1 ] || fail "$label: trace $T1 should show one quality annotation, shows: $q"
  case $q in *'"value":0.2,'*|*'"value":0.2}'*) ;; *) fail "$label: trace $T1 quality is not 0.2: $q" ;; esac
  case $q in *'"label":"bad"'*) ;; *) fail "$label: trace $T1 quality has not the label bad: $q" ;; esac
  case $q in *'"source":"e2e"'*) ;; *) fail "$label: trace $T1 quality has not the source e2e: $q" ;; esac
  case $q in *'"value":0.9'*) fail "$label: trace $T1 still shows the overwritten value 0.9: $q" ;; esac
  th=$(printf '%s\n' "$objs" | grep '"name":"thumbs"' || true)
  for part in "\"span_id\":\"$SPAN1\"" '"label":"down"' '"comment":"off-topic"'; do
    case $th in *"$part"*) ;; *) fail "$label: trace $T1 thumbs is not as written (span $SPAN1, label down, comment off-topic; missing $part): $th" ;; esac
  done
  ck=$(printf '%s\n' "$objs" | grep '"name":"checked"' || true)
  case $ck in *'"label":"yes"'*) ;; *) fail "$label: trace $T1 does not show checked/yes: $ck" ;; esac

  v2=$(curl -fsS "http://$API/api/v1/traces/$T2" | compact)
  case $v2 in *'"name":"quality"'*) fail "$label: trace $T2 shows quality although it was deleted: $v2" ;; esac
  v3=$(curl -fsS "http://$API/api/v1/traces/$T3" | compact)
  case $v3 in *'"annotations":['*) fail "$label: trace $T3 shows annotations, but every write for it was refused: $v3" ;; esac

  # Each filter must keep what passes it and drop what does not: a server that
  # ignored one of them would list a trace marked "no" here.
  lists_has "$label" 'annotation=quality&annotation_max=0.5' "$T1" yes
  lists_has "$label" 'annotation=quality&annotation_max=0.5' "$T2" no
  lists_has "$label" 'annotation=quality&annotation_max=0.5' "$T3" no
  lists_has "$label" 'annotation=quality&annotation_max=0.5' "$T4" no
  lists_has "$label" 'annotation=quality&annotation_min=0.5' "$T1" no
  lists_has "$label" 'annotation=quality&annotation_min=0.5' "$T4" yes
  lists_has "$label" 'annotation=thumbs&annotation_label=down' "$T1" yes
  lists_has "$label" 'annotation=thumbs&annotation_label=down' "$T4" no
  lists_has "$label" 'annotation=thumbs&annotation_label=up' "$T4" yes
  lists_has "$label" 'annotation=thumbs&annotation_label=up' "$T1" no
  # Trace 2's quality was deleted: it is not listed for it, with or without a
  # source or a value.
  lists_has "$label" 'annotation=quality' "$T1" yes
  lists_has "$label" 'annotation=quality' "$T2" no
  lists_has "$label" 'annotation=quality&annotation_source=e2e' "$T2" no
  echo "ok: $label: annotations of trace $T1 (overwrite, span-level, checked), delete on $T2, no change on $T3, annotation filters (max, min, label, deleted)"
}

# need_stat NAME: the value of a number in /api/v1/stats; fails by name when
# the server does not report it.
need_stat() {
  st=$(curl -fsS "http://$API/api/v1/stats") || fail "stats: GET failed"
  v=$(printf '%s' "$st" | grep -o "\"$1\":[0-9]*" | cut -d: -f2)
  [ -n "$v" ] || fail "/api/v1/stats has no number $1: $st"
  echo "$v"
}

# --- logs ------------------------------------------------------------------------

# lnum NAME: a number of the logs object in the generator's summary. Only the
# gzip half of the load sends logs, so there is one such object.
lnum() {
  awk -v k="\"$1\":" '
    /^  "logs":/ {on = 1; next}
    on && /^  }/ {on = 0}
    on && $1 == k {gsub(/[^0-9]/, "", $2); print $2; exit}' "$OUT/gen.json"
}

# log_samples SECTION ID_KEY COUNT_KEY: one "COUNT ID" line for each entry of
# a sample list (or object) of the logs object, in the summary's JSON layout.
log_samples() {
  awk -v sec="    \"$1\":" -v idk="$2" -v nk="$3" '
    /^  "logs":/ {L = 1; next}
    L && /^  }/ {L = 0}
    L && index($0, sec) == 1 {on = 1; next}
    on && /^    []}]/ {on = 0}
    on {
      if (match($0, "\"" idk "\": *\"[^\"]*\"")) {
        id = substr($0, RSTART, RLENGTH); sub(/^[^:]*: *"/, "", id); sub(/"$/, "", id)
      }
      if (match($0, "\"" nk "\": *[0-9]+")) {
        n = substr($0, RSTART, RLENGTH); sub(/^[^:]*: */, "", n)
      }
      if (id != "" && n != "") {print n, id; id = ""; n = ""}
    }' "$OUT/gen.json"
}

# log_get ARGS...: GET /api/v1/logs over the whole range with the extra
# name=value query parameters (URL-encoded by curl); the answer goes to
# $OUT/logpage and a status other than 200 fails.
log_get() {
  # Variables are global in sh: these names are used nowhere else.
  lg_shown=$*
  lg_left=$#
  while [ "$lg_left" -gt 0 ]; do
    set -- "$@" --data-urlencode "$1"
    shift
    lg_left=$((lg_left - 1))
  done
  code=$(curl -sS -G -o "$OUT/logpage" -w '%{http_code}' "http://$API/api/v1/logs" \
    --data-urlencode from=0 --data-urlencode to=9000000000000000000 --data-urlencode limit=1000 "$@") ||
    fail "logs: GET failed: $lg_shown"
  [ "$code" = 200 ] || fail "logs: GET with $lg_shown got status $code, expected 200: $(head -c 500 "$OUT/logpage")"
}

# page_logs FILE [NAME=VALUE...]: reads every page of a listing (limit 1000,
# the cursor in "next" passed as "before") and writes one line per record to
# FILE: "KEY SEVERITY_NUMBER TRACE_ID", with - for a field the record lacks.
page_logs() {
  out=$1; shift
  : > "$out"
  before= pages=0
  while :; do
    pages=$((pages + 1))
    [ "$pages" -le 100000 ] || fail "logs: more than 100000 pages for $*"
    if [ -n "$before" ]; then log_get "$@" "before=$before"; else log_get "$@"; fi
    # One record per line: every record starts with its key.
    awk '{gsub(/\{"key":"/, "\n&"); print}' "$OUT/logpage" | awk '
      /^\{"key":"/ {
        k = substr($0, 9); sub(/".*/, "", k)
        s = "-"; if (match($0, /"severity_number":[0-9]+/)) {s = substr($0, RSTART + 18, RLENGTH - 18)}
        t = "-"; if (match($0, /"trace_id":"[0-9a-f]+"/)) {t = substr($0, RSTART + 12, RLENGTH - 13)}
        print k, s, t
      }' >> "$out"
    next=$(grep -o '"next":"[^"]*"' "$OUT/logpage" | tail -n 1 | cut -d'"' -f4 || true)
    [ -n "$next" ] || break
    [ "$next" != "$before" ] || fail "logs: the cursor $next came back as the next page of itself (listing $*)"
    got=$(grep -o '{"key":"' "$OUT/logpage" | wc -l | tr -d ' ')
    [ "$got" -gt 0 ] || fail "logs: an empty page with a next cursor $next (listing $*): $(head -c 500 "$OUT/logpage")"
    before=$next
  done
}

# order_ok LABEL FILE: the keys of a page_logs file must be three numbers
# (time_ns, arrival, seq) that decrease strictly, compared field by field as
# numbers (they do not fit a double, so as digit strings).
order_ok() {
  res=$(awk '
    function cmp(a, b) {
      sub(/^0+/, "", a); sub(/^0+/, "", b)
      if (length(a) != length(b)) return length(a) < length(b) ? -1 : 1
      a = a ""; b = b ""
      return a < b ? -1 : (a > b ? 1 : 0)
    }
    {
      k = $1; gsub(/^[^0-9]+|[^0-9]+$/, "", k)
      if (split(k, f, /[^0-9]+/) != 3) {print "ERR line " NR ": key " $1 " is not three numbers"; bad = 1; exit}
      if (NR > 1) {
        for (i = 1; i <= 3; i++) if (cmp(f[i], p[i]) != 0) break
        if (i > 3) {print "ERR line " NR ": key " $1 " repeats the previous key"; bad = 1; exit}
        if (cmp(f[i], p[i]) > 0) {print "ERR line " NR ": key " $1 " is larger than the previous key " prev; bad = 1; exit}
      }
      for (i = 1; i <= 3; i++) p[i] = f[i]
      prev = $1
    }
    END {if (!bad) print "OK"}' "$2")
  [ "$res" = OK ] || fail "$1: the keys of the logs listing are not strictly decreasing: $res"
}

# wait_logs_flushed LABEL: until every log record is in parts. The search
# covers flushed logs only; the next flush comes within 30 seconds.
wait_logs_flushed() {
  i=0
  while :; do
    st=$(curl -fsS "http://$API/api/v1/stats") || fail "$1: GET stats failed"
    rows=$(printf '%s' "$st" | grep -o '"log_rows":[0-9]*' | cut -d: -f2)
    buf=$(printf '%s' "$st" | grep -o '"logs_buffered":[0-9]*' | cut -d: -f2)
    [ "${buf:-x}" != 0 ] || [ "${rows:-x}" != "$LOGS" ] || break
    i=$((i + 1))
    [ "$i" -le 150 ] || fail "$1: the logs were not all flushed within 150 s: log_rows ${rows:-missing} (expected $LOGS), logs_buffered ${buf:-missing} (expected 0)"
    sleep 1
  done
}

# Needs LOGS, LOG_ERRORS. Checks 1 to 4 of the logs: the counts, a full
# paging in order, the sampled traces and the severity filter.
check_logs() {
  label=$1
  rows=$(need_stat log_rows); buf=$(need_stat logs_buffered)
  [ $((rows + buf)) = "$LOGS" ] ||
    fail "$label: log_rows $rows + logs_buffered $buf is $((rows + buf)), the generator sent $LOGS records and reports 0 rejected"
  page_logs "$OUT/logs.all"
  got=$(wc -l < "$OUT/logs.all" | tr -d ' ')
  [ "$got" = "$LOGS" ] || fail "$label: paging the whole range returned $got log records, the generator sent $LOGS"
  order_ok "$label" "$OUT/logs.all"
  n=0
  log_samples sample_traces trace_id logs > "$OUT/logs.samples"
  [ -s "$OUT/logs.samples" ] || fail "$label: the generator summary has no sample_traces"
  while read -r want id; do
    page_logs "$OUT/logs.trace" "trace_id=$id"
    got=$(wc -l < "$OUT/logs.trace" | tr -d ' ')
    [ "$got" = "$want" ] || fail "$label: trace_id=$id lists $got logs, the generator sent $want"
    other=$(awk -v t="$id" '$3 != t' "$OUT/logs.trace" | head -n 1)
    [ -z "$other" ] || fail "$label: trace_id=$id lists a log of another trace (key, severity, trace_id): $other"
    order_ok "$label (trace_id=$id)" "$OUT/logs.trace"
    n=$((n + 1))
  done < "$OUT/logs.samples"
  page_logs "$OUT/logs.err" severity_min=ERROR
  got=$(wc -l < "$OUT/logs.err" | tr -d ' ')
  [ "$got" = "$LOG_ERRORS" ] || fail "$label: severity_min=ERROR lists $got logs, the generator sent $LOG_ERRORS with severity ERROR"
  low=$(awk '$2 !~ /^[0-9]+$/ || $2 + 0 < 17' "$OUT/logs.err" | head -n 1)
  [ -z "$low" ] || fail "$label: severity_min=ERROR lists a log below severity 17 (key, severity, trace_id): $low"
  order_ok "$label (severity_min=ERROR)" "$OUT/logs.err"
  echo "ok: $label: $LOGS logs in order over the whole range, $n traces by trace_id, $LOG_ERRORS errors by severity_min"
}

# Check 5: a search of each sample word and of the phrase returns exactly the
# generator's count. Waits for the flush first.
check_log_search() {
  label=$1
  wait_logs_flushed "$label"
  log_samples sample_words text records > "$OUT/logs.samples"
  log_samples sample_phrase text records | sed 's/^\([0-9]*\) \(.*\)/\1 "\2"/' >> "$OUT/logs.samples"
  [ "$(wc -l < "$OUT/logs.samples" | tr -d ' ')" -ge 2 ] || fail "$label: the generator summary has no sample words or phrase"
  n=0
  while read -r want text; do
    page_logs "$OUT/logs.q" "q=$text"
    got=$(wc -l < "$OUT/logs.q" | tr -d ' ')
    [ "$got" = "$want" ] || fail "$label: q=$text lists $got logs, the generator counted $want records"
    n=$((n + 1))
  done < "$OUT/logs.samples"
  echo "ok: $label: $n log searches (words and phrase) return the generator's counts"
}

# --- metrics ---------------------------------------------------------------------

# mnum FILE NAME: a number of the metrics object in a generator summary (the
# numbers of its points object too: number, histogram, exponential_histogram).
mnum() {
  awk -v k="\"$2\":" '
    /^  "metrics":/ {on = 1; next}
    on && /^  }/ {on = 0}
    on && $1 == k {gsub(/[^0-9]/, "", $2); print $2; exit}' "$1"
}

# mquery NAME FN FROM TO STEP: GET /api/v1/metrics/query for the stream of that
# name (each metric name the generator sends is one stream) without a grouping.
# Sets MQ to the sum of the values of the one group (a null counts as 0). A
# status other than 200 or a value that is not a number fails.
mquery() {
  mq_code=$(curl -sS -G -o "$OUT/mq" -w '%{http_code}' "http://$API/api/v1/metrics/query" \
    --data-urlencode "name=$1" --data-urlencode "fn=$2" --data-urlencode "from=$3" \
    --data-urlencode "to=$4" --data-urlencode "step=$5") || fail "metrics: GET query failed: name=$1 fn=$2"
  [ "$mq_code" = 200 ] || fail "metrics: query name=$1 fn=$2 got status $mq_code, expected 200: $(head -c 500 "$OUT/mq")"
  mq_vals=$(compact < "$OUT/mq" | grep -o '"values":\[[^]]*\]' || true)
  [ "$(printf '%s\n' "$mq_vals" | grep -c .)" = 1 ] ||
    fail "metrics: query name=$1 fn=$2 should answer one group with values, answer: $(head -c 500 "$OUT/mq")"
  MQ=$(printf '%s' "$mq_vals" | sed 's/^"values":\[//; s/\]$//' | awk -F, '
    {for (i = 1; i <= NF; i++) {
      if ($i == "null") continue
      if ($i !~ /^-?[0-9][0-9.]*([eE][-+]?[0-9]+)?$/) {bad = $i; exit}
      s += $i}}
    END {if (bad != "") print "ERR " bad; else printf "%.17g\n", s}')
  case $MQ in ERR*) fail "metrics: query name=$1 fn=$2 has a value that is not a number (${MQ#ERR }): $(head -c 500 "$OUT/mq")" ;; esac
}

# num_close A B: A equals B, up to a relative 1e-9.
num_close() {
  awk -v a="$1" -v b="$2" 'BEGIN {d = a - b; if (d < 0) d = -d; m = (a < 0 ? -a : a); exit !(d <= 1e-9 * m)}'
}

# same_as_before KEY VALUE LABEL: the first call keeps VALUE under KEY; later
# calls must give the same number (the state of the database changed, the
# answer must not).
same_as_before() {
  sb_file=$OUT/mbase.$1
  if [ ! -f "$sb_file" ]; then echo "$2" > "$sb_file"; return 0; fi
  sb_want=$(cat "$sb_file")
  num_close "$2" "$sb_want" || fail "$3: $1 is $2, it was $sb_want after the load"
}

# Needs METRICS_KEPT, METRIC_NUMBER, METRIC_COPIES (how many copies of the
# metrics have been sent). Checks the counts, the counters, the exemplars and
# the list of names.
check_metrics() {
  label=$1
  mp=$(need_stat metric_points); mb=$(need_stat metrics_buffered)
  held=$((mp + mb))
  if [ "$METRIC_COPIES" = 1 ]; then
    [ "$held" = "$METRICS_KEPT" ] ||
      fail "$label: metric_points $mp + metrics_buffered $mb is $held, the generator sent $METRICS_KEPT points and reports 0 rejected"
  else
    # A flush drops the copies of a point it already holds, so until all is
    # flushed and merged the server holds anywhere from one copy to all of them.
    [ "$held" -ge "$METRICS_KEPT" ] && [ "$held" -le $((METRICS_KEPT * METRIC_COPIES)) ] ||
      fail "$label: metric_points $mp + metrics_buffered $mb is $held, expected between $METRICS_KEPT (one copy) and $((METRICS_KEPT * METRIC_COPIES)) ($METRIC_COPIES copies)"
  fi
  # Every number point is a point of one of these four metrics, and a query
  # counts each (series, time) once however often it was sent.
  total=0
  for mname in system.cpu.time system.memory.usage system.network.io system.filesystem.usage; do
    mquery "$mname" count 0 9000000000000000000 9000000000000000000
    same_as_before "count.$mname" "$MQ" "$label"
    total=$((total + ${MQ%%.*}))
  done
  [ "$total" = "$METRIC_NUMBER" ] ||
    fail "$label: count over the whole range of the four host metrics adds up to $total, the generator sent $METRIC_NUMBER number points (one copy)"
  # The generator reports no total for a counter, so: the increase over the
  # whole range is positive, it equals the sum of the increases of four
  # half hour buckets (each reads its predecessors from the one before), and
  # it does not change when the same points are sent again.
  for mname in system.cpu.time system.network.io; do
    mquery "$mname" increase "$T0" $((T0 + 7200000000000)) 7200000000000
    whole=$MQ
    awk -v v="$whole" 'BEGIN {exit !(v > 0)}' || fail "$label: increase of $mname over the whole range is $whole, expected more than 0"
    mquery "$mname" increase "$T0" $((T0 + 7200000000000)) 1800000000000
    num_close "$MQ" "$whole" || fail "$label: increase of $mname is $whole over the whole range but $MQ as the sum of four 30 minute buckets"
    same_as_before "increase.$mname" "$whole" "$label"
  done
  # Exemplars: each trace id must open as a trace.
  curl -fsS "http://$API/api/v1/metrics/exemplars?$WHOLE&limit=1000&name=gen_ai.client.operation.duration" > "$OUT/ex" ||
    fail "$label: GET exemplars failed"
  ex_ids=$(compact < "$OUT/ex" | grep -o '"trace_id":"[0-9a-f]\{32\}"' | cut -d'"' -f4 | sort -u)
  [ -n "$ex_ids" ] || fail "$label: the exemplars of gen_ai.client.operation.duration have no trace id: $(head -c 500 "$OUT/ex")"
  ex_n=0
  for ex_id in $ex_ids; do
    ex_code=$(curl -sS -o /dev/null -w '%{http_code}' "http://$API/api/v1/traces/$ex_id") || fail "$label: GET trace $ex_id failed"
    [ "$ex_code" = 200 ] || fail "$label: the exemplar trace $ex_id opens with status $ex_code, expected 200"
    ex_n=$((ex_n + 1))
  done
  # Every metric name the generator sends is listed.
  curl -fsS "http://$API/api/v1/metrics?$WHOLE&limit=1000" | compact > "$OUT/mlist" || fail "$label: GET metrics failed"
  for mname in gen_ai.client.token.usage gen_ai.client.operation.duration system.cpu.time \
    system.memory.usage system.network.io system.filesystem.usage; do
    grep -q "\"name\":\"$mname\"" "$OUT/mlist" || fail "$label: /api/v1/metrics does not list $mname: $(head -c 1000 "$OUT/mlist")"
  done
  echo "ok: $label: $held metric points held, host metric counts and counter increases as expected, $ex_n exemplar traces open, 6 names listed"
}

# Waits until no metric point is buffered; the next flush comes within 30 seconds.
wait_metrics_flushed() {
  i=0
  until [ "$(need_stat metrics_buffered)" = 0 ]; do
    i=$((i + 1))
    [ "$i" -le 150 ] || fail "$1: the metrics were not all flushed within 150 s: metrics_buffered $(need_stat metrics_buffered), expected 0"
    sleep 1
  done
}

# --- SQL -------------------------------------------------------------------------

# psql_run STATEMENT: runs the statement (or a backslash command) with a real
# psql on the script's network, unaligned and without headers, and prints the
# output. The endpoint takes any user and database name.
psql_run() {
  docker run --rm --name "$NAME-psql" --network "$NAME" -e PGCONNECT_TIMEOUT=10 "$PSQL_IMAGE" \
    psql -h "$SERVER" -p 4322 -U any -d nwdb -X -A -t -v ON_ERROR_STOP=1 -c "$1"
}

# Needs SPANS: the seven tables are listed and a count agrees with the generator.
check_sql() {
  label=$1
  tables=$(psql_run '\dt' | cut -d'|' -f2 | sort | tr '\n' ' ') || fail "$label: psql dt failed"
  want="annotations logs metric_points metric_series profile_samples spans traces "
  [ "$tables" = "$want" ] || fail "$label: the table list is '$tables', expected '$want'"
  got=$(psql_run 'select count(*) from spans') || fail "$label: psql count failed"
  [ "$got" = "$SPANS" ] || fail "$label: SQL counts $got spans, the generator sent $SPANS"
  rows=$(psql_run 'select span_id, trace_id from spans limit 3') || fail "$label: psql select failed"
  [ "$(printf '%s\n' "$rows" | grep -c '^[0-9a-f]\{16\}|[0-9a-f]\{32\}$')" = 3 ] ||
    fail "$label: SQL did not return three span and trace ids: $rows"
  echo "ok: $label: psql lists the seven tables, counts $got spans and returns rows"
}

echo "== building images"
docker build -q -t "$SERVER_IMAGE" "$ROOT" >/dev/null
docker build -q -t "$GEN_IMAGE" "$ROOT/bench/tracegen" >/dev/null
docker network create "$NAME" >/dev/null
docker pull -q "$PSQL_IMAGE" >/dev/null
docker volume create "$NAME" >/dev/null

echo "== start and load $TRACES traces (half uncompressed, half gzip with logs and metrics)"
start_server
# The generator needs some text to slice. A small one is made inside its own
# container. The two halves use different seeds, so no trace is sent twice.
HALF=$((TRACES / 2))
docker run --rm --name "$NAME-gen" --network "$NAME" --entrypoint sh "$GEN_IMAGE" -c "
  mkdir /tmp/corpus
  base64 /dev/urandom | head -c 400000 > /tmp/corpus/text.txt
  for half in 'none 7' 'gzip 8'; do
    set -- \$half
    logs=
    if [ \$1 = gzip ]; then logs='--logs-per-span 2 --service-logs $SERVICE_LOGS $METRIC_FLAGS'; fi
    tracegen --corpus /tmp/corpus --traces $HALF --seed \$2 --window 1h \
      --otlp-endpoint $SERVER:4317 --compression \$1 \$logs || exit 1
  done
" > "$OUT/gen.json"
SPANS=$(grep '^  "spans":' "$OUT/gen.json" | tr -dc '0-9\n' | awk '{s += $1} END {print s + 0}')
[ "$(grep -c '^  "spans":' "$OUT/gen.json")" = 2 ] || fail "expected two generator summaries"
LOGS=$(lnum records); LOG_ERRORS=$(lnum error_records); LOGS_REJECTED=$(lnum rejected)
[ -n "$LOGS" ] && [ -n "$LOG_ERRORS" ] && [ -n "$LOGS_REJECTED" ] ||
  fail "the generator summary has no logs object with records, error_records and rejected: $(cat "$OUT/gen.json" | head -c 1500)"
[ "$LOGS_REJECTED" = 0 ] || fail "the generator reports $LOGS_REJECTED rejected log records, expected 0"
[ "$LOGS" -gt 0 ] || fail "the generator sent no log records"
echo "generator sent $SPANS spans and $LOGS log records ($LOG_ERRORS with severity ERROR)"
METRIC_NUMBER=$(mnum "$OUT/gen.json" number)
METRICS_REJECTED=$(mnum "$OUT/gen.json" rejected)
[ -n "$METRIC_NUMBER" ] && [ -n "$METRICS_REJECTED" ] ||
  fail "the generator summary has no metrics object with points and rejected: $(head -c 1500 "$OUT/gen.json")"
[ "$METRICS_REJECTED" = 0 ] || fail "the generator reports $METRICS_REJECTED rejected metric points, expected 0"
[ "$METRIC_NUMBER" -gt 0 ] || fail "the generator sent no metric points"
METRICS_SENT=$((METRIC_NUMBER + $(mnum "$OUT/gen.json" histogram) + $(mnum "$OUT/gen.json" exponential_histogram)))
METRICS_KEPT=$((METRICS_SENT - METRICS_REJECTED))
METRIC_COPIES=1
echo "generator sent $METRICS_SENT metric points ($METRIC_NUMBER of them numbers)"
check "after load"
pick_traces
check_search "after load"
check_logs "after load"
check_log_search "after load"
check_metrics "after load"
post_annotations
check_annotations "after load"
check_sql "after load"

echo "== kill -9 and restart"
docker kill -s KILL "$SERVER" >/dev/null
docker rm "$SERVER" >/dev/null
start_server
check "after SIGKILL"
check_annotations "after SIGKILL"
check_search "after SIGKILL"
check_logs "after SIGKILL"
check_log_search "after SIGKILL"
check_metrics "after SIGKILL"

echo "== SIGTERM and restart"
docker stop "$SERVER" >/dev/null
code=$(docker inspect -f '{{.State.ExitCode}}' "$SERVER")
[ "$code" = 0 ] || fail "the server exited with code $code after SIGTERM, expected 0"
docker rm "$SERVER" >/dev/null
start_server
check "after SIGTERM"
lbuf=$(need_stat logs_buffered)
[ "$lbuf" = 0 ] || fail "after SIGTERM: logs_buffered is $lbuf right after the start, expected 0 (a clean stop flushes): $(curl -fsS "http://$API/api/v1/stats")"
check_annotations "after SIGTERM"
check_sql "after SIGTERM"
check_search "after SIGTERM"
check_logs "after SIGTERM"
check_log_search "after SIGTERM"
check_metrics "after SIGTERM"
parts=$(curl -fsS "http://$API/api/v1/stats" | grep -o '"parts":[0-9]*' | cut -d: -f2)
[ "${parts:-0}" -gt 0 ] || fail "no parts after a clean shutdown"
echo "ok: $parts parts after the clean shutdown"
aparts=$(need_stat annotation_parts)
[ "$aparts" -ge 1 ] || fail "no annotation parts after a clean shutdown: $(curl -fsS "http://$API/api/v1/stats")"
abuf=$(need_stat annotations_buffered)
[ "$abuf" = 0 ] || fail "$abuf annotations are still buffered after a clean shutdown: $(curl -fsS "http://$API/api/v1/stats")"
echo "ok: $aparts annotation parts, none buffered after the clean shutdown"

lparts=$(need_stat log_parts)
[ "$lparts" -ge 1 ] || fail "no log parts after a clean shutdown: $(curl -fsS "http://$API/api/v1/stats")"
echo "ok: $lparts log parts after the clean shutdown"
mparts=$(need_stat metric_parts)
[ "$mparts" -ge 1 ] || fail "no metric parts after a clean shutdown: $(curl -fsS "http://$API/api/v1/stats")"
echo "ok: $mparts metric parts after the clean shutdown"

echo "== send the same metrics again"
# The same seed, so the same traces and metrics: the spans arrive twice too, so
# only the metrics are checked from here on. No logs, and no content (it does
# not change a timestamp or an id).
docker run --rm --name "$NAME-gen" --network "$NAME" --entrypoint sh "$GEN_IMAGE" -c "
  mkdir /tmp/corpus
  base64 /dev/urandom | head -c 400000 > /tmp/corpus/text.txt
  tracegen --corpus /tmp/corpus --no-content --traces $HALF --seed 8 --window 1h \
    --otlp-endpoint $SERVER:4317 --compression gzip $METRIC_FLAGS
" > "$OUT/gen2.json"
again=$(( $(mnum "$OUT/gen2.json" number) + $(mnum "$OUT/gen2.json" histogram) + $(mnum "$OUT/gen2.json" exponential_histogram) ))
[ "$again" = "$METRICS_SENT" ] || fail "the second run sent $again metric points, the first sent $METRICS_SENT"
METRIC_COPIES=2
check_metrics "after the second copy"
wait_metrics_flushed "after the second copy"
check_metrics "after the second copy, flushed"

echo "PASS: end-to-end ($SPANS spans and $LOGS logs survived kill -9 and a clean stop)"
