#!/bin/sh
# End-to-end check of tokens and TLS with the clients people use: an
# OpenTelemetry Collector, curl, psql and the load generator, against the
# server image. The parts, whose letters are in the output:
#   A  the start: refused without credentials, open when it is told to be, and
#      refused with credentials or a certificate that cannot be used
#   B  the HTTP API with a token, without one, without the right, without TLS
#   C  a Collector that sends through its otlp and its otelarrow exporter
#   D  the same Collector with a wrong token
#   E  psql with a token, without a password, without the right, without TLS
#      and with another certificate authority
#   F  tokens and certificate replaced while two generators send: no span is
#      lost; and a token that is taken out stops what was using it
#   G  no token is in the server's log or in its arguments
# The certificates and the four tokens are made for each run, in a temporary
# directory. No token is printed, and none is an argument of a command, because
# everybody on a machine can list those: tokens go through files and the
# environment. The environment of a container is part of its configuration, so
# whoever may use Docker can read these tokens with `docker inspect` as long as
# the container exists. Everything the script creates (containers, network,
# directory) is removed on exit; the images stay. See scripts/README.md.
set -eu
umask 022

ROOT=$(cd "$(dirname "$0")/.." && pwd)
SERVER_IMAGE=nightswatchdb:e2e
GEN_IMAGE=nwdb-tracegen:e2e
PSQL_IMAGE=postgres:17-alpine
COLLECTOR_IMAGE=otel/opentelemetry-collector-contrib:0.166.0
NAME=nwdb-access-$$
SERVER=$NAME-server
COLL=$NAME-collector
OUT=$(mktemp -d)
START=$(date +%s)

# remove: the containers and the network of this name; fails without a network.
remove() {
  ids=$(docker ps -aq --filter "name=$NAME-" 2>/dev/null || true)
  [ -z "$ids" ] || docker rm -f -v $ids >/dev/null 2>&1 || true
  docker network rm "$NAME" >/dev/null 2>&1
}
cleanup() {
  trap '' INT TERM HUP
  remove || true
  rm -rf "$OUT"
}
trap cleanup EXIT

# named NAME: the full name of a container that is about to be created. The file
# keeps it for settled.
named() { echo "$NAME-$1" | tee "$OUT/last"; }

# settled: removes what there is, and prints yes when nothing more will come.
# Docker goes on creating a container or a network when its command is stopped.
# It lists a container only when that is done but takes the name at the start, so
# once the name of the last one can be had, none is on its way. A network has no
# such sign: it has to have been there.
settled() {
  last=$(cat "$OUT/last" 2>/dev/null || true)
  if remove; then net=yes; else net=no; fi
  case $last in
    '') echo yes ;;
    "$NAME") echo "$net" ;;
    *) docker create --name "$last" "$PSQL_IMAGE" >/dev/null 2>&1 && echo yes || echo no ;;
  esac
}
trap 'trap "" INT TERM HUP; poll 30 yes settled >/dev/null; exit 130' INT TERM HUP

# clean: its input without the lines that hold a token (part G looks for them).
# What a client or the server wrote is printed through it.
clean() { grep -v -F -f "$OUT/all-tokens" || true; }

# fail MESSAGE: ends the run with the last lines of the server's log.
fail() {
  echo "FAIL: $*" >&2
  docker logs "$SERVER" 2>&1 | tail -n 20 | clean >&2
  exit 1
}

# --- helpers ---------------------------------------------------------------------

N=0
BAD=0
PART=A

# check LABEL GOT WANT: one line per check; a wrong answer is counted, and the
# script goes on, so that one run shows every wrong answer.
check() {
  N=$((N + 1))
  if [ "$2" = "$3" ]; then
    echo "ok: [$PART] $1"
  else
    BAD=$((BAD + 1))
    echo "FAIL: [$PART] $1: got '$2', want '$3'"
  fi
}

part() {
  PART=$1
  echo "== $1: $2 ($(($(date +%s) - START)) s)"
}

has() { case $1 in *"$2"*) echo yes ;; *) echo no ;; esac; }

# jnum JSON KEY: the first number stored under the key.
jnum() { printf '%s' "$1" | grep -o "\"$2\":[0-9]*" | head -n 1 | cut -d: -f2; }

# poll LIMIT WANT COMMAND...: runs the command every second until it prints
# WANT, at most LIMIT seconds long, and prints what it printed last.
poll() {
  end=$(($(date +%s) + $1))
  want=$2
  shift 2
  while :; do
    got=$("$@") || true
    if [ "$got" = "$want" ] || [ "$(date +%s)" -ge "$end" ]; then break; fi
    sleep 1
  done
  printf '%s' "$got"
}

# state CONTAINER: its exit code, or "running".
state() { docker inspect -f '{{if .State.Running}}running{{else}}{{.State.ExitCode}}{{end}}' "$1"; }

# ended LIMIT CONTAINER: waits at most LIMIT seconds for it to stop, then as state.
ended() {
  end=$(($(date +%s) + $1))
  while [ "$(state "$2")" = running ] && [ "$(date +%s)" -lt "$end" ]; do sleep 1; done
  state "$2"
}

token() { cat "$OUT/$1.token"; }

# code URL ARGS...: the status of a GET with these arguments of curl, 000
# without an answer in HTTP.
code() {
  url=$1
  shift
  curl -s -o /dev/null -w '%{http_code}' -m 20 --cacert "$OUT/client/ca.crt" "$@" "$url" || true
}

# get PATH: the body of a GET with the token that may read.
get() { curl -fsS -m 60 --cacert "$OUT/client/ca.crt" -H "@$OUT/read.header" "https://$API$1"; }

# counted NAME N: whether that counter in the server's stats has reached N.
counted() { [ "$(jnum "$(get /api/v1/stats)" "$1")" -ge "$2" ] && echo yes || echo no; }

# spans: the number of distinct spans at the API. The graph counts one copy of a
# span that arrived twice: the generator sends a few twice on purpose, and a
# Collector may after an error.
spans() { jnum "$(get '/api/v1/graph?from=0&to=9000000000000000000&limit=1')" spans; }

# --- tokens and certificates -----------------------------------------------------

ssl() {
  openssl "$@" 2>>"$OUT/openssl.log" || {
    tail -n 5 "$OUT/openssl.log" >&2
    fail "openssl $1"
  }
}

# authority NAME: a certificate authority, NAME.crt and NAME.key.
authority() {
  ssl req -x509 -newkey rsa:2048 -nodes -days 2 -config "$OUT/openssl.cnf" -extensions authority \
    -subj "/CN=$1 of $NAME" -keyout "$OUT/$1.key" -out "$OUT/$1.crt"
}

# certificate NAME SERIAL: a certificate for the server from the first authority.
certificate() {
  ssl req -newkey rsa:2048 -nodes -config "$OUT/openssl.cnf" -subj "/CN=$SERVER" \
    -keyout "$OUT/$1.key" -out "$OUT/$1.csr"
  ssl x509 -req -in "$OUT/$1.csr" -CA "$OUT/ca.crt" -CAkey "$OUT/ca.key" -set_serial "$2" -days 2 \
    -extfile "$OUT/openssl.cnf" -extensions server -out "$OUT/$1.crt"
}

# serial NAME: the serial number in a certificate file.
serial() { openssl x509 -noout -serial -in "$OUT/$1.crt"; }

# shown PORT: the serial number of the certificate that the server shows there.
shown() {
  openssl s_client -connect "$(docker port "$SERVER" "$1/tcp" | head -n 1)" -servername localhost \
    </dev/null 2>/dev/null | openssl x509 -noout -serial 2>/dev/null || true
}

# put FILE NAME: FILE becomes NAME in the directory of the running server, the
# way it is replaced safely: written beside it, then renamed over it. The user
# of the image (10001) has to be able to read it.
put() {
  cp "$1" "$OUT/server/$2.new"
  chmod 644 "$OUT/server/$2.new"
  mv "$OUT/server/$2.new" "$OUT/server/$2"
}

# credential NAME RIGHTS: a line of the credentials file for the token NAME.
credential() { printf '%s %s %s\n' "$1" "$2" "$(token "$1")"; }

# seen DIR: waits until a container reads the same content in DIR as the host.
# Docker Desktop may share a new file late.
seen() {
  docker run --rm --name "$(named seen)" -v "$OUT/$1":/seen:ro --entrypoint sh "$PSQL_IMAGE" -c '
    i=0
    until [ "$(cat /seen/* | cksum)" = "$1" ]; do
      i=$((i + 1))
      [ "$i" -le 60 ] || exit 1
      sleep 1
    done' sh "$(cat "$OUT/$1"/* | cksum)" || fail "a container does not see the files of $OUT/$1"
}

echo "== making tokens and certificates in $OUT"
mkdir "$OUT/server" "$OUT/client" "$OUT/bad"
# One token may only send, one may only read, and two may do both. The second
# of those is in no credentials file until part F, so until then it is a wrong
# token.
for t in ingest read one two; do
  openssl rand -hex 32 >"$OUT/$t.token"
  printf 'Authorization: Bearer %s\n' "$(token "$t")" >"$OUT/$t.header"
done
# What is looked for in logs: each token as it is and as Basic sends it, which is
# how curl sends the one in read.basic.
for t in ingest read one two; do
  token "$t"
  printf 'any:%s' "$(token "$t")" | openssl base64 -A
  echo
done >"$OUT/all-tokens"
printf 'user = "any:%s"\n' "$(token read)" >"$OUT/read.basic"
{ credential ingest ingest && credential read read; } >"$OUT/common"
{ cat "$OUT/common" && credential one ingest,read; } >"$OUT/credentials.1"
{ cat "$OUT/credentials.1" && credential two ingest,read; } >"$OUT/credentials.2"
{ cat "$OUT/common" && credential two ingest,read; } >"$OUT/credentials.3"

cat >"$OUT/openssl.cnf" <<EOF
[req]
distinguished_name = name
[name]
[authority]
basicConstraints = critical,CA:TRUE
keyUsage = critical,keyCertSign
[server]
basicConstraints = critical,CA:FALSE
extendedKeyUsage = serverAuth
subjectAltName = DNS:$SERVER,DNS:localhost,IP:127.0.0.1
EOF
authority ca
authority other
certificate first 1001
certificate second 1002

put "$OUT/credentials.1" credentials
put "$OUT/first.crt" server.crt
put "$OUT/first.key" server.key
cp "$OUT/ca.crt" "$OUT/other.crt" "$OUT/client"
echo '# a file with no credential' >"$OUT/bad/empty"
echo 'someone read too-short' >"$OUT/bad/short"
cp "$OUT/server/credentials" "$OUT/server/server.crt" "$OUT/bad"
cp "$OUT/second.key" "$OUT/bad/other.key"
chmod 644 "$OUT/bad"/*

echo "== building images"
for i in "$PSQL_IMAGE" "$COLLECTOR_IMAGE"; do
  docker image inspect "$i" >/dev/null 2>&1 || docker pull -q "$i" >/dev/null
done
# The images are run by id, so every container of a run comes from one build.
# A build of another tree under the same tag during the run can still remove the
# image (the containerd image store does that): run one tree's checks at a time.
SERVER_ID=$(docker build -q -t "$SERVER_IMAGE" "$ROOT")
GEN_ID=$(docker build -q -t "$GEN_IMAGE" "$ROOT/bench/tracegen")
# A run that was killed could not remove its things, and its process id comes
# back some day.
remove || true
echo "$NAME" >"$OUT/last"
docker network create "$NAME" >/dev/null
for d in server client bad; do seen "$d"; done
START=$(date +%s)

# --- the parts -------------------------------------------------------------------

part A "the start"

# start ARGS...: a server with these arguments of `docker run`, under the one
# name that this part uses for its servers.
start() {
  docker rm -f -v "$NAME-start" >/dev/null 2>&1 || true
  docker run -d --name "$(named start)" --network "$NAME" -v "$OUT/bad":/access:ro "$@" "$SERVER_ID" >/dev/null
}

# said: the log of that server, kept for part G. says TEXT: whether it has TEXT.
said() { docker logs "$NAME-start" 2>&1 | tee -a "$OUT/servers.log"; }
says() { has "$(said)" "$1"; }

# refused LABEL TEXT ARGS...: such a server exits with code 2 and names TEXT.
refused() {
  label=$1
  text=$2
  shift 2
  start "$@"
  check "$label: exit code" "$(ended 30 "$NAME-start")" 2
  SAID=$(said)
  check "$label: the message has \"$text\"" "$(has "$SAID" "$text")" yes
}

refused "the image alone" NWDB_TOKEN
check "the image alone: the message has \"--auth-file\"" "$(has "$SAID" --auth-file)" yes
check "the image alone: the message has \"--no-auth\"" "$(has "$SAID" --no-auth)" yes
refused "a file without a credential" "no credential in it" -e NWDB_AUTH_FILE=/access/empty
refused "a short token" "the token must have 32 to 512" -e NWDB_AUTH_FILE=/access/short
# What the TLS library says about a key that does not belong to the certificate.
MISMATCH="keys may not be consistent: KeyMismatch"
refused "the key of another certificate" "key /access/other.key: $MISMATCH" -e NWDB_AUTH_FILE=/access/credentials \
  -e NWDB_TLS_CERT=/access/server.crt -e NWDB_TLS_KEY=/access/other.key

start -e NWDB_NO_AUTH=1 -p 127.0.0.1::4320
API=$(docker port "$NAME-start" 4320/tcp | head -n 1)
check "NWDB_NO_AUTH=1: /healthz" "$(poll 60 200 code "http://$API/healthz")" 200
check "NWDB_NO_AUTH=1: a request without a token" "$(code "http://$API/api/v1/stats")" 200
check "NWDB_NO_AUTH=1: it says that it serves everybody" "$(poll 10 yes says "serving everybody")" yes

(
  NWDB_TOKEN=$(token one)
  export NWDB_TOKEN
  start -e NWDB_TOKEN -p 127.0.0.1::4320
)
API=$(docker port "$NAME-start" 4320/tcp | head -n 1)
check "NWDB_TOKEN: /healthz" "$(poll 60 200 code "http://$API/healthz")" 200
check "NWDB_TOKEN: a request without the token" "$(code "http://$API/api/v1/stats")" 401
check "NWDB_TOKEN: a request with it" "$(code "http://$API/api/v1/stats" -H "@$OUT/one.header")" 200
check "NWDB_TOKEN: it says that there is no TLS" "$(poll 10 yes says "without TLS")" yes
docker rm -f -v "$NAME-start" >/dev/null

part B "the HTTP API"
docker run -d --name "$(named server)" --network "$NAME" --cpus 2 --memory 1g -v "$OUT/server":/access:ro \
  -e NWDB_AUTH_FILE=/access/credentials -e NWDB_TLS_CERT=/access/server.crt -e NWDB_TLS_KEY=/access/server.key \
  -p 127.0.0.1::4317 -p 127.0.0.1::4320 "$SERVER_ID" >/dev/null
API=$(docker port "$SERVER" 4320/tcp | head -n 1)
STATS="https://$API/api/v1/stats"
[ "$(poll 60 200 code "https://$API/healthz")" = 200 ] || fail "the server did not become ready"
check "/healthz without a token" "$(code "https://$API/healthz")" 200
check "/api/v1/stats without a token" "$(code "$STATS")" 401
check "/api/v1/stats with the token that may only send" "$(code "$STATS" -H "@$OUT/ingest.header")" 403
check "/api/v1/stats with the token that may read" "$(code "$STATS" -H "@$OUT/read.header")" 200
check "/api/v1/stats with that token as the password of Basic" "$(code "$STATS" -K "$OUT/read.basic")" 200
check "http:// gets no answer in HTTP" "$(code "http://$API/healthz")" 000
# warned FILE: whether the server says that others can read FILE.
warned() { has "$(docker logs "$SERVER" 2>&1)" "$1 can be read by other users"; }
check "the server warns that others can read the credentials" \
  "$(poll 10 yes warned "credentials file /access/credentials")" yes
check "the server warns that others can read the key" "$(poll 10 yes warned "key /access/server.key")" yes

part C "a Collector"

# collector TOKEN: a Collector that sends with this token. It gets one CPU,
# because with a token that is refused the otelarrow exporter opens its streams
# again and again without a pause, on as many CPUs as there are.
collector() {
  AC_TOKEN=$(token "$1") docker run -d --name "$(named collector)" --network "$NAME" --cpus 1 \
    -e AC_TOKEN -e AC_SERVER="$SERVER" -v "$OUT/client":/access:ro \
    -v "$ROOT/scripts/access-check/collector.yaml":/etc/collector.yaml:ro \
    "$COLLECTOR_IMAGE" --config /etc/collector.yaml >/dev/null
  [ "$(poll 60 yes logged "Everything is ready" "")" = yes ] || {
    docker logs --tail 10 "$COLL" 2>&1 | clean >&2
    fail "the Collector did not become ready"
  }
}

# logged TEXT TEXT: whether one line of the Collector's log has both.
logged() { docker logs "$COLL" 2>&1 | grep -F -e "$1" | grep -q -F -e "$2" && echo yes || echo no; }

# through PORT SEED: sends 100 traces to that receiver of the Collector.
through() {
  docker run --rm --name "$(named gen)" --network "$NAME" "$GEN_ID" --topology --traces 100 --seed "$2" \
    --otlp-endpoint "$COLL:$1" >"$OUT/gen.json" 2>"$OUT/gen.log" || {
    clean <"$OUT/gen.log" >&2
    fail "the generator could not send to the Collector"
  }
}

# gen_spans: the distinct spans in the generator's summary, 0 without one.
gen_spans() { sed -n 's/^  "spans": *\([0-9]*\).*/\1/p' "$OUT/gen.json" | grep . || echo 0; }

collector ingest
through 4317 11
SENT=$(gen_spans)
check "the spans of the otlp exporter are at the API" "$(poll 90 "$SENT" spans)" "$SENT"
through 4318 12
SENT=$((SENT + $(gen_spans)))
check "with them the spans of the otelarrow exporter" "$(poll 90 "$SENT" spans)" "$SENT"
check "the second half came over Arrow" "$(poll 10 yes counted arrow_streams_opened 1)" yes
docker rm -f -v "$COLL" >/dev/null

part D "a wrong token"
collector two
through 4317 13
through 4318 14
check "the otlp exporter logs Unauthenticated" \
  "$(poll 60 yes logged '"otelcol.component.id": "otlp"' "code = Unauthenticated")" yes
# This exporter writes the status as its number.
check "the otelarrow exporter logs status 16" \
  "$(poll 60 yes logged '"otelcol.component.id": "otelarrow"' '"code": 16')" yes
echo "  ($(docker logs "$COLL" 2>&1 | grep "code = Unauthenticated" | clean | head -n 1 | cut -c1-600))"
docker rm -f -v "$COLL" >/dev/null
check "nothing arrived" "$(spans)" "$SENT"
check "auth_refused_otlp counts" "$(poll 10 yes counted auth_refused_otlp 1)" yes

part E "psql"
VERIFY="sslmode=verify-full sslrootcert=/access/ca.crt"

# sql TOKEN SETTINGS: what psql prints, errors included, for a count of the
# distinct spans. TOKEN is none for no password.
sql() {
  PGPASSWORD=$([ "$1" = none ] || token "$1") docker run --rm --name "$(named psql)" --network "$NAME" \
    -v "$OUT/client":/access:ro -e PGPASSWORD -e PGCONNECT_TIMEOUT=10 "$PSQL_IMAGE" \
    psql "host=$SERVER port=4322 user=any dbname=nwdb $2" -w -X -A -t \
    -c 'select count(distinct span_id) from spans' 2>&1 | clean
}

# sql_refused LABEL TEXT TOKEN SETTINGS: psql does not get a count but TEXT.
sql_refused() {
  got=$(sql "$3" "$4")
  check "$1" "$(has "$got" "$2")" yes
  echo "  ($got)"
}

check "a count with the token that may read" "$(sql read "$VERIFY")" "$SENT"
sql_refused "without a password" "no password supplied" none "$VERIFY"
sql_refused "with the token that may only send" "the credential does not have the read right" ingest "$VERIFY"
sql_refused "with a wrong token" "password authentication failed" two "$VERIFY"
sql_refused "with sslmode=disable" "this server accepts encrypted connections only" read "sslmode=disable"
HANDSHAKES=$(jnum "$(get /api/v1/stats)" tls_handshakes_failed)
sql_refused "with another authority" "certificate verify failed" read "sslmode=verify-full sslrootcert=/access/other.crt"
check "auth_refused_sql counts" "$(poll 10 yes counted auth_refused_sql 2)" yes
check "tls_handshakes_failed counts that one" \
  "$(poll 10 yes counted tls_handshakes_failed $((HANDSHAKES + 1)))" yes

part F "rotation under load"

# send NAME TOKEN SEED DURATION: a generator in the background that sends to
# the server over TLS with this token, in real time.
send() {
  AC_TOKEN=$(token "$2") docker run -d --name "$(named "gen-$1")" --network "$NAME" -v "$OUT/client":/access:ro \
    -e AC_TOKEN "$GEN_ID" --topology --paced --trace-rate 2 --seed "$3" --duration "$4" \
    --otlp-endpoint "$SERVER:4317" --otlp-ca-file /access/ca.crt --otlp-token-env AC_TOKEN >/dev/null
}
arriving() { [ "$(spans)" -gt "$SENT" ] && echo yes || echo no; }

# A session of psql with token 1 that asks one question and is then left alone
# until /tmp/go exists.
PGPASSWORD=$(token one) docker run -d --name "$(named idle)" --network "$NAME" -v "$OUT/client":/access:ro \
  -e PGPASSWORD "$PSQL_IMAGE" sh -c '
    { echo "select 40 + 2;"; until [ -e /tmp/go ]; do sleep 1; done; echo "select 40 + 3;"; } |
      psql "$1" -w -X -A -t' sh "host=$SERVER port=4322 user=any dbname=nwdb $VERIFY" >/dev/null
# idle: the state of its connection. CLOSE_WAIT is one that the server has closed.
idle() { docker exec "$NAME-idle" netstat -tn | awk '$5 ~ /:4322$/ {print $6}'; }
answered() { docker logs "$NAME-idle" 2>/dev/null; }
check "a session of psql with token 1" "$(poll 30 42 answered)" 42

# With these two seeds the longest agent run ends early, which is what a paced
# run waits for: 333 and 263 seconds after its start.
send first one 162 150s
check "a generator sends with token 1" "$(poll 60 yes arriving)" yes
sleep 10
put "$OUT/credentials.2" credentials
check "token 2 is accepted within 45 s" "$(poll 45 200 code "$STATS" -H "@$OUT/two.header")" 200
send second two 258 60s
put "$OUT/second.crt" server.crt
# The server reads the files every 30 s. The key follows only when it has read
# the new certificate with the old key.
kept() { has "$(docker logs "$SERVER" 2>&1)" "server.key: $MISMATCH; what was read before stays in use"; }
check "the new certificate with the old key is not taken" "$(poll 45 yes kept)" yes
check "before the key follows, the API shows the old certificate" "$(shown 4320)" "$(serial first)"
check "and answers" "$(code "$STATS" -H "@$OUT/two.header")" 200
put "$OUT/second.key" server.key
check "the API shows the new certificate within 45 s" "$(poll 45 "$(serial second)" shown 4320)" "$(serial second)"
check "and so does the OTLP port" "$(shown 4317)" "$(serial second)"
check "the first generator was sending all the time" "$(state "$NAME-gen-first")" running
echo "  (waiting for the generators, about four minutes)"
for g in first second; do
  got=$(ended 600 "$NAME-gen-$g")
  check "the $g generator was accepted to its end" "$got" 0
  [ "$got" = 0 ] || echo "  ($(docker logs "$NAME-gen-$g" 2>&1 | tail -n 1 | clean))"
  docker logs "$NAME-gen-$g" 2>/dev/null >"$OUT/gen.json"
  SENT=$((SENT + $(gen_spans)))
done
check "every span of both is at the API" "$(poll 30 "$SENT" spans)" "$SENT"

send late one 163 150s
check "a third generator sends with token 1" "$(poll 60 yes arriving)" yes
check "the session of psql is still open" "$(idle)" ESTABLISHED
put "$OUT/credentials.3" credentials
check "token 1 is refused within 45 s" "$(poll 45 401 code "$STATS" -H "@$OUT/one.header")" 401
check "the generator that goes on with it fails" "$(ended 60 "$NAME-gen-late")" 1
check "because it is Unauthenticated" "$(has "$(docker logs "$NAME-gen-late" 2>&1)" "code = Unauthenticated")" yes
check "the idle session of psql is closed within 90 s" "$(poll 90 CLOSE_WAIT idle)" CLOSE_WAIT
docker exec "$NAME-idle" touch /tmp/go
ended 30 "$NAME-idle" >/dev/null
check "and has been told why" \
  "$(has "$(docker logs "$NAME-idle" 2>&1)" "the credential of this session is no longer valid")" yes
check "a new session with token 2" "$(sql two "$VERIFY")" "$(spans)"

part G "leaks"
docker logs "$SERVER" >>"$OUT/servers.log" 2>&1
docker inspect -f '{{json .Args}}' "$SERVER" >"$OUT/args"
found() { grep -c -F -f "$OUT/all-tokens" "$1" || true; }
check "the search finds the four tokens where they are" "$(found "$OUT/credentials.2")" 4
check "no token is in the logs of the servers, as it is or as Basic sends it" "$(found "$OUT/servers.log")" 0
check "no token is in the arguments of the server" "$(found "$OUT/args")" 0

echo "$(($(date +%s) - START)) s without the builds"
[ "$BAD" = 0 ] || {
  echo "FAIL: $BAD of $N checks failed" >&2
  exit 1
}
echo "OK: $N checks"
