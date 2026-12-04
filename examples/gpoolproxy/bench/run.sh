#!/usr/bin/env bash
# Runs pkg/pgproxy's BenchmarkThroughput against PgBouncer, PgCat, Odyssey and
# gpoolproxy, all started here against one PostgreSQL with the same settings:
# transaction pooling, POOL_SIZE server connections, prepared statements
# tracked, 4,000 clients accepted. A pooler whose binary is not given is left
# out, so a partial comparison still runs.
#
#   PGBOUNCER_BIN=pgbouncer PGCAT_BIN=…/pgcat ODYSSEY_BIN=…/odyssey \
#   PGHOST=127.0.0.1 PGPORT=5432 PGUSER=postgres PGPASSWORD=postgres \
#   TLS=0 CLIENTS=1,8,32,128,1024,3000 PASSES=3 ./run.sh
#
# Set SKIP_DIRECT=1 to leave out the direct-to-PostgreSQL baseline.
#
# TLS=1 encrypts both legs: client to pooler, and pooler to PostgreSQL, which
# must then have ssl=on. That is the shape of a pooler on its own host.
# Odyssey verifies the server's certificate even in "require" mode, so give it
# SERVER_CA (PostgreSQL's server.crt, if self-signed).
#
# Results go to $OUT (default ./results-<timestamp>.txt) as raw `go test`
# output; summarize.py turns them into medians per pooler and client count.
set -euo pipefail

here=$(cd "$(dirname "$0")" && pwd)
repo=$(cd "$here/../../.." && pwd)

: "${PGHOST:=127.0.0.1}" "${PGPORT:=5432}" "${PGUSER:=postgres}" "${PGPASSWORD:=postgres}" "${PGDATABASE:=postgres}"
: "${POOL_SIZE:=16}" "${WORKERS:=$(nproc)}" "${TLS:=0}" "${PASSES:=3}" "${QUERIES:=40000}"
: "${CLIENTS:=1,8,32,128,1024,3000}"
: "${OUT:=$PWD/results-$(date +%Y%m%d-%H%M%S).txt}"

work=$(mktemp -d)
pids=()
cleanup() {
	for pid in "${pids[@]}"; do kill "$pid" 2>/dev/null || true; done
	wait 2>/dev/null || true
	rm -rf "$work"
}
trap cleanup EXIT

ulimit -n 20000 2>/dev/null || ulimit -n "$(ulimit -Hn)"

client_ssl=disable
server_ssl=disable
if [[ $TLS == 1 ]]; then
	client_ssl=require
	server_ssl=require
	openssl req -x509 -newkey rsa:2048 -nodes -days 1 -subj /CN=localhost \
		-keyout "$work/tls.key" -out "$work/tls.crt" 2>/dev/null
	chmod 600 "$work/tls.key"
fi

# wait_port blocks until something accepts on a port, or fails after 10 s.
wait_port() {
	for _ in $(seq 100); do
		(exec 3<>"/dev/tcp/127.0.0.1/$1") 2>/dev/null && return 0
		sleep 0.1
	done
	echo "nothing listening on $1" >&2
	return 1
}

# connect_timeout turns a pooler that stops accepting into a failed case
# rather than a benchmark that waits forever.
url() { echo "postgres://$PGUSER:$PGPASSWORD@127.0.0.1:$1/$PGDATABASE?sslmode=$client_ssl&connect_timeout=60"; }

export DATABASE_URL="postgres://$PGUSER:$PGPASSWORD@$PGHOST:$PGPORT/$PGDATABASE?sslmode=$server_ssl"

if [[ -n ${PGBOUNCER_BIN:-} ]]; then
	printf '"%s" "%s"\n' "$PGUSER" "$PGPASSWORD" >"$work/userlist.txt"
	tls_conf=""
	[[ $TLS == 1 ]] && tls_conf="client_tls_sslmode = require
client_tls_cert_file = $work/tls.crt
client_tls_key_file = $work/tls.key
server_tls_sslmode = require"
	cat >"$work/pgbouncer.ini" <<CONF
[databases]
$PGDATABASE = host=$PGHOST port=$PGPORT dbname=$PGDATABASE
[pgbouncer]
listen_addr = 127.0.0.1
listen_port = 6432
unix_socket_dir =
auth_type = scram-sha-256
auth_file = $work/userlist.txt
pool_mode = transaction
default_pool_size = $POOL_SIZE
max_client_conn = 4000
listen_backlog = 4096
max_prepared_statements = 512
$tls_conf
CONF
	# PgBouncer refuses to run as root; in a container that is often who we are.
	as_user=()
	if [[ $EUID == 0 ]]; then
		chmod 755 "$work"
		chown nobody "$work/userlist.txt" "$work"/tls.* 2>/dev/null || true
		as_user=(setpriv --reuid=nobody --regid=nogroup --clear-groups)
	fi
	"${as_user[@]}" "$PGBOUNCER_BIN" -q "$work/pgbouncer.ini" &
	pids+=($!)
	export PGBOUNCER_URL=$(url 6432) PGBOUNCER_PID=$!
	wait_port 6432
fi

if [[ -n ${PGCAT_BIN:-} ]]; then
	tls_conf="server_tls = false"
	[[ $TLS == 1 ]] && tls_conf="tls_certificate = \"$work/tls.crt\"
tls_private_key = \"$work/tls.key\"
server_tls = true
verify_server_certificate = false"
	cat >"$work/pgcat.toml" <<CONF
[general]
host = "127.0.0.1"
port = 6433
admin_username = "pgcat"
admin_password = "pgcat"
worker_threads = $WORKERS
log_client_connections = false
log_client_disconnections = false
$tls_conf

[pools.$PGDATABASE]
pool_mode = "transaction"
prepared_statements_cache_size = 512

[pools.$PGDATABASE.users.0]
username = "$PGUSER"
password = "$PGPASSWORD"
pool_size = $POOL_SIZE

[pools.$PGDATABASE.shards.0]
servers = [["$PGHOST", $PGPORT, "primary"]]
database = "$PGDATABASE"
CONF
	RUST_LOG=error "$PGCAT_BIN" "$work/pgcat.toml" >"$work/pgcat.log" 2>&1 &
	pids+=($!)
	export PGCAT_URL=$(url 6433) PGCAT_PID=$!
	wait_port 6433
fi

if [[ -n ${ODYSSEY_BIN:-} ]]; then
	listen_tls='tls "disable"'
	storage_tls='tls "disable"'
	if [[ $TLS == 1 ]]; then
		listen_tls="tls \"require\"
	tls_cert_file \"$work/tls.crt\"
	tls_key_file \"$work/tls.key\""
		# Odyssey checks the server's certificate even under "require", so
		# it needs the CA that signed it: SERVER_CA, or PostgreSQL's own
		# certificate when it is self-signed.
		storage_tls="tls \"require\"${SERVER_CA:+
	tls_ca_file \"$SERVER_CA\"}"
	fi
	cat >"$work/odyssey.conf" <<CONF
daemonize no
log_to_stdout no
log_format "%p %t %l [%i %s] (%c) %m\n"
log_file "$work/odyssey.log"
log_session no
log_stats no
log_config no
workers $WORKERS
resolvers 1
nodelay yes
locks_dir "$work"
unix_socket_dir "$work"
unix_socket_mode "0644"
listen {
	host "127.0.0.1"
	port 6434
	backlog 4096
	$listen_tls
}
storage "postgres_server" {
	type "remote"
	host "$PGHOST"
	port $PGPORT
	$storage_tls
}
database default {
	user default {
		authentication "scram-sha-256"
		password "$PGPASSWORD"
		storage "postgres_server"
		storage_user "$PGUSER"
		storage_password "$PGPASSWORD"
		pool "transaction"
		pool_size $POOL_SIZE
		pool_timeout 0
		pool_reserve_prepared_statement yes
		client_max 4000
		client_fwd_error yes
	}
}
CONF
	"$ODYSSEY_BIN" "$work/odyssey.conf" &
	pids+=($!)
	export ODYSSEY_URL=$(url 6434) ODYSSEY_PID=$!
	wait_port 6434
fi

proxy_bin=${GPOOLPROXY_BIN:-$work/gpoolproxy}
if [[ -z ${GPOOLPROXY_BIN:-} ]]; then
	(cd "$repo/examples/gpoolproxy" && go build -trimpath -ldflags='-s -w' -o "$proxy_bin" .)
fi
printf '%s\n' "$PGPASSWORD" | "$proxy_bin" hash 2>/dev/null | sed "s/^/$PGUSER:/" >"$work/proxy-users.txt"
chmod 600 "$work/proxy-users.txt"
tls_flags=()
[[ $TLS == 1 ]] && tls_flags=(-tls-cert "$work/tls.crt" -tls-key "$work/tls.key")
GPOOLPROXY_UPSTREAM=$DATABASE_URL "$proxy_bin" -listen 127.0.0.1:6435 \
	-userlist "$work/proxy-users.txt" -max-conns "$POOL_SIZE" -max-clients 4000 "${tls_flags[@]}" &
pids+=($!)
export PROXY_URL=$(url 6435) PROXY_PID=$!
wait_port 6435

# GPOOLPROXY_BASE_BIN runs a second build alongside, reported as
# gpoolproxy-base, to measure a change against what it replaces.
if [[ -n ${GPOOLPROXY_BASE_BIN:-} ]]; then
	GPOOLPROXY_UPSTREAM=$DATABASE_URL "$GPOOLPROXY_BASE_BIN" -listen 127.0.0.1:6436 \
		-userlist "$work/proxy-users.txt" -max-conns "$POOL_SIZE" -max-clients 4000 "${tls_flags[@]}" &
	pids+=($!)
	export PROXY_BASE_URL=$(url 6436) PROXY_BASE_PID=$!
	wait_port 6436
fi

export GPOOL_BENCH_CLIENTS=$CLIENTS
[[ ${SKIP_DIRECT:-0} == 1 ]] && export GPOOL_BENCH_SKIP_DIRECT=1
cd "$repo/pkg/pgproxy"
# Passes are separate runs rather than -count, which repeats one case back to
# back: interleaving every pooler at every client count, pass after pass, is
# what keeps the machine's drift from landing on one of them.
go test -c -o "$work/pgproxy.test" .
: >"$OUT"
for pass in $(seq "$PASSES"); do
	echo "# pass $pass" | tee -a "$OUT"
	"$work/pgproxy.test" -test.run '^$' -test.bench '^BenchmarkThroughput$' \
		-test.benchtime "${QUERIES}x" -test.timeout 2h | tee -a "$OUT" || true
done
echo "raw results: $OUT" >&2
