#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "$SCRIPT_DIR/.." && pwd)"
BUILD_DIR="${PG_BENCH_BUILD_DIR:-$SCRIPT_DIR/.build}"
mkdir -p "$BUILD_DIR"

MODE="mock"
ITERS=2000
WARMUP=100
POOL_MAX=8
CASES="all"
PG_IMAGE="${PG_IMAGE:-docker.io/library/postgres:18-alpine}"
PGHOST="${PGHOST:-127.0.0.1}"
PGPORT="${PGPORT:-5432}"
PGUSER="${PGUSER:-postgres}"
PGPASSWORD="${PGPASSWORD:-}"
PGDATABASE="${PGDATABASE:-postgres}"
PGSSLMODE="${PGSSLMODE:-disable}"
SKIP_SEED=0

while [[ $# -gt 0 ]]; do
    case "$1" in
        --mock)
            MODE="mock"
            shift
            ;;
        --postgres)
            MODE="postgres"
            shift
            ;;
        --podman)
            MODE="podman"
            shift
            ;;
        --iters)
            ITERS="$2"
            shift 2
            ;;
        --warmup)
            WARMUP="$2"
            shift 2
            ;;
        --pool-max)
            POOL_MAX="$2"
            shift 2
            ;;
        --cases)
            CASES="$2"
            shift 2
            ;;
        --skip-seed)
            SKIP_SEED=1
            shift
            ;;
        -h|--help)
            cat <<EOF
Usage: ./bench/run.sh [options]

Modes:
  --mock          Self-contained Go PG v3 wire-protocol mock server (default)
  --postgres      Connect to existing PostgreSQL using PGHOST/PGPORT/PGUSER/PGPASSWORD/PGDATABASE/PGSSLMODE
  --podman        Run ephemeral PostgreSQL container via podman (image: \$PG_IMAGE)

Options:
  --iters N       Base iteration count (default: 2000)
  --warmup N      Warmup iterations (default: 100)
  --pool-max N    Max pool connections for pool benchmarks (default: 8)
  --cases LIST    Comma-separated case names or 'all' (default: all)
  --skip-seed     Skip dropping/recreating pg_bench_users in postgres mode
EOF
            exit 0
            ;;
        *)
            echo "Unknown option: $1" >&2
            exit 1
            ;;
    esac
done

resolve_baf() {
    if [[ -n "${BAF_BIN:-}" ]]; then
        echo "$BAF_BIN"
        return 0
    fi
    if command -v baf >/dev/null 2>&1 && baf check "$REPO_ROOT" >/dev/null 2>&1; then
        command -v baf
        return 0
    fi
    local sibling="$REPO_ROOT/../baf/build/compiler/baf"
    if [[ -x "$sibling" ]]; then
        export BAF_STD_DIR="${BAF_STD_DIR:-$REPO_ROOT/../baf/std}"
        if [[ -z "${BAF_RUNTIME_LIB:-}" && -f "$REPO_ROOT/../baf/build/runtime/libbaf_runtime.a" ]]; then
            export BAF_RUNTIME_LIB="$REPO_ROOT/../baf/build/runtime/libbaf_runtime.a"
        fi
        echo "$sibling"
        return 0
    fi
    echo "Could not find a baf compiler capable of compiling $REPO_ROOT" >&2
    exit 1
}

BAF_BIN="$(resolve_baf)"
echo "Using baf: $BAF_BIN ($("$BAF_BIN" version))"
echo "Using go:  $(go version)"

echo "Building baf_bench (--optimized --cpu native)..."
"$BAF_BIN" build --optimized --cpu native "$SCRIPT_DIR/baf/main.baf" -o "$BUILD_DIR/baf_bench"

echo "Building go_bench..."
(
    cd "$SCRIPT_DIR/go"
    if [[ ! -f go.sum ]]; then
        go mod tidy
    fi
    go build -o "$BUILD_DIR/go_bench" .
)

CONTAINER_ID=""
cleanup_container() {
    if [[ -n "$CONTAINER_ID" ]]; then
        podman rm -f "$CONTAINER_ID" >/dev/null 2>&1 || true
    fi
}
trap cleanup_container EXIT

if [[ "$MODE" == "podman" ]]; then
    PGHOST="127.0.0.1"
    PGPORT="${PGPORT_PODMAN:-55432}"
    PGUSER="postgres"
    PGPASSWORD="pgbenchpassword"
    PGDATABASE="postgres"
    PGSSLMODE="disable"
    echo "Starting ephemeral PostgreSQL container ($PG_IMAGE) on 127.0.0.1:$PGPORT..."
    CONTAINER_ID="$(podman run --rm -d \
        -e POSTGRES_PASSWORD="$PGPASSWORD" \
        -p "127.0.0.1:${PGPORT}:5432" \
        "$PG_IMAGE" \
        -c fsync=off -c synchronous_commit=off -c max_connections=100)"
    echo "Waiting for PostgreSQL to accept connections..."
    ready=0
    for _ in $(seq 1 60); do
        if "$BUILD_DIR/go_bench" --host "$PGHOST" --port "$PGPORT" --user "$PGUSER" \
            --password "$PGPASSWORD" --database "$PGDATABASE" --sslmode "$PGSSLMODE" --seed >/dev/null 2>&1; then
            ready=1
            break
        fi
        sleep 0.5
    done
    if [[ "$ready" -ne 1 ]]; then
        echo "PostgreSQL container failed to become ready" >&2
        podman logs "$CONTAINER_ID" >&2 || true
        exit 1
    fi
    SKIP_SEED=1
fi

if [[ "$MODE" != "mock" && "$SKIP_SEED" -eq 0 ]]; then
    echo "Seeding pg_bench_users on $PGHOST:$PGPORT/$PGDATABASE..."
    "$BUILD_DIR/go_bench" \
        --host "$PGHOST" --port "$PGPORT" --user "$PGUSER" \
        --password "$PGPASSWORD" --database "$PGDATABASE" \
        --sslmode "$PGSSLMODE" --seed
fi

python3 - "$MODE" "$BUILD_DIR" "$PGHOST" "$PGPORT" "$PGUSER" "$PGPASSWORD" "$PGDATABASE" "$PGSSLMODE" \
    "$ITERS" "$WARMUP" "$POOL_MAX" "$CASES" <<'PYEOF'
import json
import os
import subprocess
import sys

(mode, build_dir, host, port, user, password, database, sslmode,
 iters, warmup, pool_max, cases) = sys.argv[1:]

cpus = sorted(os.sched_getaffinity(0)) if hasattr(os, "sched_getaffinity") else []
if mode == "mock" and len(cpus) >= 2:
    half = min(4, len(cpus) // 2)
    server_cpus = cpus[:half]
    client_cpus = cpus[half:half + min(4, len(cpus) - half)]
elif len(cpus) >= 4:
    client_cpus = cpus[:4]
    server_cpus = []
else:
    server_cpus = []
    client_cpus = []

def pin(cpuset):
    if not cpuset:
        return None
    def _fn():
        os.sched_setaffinity(0, cpuset)
    return _fn

def run_with_rss(cmd, env, cpuset):
    proc = subprocess.Popen(
        cmd,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
        env=env,
        preexec_fn=pin(cpuset),
    )
    stdout_chunks = []
    stderr_chunks = []
    import selectors
    sel = selectors.DefaultSelector()
    sel.register(proc.stdout, selectors.EVENT_READ)
    sel.register(proc.stderr, selectors.EVENT_READ)
    while sel.get_map():
        for key, _ in sel.select():
            data = key.fileobj.read()
            if not data:
                sel.unregister(key.fileobj)
            elif key.fileobj is proc.stdout:
                stdout_chunks.append(data)
            else:
                stderr_chunks.append(data)
    _, status, rusage = os.wait4(proc.pid, 0)
    proc.returncode = os.waitstatus_to_exitcode(status)
    stdout = "".join(stdout_chunks)
    stderr = "".join(stderr_chunks)
    if proc.returncode != 0:
        raise RuntimeError(f"Command failed ({proc.returncode}): {' '.join(cmd)}\n{stderr}\n{stdout}")
    rss_mib = rusage.ru_maxrss / 1024.0
    rows = [json.loads(line) for line in stdout.splitlines() if line.strip()]
    return rows, rss_mib

server_proc = None
try:
    if mode == "mock":
        server_proc = subprocess.Popen(
            [os.path.join(build_dir, "go_bench"), "--server", "--listen", "127.0.0.1:0"],
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            preexec_fn=pin(server_cpus),
        )
        line = server_proc.stdout.readline().strip()
        if not line.startswith("PORT="):
            raise RuntimeError(f"Mock server failed to start: {line} {server_proc.stderr.read()}")
        port = line.split("=", 1)[1]
        user = "postgres"
        password = ""
        database = "postgres"
        sslmode = "disable"

    common = [
        "--host", host,
        "--port", str(port),
        "--user", user,
        "--password", password,
        "--database", database,
        "--sslmode", sslmode,
        "--iters", iters,
        "--warmup", warmup,
        "--pool-max", pool_max,
        "--cases", cases,
    ]
    env = dict(os.environ)
    if client_cpus:
        env["GOMAXPROCS"] = str(len(client_cpus))

    print(f"\nMode: {mode} | Target: {host}:{port} | CPUs: server={server_cpus or 'unpinned'}, client={client_cpus or 'unpinned'}")
    print(f"Params: iters={iters}, warmup={warmup}, pool_max={pool_max}, cases={cases}\n")

    drivers = [
        ("baf", [os.path.join(build_dir, "baf_bench")] + common),
        ("pgx-exec", [os.path.join(build_dir, "go_bench"), "--mode", "exec"] + common),
        ("pgx-default", [os.path.join(build_dir, "go_bench"), "--mode", "default"] + common),
    ]

    results = {}
    order = []
    rss = {}
    for drv, cmd in drivers:
        rows, peak_mib = run_with_rss(cmd, env, client_cpus)
        rss[drv] = peak_mib
        for r in rows:
            c = r["case"]
            if c not in results:
                results[c] = {}
                order.append(c)
            results[c][drv] = r

    hdr = (
        f"| {'case':<14} | {'baf ops/s':>10} | {'baf p50':>8} | {'baf p99':>8} | "
        f"{'exec ops/s':>10} | {'exec p50':>8} | {'baf/exec':>8} | "
        f"{'def ops/s':>10} | {'def p50':>8} | {'baf/def':>7} | {'chk':>4} |"
    )
    sep = (
        f"|{'-'*16}|{'-'*12}|{'-'*10}|{'-'*10}|"
        f"{'-'*12}|{'-'*10}|{'-'*10}|"
        f"{'-'*12}|{'-'*10}|{'-'*9}|{'-'*6}|"
    )
    print(hdr)
    print(sep)
    mismatches = 0
    for c in order:
        b = results[c].get("baf")
        e = results[c].get("pgx-exec")
        d = results[c].get("pgx-default")
        chks = {r["checksum"] for r in (b, e, d) if r is not None}
        chk_ok = len(chks) <= 1
        if not chk_ok:
            mismatches += 1
        r_exec = f"{b['ops_per_sec'] / e['ops_per_sec']:.2f}x" if (b and e and e["ops_per_sec"] > 0) else "-"
        r_def = f"{b['ops_per_sec'] / d['ops_per_sec']:.2f}x" if (b and d and d["ops_per_sec"] > 0) else "-"
        print(
            f"| {c:<14} | {b['ops_per_sec']:>10,.0f} | {b['p50_us']:>6.1f}us | {b['p99_us']:>6.1f}us | "
            f"{e['ops_per_sec']:>10,.0f} | {e['p50_us']:>6.1f}us | {r_exec:>8} | "
            f"{d['ops_per_sec']:>10,.0f} | {d['p50_us']:>6.1f}us | {r_def:>7} | {'OK' if chk_ok else 'DIFF':>4} |"
        )
    print()
    print(
        "Peak RSS: "
        + ", ".join(f"{drv}={rss[drv]:.1f} MiB" for drv, _ in drivers)
    )
    print("Note: 'pgx-exec' uses QueryExecModeExec (unnamed stmt, text format, no statement cache).")
    print("      'pgx-default' uses QueryExecModeCacheStatement (statement cache + binary format).")
    print("      'baf' uses its default per-connection statement cache and binary format when OIDs support it.")
    if mismatches:
        raise RuntimeError(f"{mismatches} benchmark case(s) had checksum mismatches!")
finally:
    if server_proc is not None:
        server_proc.terminate()
        try:
            server_proc.wait(timeout=5)
        except subprocess.TimeoutExpired:
            server_proc.kill()
            server_proc.wait()
PYEOF
