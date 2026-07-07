#!/usr/bin/env bash
#
# repro-over-replicated.sh — reproduce the CockroachDB v22.1 replication-factor
# collapse in which a liveness-blind leaseholder down-replicates healthy RF-5
# ranges and removes LIVE replicas.
#
# The bug. The allocator sizes each range as
# GetNeededVoters(num_replicas, GetNodeCount()). GetNodeCount() counts
# active-membership records in an in-memory, gossip-fed liveness cache — a
# look-aside cache with no KV-scan fallback on the read path. A node that
# restarts while the node-liveness range has lost quorum cannot fill that cache,
# so it under-counts the cluster. GetNeededVoters(5, <=4) == 3, so the
# leaseholder judges an otherwise-healthy RF-5 range over-replicated and removes
# a voter. Being liveness-blind, it selects against replicas it cannot see are
# alive; the range is left below quorum.
#
# What this script isolates. It reproduces specifically the "range
# over-replicated" removal of LIVE replicas, with server.time_until_store_dead
# set to ten years so the separate "store dead" removal path is unreachable by
# construction. That isolation is also the finding: raising the dead-node timeout
# does NOT prevent the collapse. The downshift never reads the timeout; an
# infinite timeout only reclassifies a down node from "dead" to "unavailable",
# which drops it from BOTH the live and dead replica lists — so the allocator
# skips the dead-removal branch and falls through to the over-replication branch,
# removing a LIVE replica instead of the dead one.
#
# Staging, per attempt, on a 5-node single-store loopback cluster at RF 5:
#   - n5 stays down the whole attempt. Its liveness record never returns during
#     the window, so a cold cache tops out at 4 active records (need stays 3).
#   - n3, n4 are the "flicker" pair: killed alongside n5 to drop the liveness
#     range below quorum, then revived TOGETHER to restore a committing quorum.
#   - n1, n2 are killed AND restarted, so they come up blind (empty cache).
#     Every target lease is parked on them first, so a blind node can re-lease
#     its ranges using only its own record and run the allocator on them.
#
# Two facts make a *committed* trim (not just a logged decision) reliable:
#   1. Revive TWO nodes, not one. A replication change is refused unless the
#      resulting configuration keeps a cache-live majority (CanMakeProgress).
#      Removing a live voter from RF-5 yields a 4-voter config whose quorum is 3;
#      with only 3 nodes up that leaves 2 live (the removed voter was itself one
#      of the live nodes) — uncommittable. With 4 nodes up it leaves 3 live and
#      commits, while GetNeededVoters(5, 4) == 3 still holds because n5's record
#      is absent.
#   2. Many ranges + a replicate-queue hammer. Each RF-5 range is an independent
#      race ticket. The queue is forced through the admin enqueue_range endpoint,
#      whose handler acquires the range lease itself before processing, so it
#      needs no SQL layer (which is down during the wedge).
#
# The remaining race is inherent to the bug. The same quorum recovery that lets a
# blind leaseholder commit also re-gossips the full liveness set and refills the
# count to 5. The trim must be DECIDED while the count is still <= 4; the commit
# does not re-check the count. Hence the attempt loop — though in practice this
# reproduces on the first attempt.
#
# Requires: a CockroachDB v22.1 `cockroach` binary (set $CRDB), plus bash, curl,
# and timeout(1). Node/store IDs are assigned in join order, so the cluster is
# started strictly sequentially and the directory<->id mapping is asserted.
#
# Usage:    ./repro-over-replicated.sh
# Tunables: CRDB, CLUSTER_DIR, NUM_RANGES, MAX_ATTEMPTS, WEDGE, SETTLE, WATCH,
#           PAR (environment variables; see below).

set -uo pipefail

# ---------------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------------

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"

# Path to a v22.1 cockroach binary. Override with $CRDB.
CRDB="${CRDB:-cockroach}"
CLUSTER_DIR="${CLUSTER_DIR:-$SCRIPT_DIR/crdb-cluster}"

# Five single-store nodes on loopback. Node i listens on RPC_BASE+i / HTTP_BASE+i.
INDICES=(1 2 3 4 5)
RPC_BASE=26256
HTTP_BASE=8079

# Roles per attempt (see the header for the full rationale).
SURVIVORS=(1 2)     # killed AND restarted -> blind leaseholders holding parked leases.
FLICKER=(3 4)       # killed, then revived together to restore a committing quorum.
ABSENT=5            # stays down; its liveness record is absent -> node count tops at 4.

NUM_RANGES="${NUM_RANGES:-32}"      # target ranges to create (more = more race tickets).
MAX_ATTEMPTS="${MAX_ATTEMPTS:-20}"
WEDGE="${WEDGE:-6}"                 # seconds with 3 nodes down before restarting survivors.
SETTLE="${SETTLE:-8}"              # seconds for restarted survivors to come up blind/wedged.
WATCH="${WATCH:-25}"               # seconds to watch for a committed trim after the flicker.
PAR="${PAR:-8}"                    # replicate-queue hammer shards per node.
SQL_TIMEOUT="${SQL_TIMEOUT:-8}"
HEAL_TIMEOUT="${HEAL_TIMEOUT:-300}"
LIVE_TIMEOUT="${LIVE_TIMEOUT:-120}"

# vmodule that logs the allocator's replica-count decision to each cockroach.log.
VMODULE="${VMODULE:-replicate_queue=3,allocator=3}"

# --join list: every node, so any one can bootstrap the gossip mesh.
JOIN=""
for i in "${INDICES[@]}"; do
  JOIN+="127.0.0.1:$((RPC_BASE + i)),"
done
JOIN="${JOIN%,}"

# Sentinel that tells the background hammer loops to stop.
STOP_FLAG="$CLUSTER_DIR/.hammer-stop"

declare -A NODE_PID=()
declare -A NODE_UP=()
HAMMER_PIDS=()
TARGET_RIDS=()
DECISIONS_TOTAL=0
DECISION_SAMPLE=""

# ---------------------------------------------------------------------------
# Logging and lifecycle
# ---------------------------------------------------------------------------

timestamp() { date -u '+%Y-%m-%dT%H:%M:%S.%3NZ'; }
log()       { printf '%s  %s\n' "$(timestamp)" "$*"; }
die()       { printf '%s  FATAL: %s\n' "$(timestamp)" "$*" >&2; exit 1; }

banner() {
  printf '\n========================================================================\n'
  printf '  %s\n' "$*"
  printf '========================================================================\n\n'
}

# Kill the hammer loops and every node on any exit (success, failure, Ctrl-C).
cleanup() {
  touch "$STOP_FLAG" 2>/dev/null || true
  local pid
  for pid in "${HAMMER_PIDS[@]:-}"; do
    [[ -n "$pid" ]] && kill "$pid" 2>/dev/null || true
  done
  local i
  for i in "${INDICES[@]}"; do
    pid="${NODE_PID[$i]:-}"
    [[ -n "$pid" ]] && kill -9 "$pid" 2>/dev/null || true
  done
}
trap cleanup EXIT INT TERM

# ---------------------------------------------------------------------------
# SQL helpers
# ---------------------------------------------------------------------------

host_of() { printf '127.0.0.1:%d' "$((RPC_BASE + $1))"; }
http_of() { printf '127.0.0.1:%d' "$((HTTP_BASE + $1))"; }

# host:port of the first node currently marked up (for cluster-wide queries).
live_host() {
  local i
  for i in "${INDICES[@]}"; do
    if [[ "${NODE_UP[$i]:-0}" == 1 ]]; then
      host_of "$i"
      return 0
    fi
  done
  return 1
}

# Run a statement, discarding output; die on failure (setup only).
sql_must() {
  local host="$1" query="$2"
  timeout "$SQL_TIMEOUT" "$CRDB" sql --insecure --host="$host" -e "$query" >/dev/null 2>&1 \
    || die "SQL failed on $host: $query"
}

# Run a single-value query; print the value, or nothing on error/timeout.
sql_scalar() {
  local host="$1" query="$2" out
  out=$(timeout "$SQL_TIMEOUT" "$CRDB" sql --insecure --host="$host" --format=csv -e "$query" 2>/dev/null) \
    || return 1
  printf '%s\n' "$out" | sed -n '2p'
}

# Run a query; print data rows (no header), or nothing on error.
sql_csv() {
  local host="$1" query="$2"
  timeout "$SQL_TIMEOUT" "$CRDB" sql --insecure --host="$host" --format=csv -e "$query" 2>/dev/null \
    | tail -n +2
}

# ---------------------------------------------------------------------------
# Node lifecycle
# ---------------------------------------------------------------------------

start_node() {
  local i="$1"
  local dir="$CLUSTER_DIR/n$i"
  mkdir -p "$dir/logs"

  # A short scan interval keeps the background replicate scanner re-enqueuing
  # replicas as reinforcement for the explicit hammer, and speeds healing.
  COCKROACH_SCAN_INTERVAL=30s \
  "$CRDB" start \
    --insecure \
    --store="path=$dir" \
    --listen-addr="$(host_of "$i")" \
    --advertise-addr="$(host_of "$i")" \
    --http-addr="$(http_of "$i")" \
    --join="$JOIN" \
    --locality="node=n$i" \
    --vmodule="$VMODULE" \
    --cache=64MiB \
    --max-sql-memory=128MiB \
    >"$dir/stdout.log" 2>&1 &

  NODE_PID[$i]=$!
  NODE_UP[$i]=1
}

# SIGKILL a node and wait for the process to exit, so a restart on the same
# store does not race a still-dying process.
kill_node() {
  local i="$1"
  local pid="${NODE_PID[$i]:-}"
  if [[ -n "$pid" ]]; then
    kill -9 "$pid" 2>/dev/null || true
    local _try
    for _try in $(seq 10); do
      kill -0 "$pid" 2>/dev/null || break
      sleep 0.2
    done
  fi
  NODE_UP[$i]=0
  NODE_PID[$i]=""
}

node_log() { printf '%s/n%s/logs/cockroach.log' "$CLUSTER_DIR" "$1"; }

wait_for_n_live() {
  local want="$1"
  local deadline=$((SECONDS + LIVE_TIMEOUT))
  local host count
  while (( SECONDS < deadline )); do
    if host=$(live_host); then
      count=$(sql_scalar "$host" "SELECT count(*) FROM crdb_internal.gossip_nodes WHERE is_live") || count=""
      [[ "$count" == "$want" ]] && return 0
    fi
    sleep 1
  done
  return 1
}

# ---------------------------------------------------------------------------
# Target ranges: creation, lease parking, readiness
# ---------------------------------------------------------------------------

rid_list_sql() {
  local out="" rid
  for rid in "${TARGET_RIDS[@]}"; do out+="$rid,"; done
  printf '%s' "${out%,}"
}

discover_target_rids() {
  local host
  host=$(live_host) || return 1
  mapfile -t TARGET_RIDS < <(sql_csv "$host" \
    "SELECT range_id FROM crdb_internal.ranges_no_leases WHERE table_name='target' ORDER BY range_id")
  (( ${#TARGET_RIDS[@]} > 0 ))
}

# All target ranges at exactly 5 voters (none mid-change).
targets_all_rf5() {
  local host count
  host=$(live_host) || return 1
  count=$(sql_scalar "$host" \
    "SELECT count(*) FROM crdb_internal.ranges_no_leases
      WHERE range_id IN ($(rid_list_sql)) AND array_length(replicas,1) = 5") || return 1
  [[ "$count" == "${#TARGET_RIDS[@]}" ]]
}

wait_targets_rf5() {
  local deadline=$((SECONDS + HEAL_TIMEOUT))
  while (( SECONDS < deadline )); do
    targets_all_rf5 && return 0
    sleep 2
  done
  return 1
}

# Park every target lease on a survivor (alternating). After the blackout each
# range's old leaseholder is then a blind node that can re-lease it using only
# its own liveness record (stealing another node's lease needs that node
# present-and-expired in the cache, which a cold node cannot satisfy).
park_leases() {
  local host n=0 rid store
  host=$(live_host) || return 1
  for rid in "${TARGET_RIDS[@]}"; do
    store="${SURVIVORS[$((n % ${#SURVIVORS[@]}))]}"
    for _ in 1 2 3; do
      if timeout "$SQL_TIMEOUT" "$CRDB" sql --insecure --host="$host" \
           -e "ALTER RANGE $rid RELOCATE LEASE TO $store" >/dev/null 2>&1; then
        break
      fi
      sleep 1
    done
    n=$((n + 1))
  done

  local parked
  parked=$(sql_scalar "$host" \
    "SELECT count(*) FROM crdb_internal.ranges
      WHERE range_id IN ($(rid_list_sql)) AND lease_holder IN (${SURVIVORS[0]},${SURVIVORS[1]})") || parked="?"
  log "  leases parked on survivors: $parked/${#TARGET_RIDS[@]}"
}

# ---------------------------------------------------------------------------
# Replicate-queue hammer (HTTP admin endpoint; no SQL dependency)
#
# The admin enqueue_range handler takes the range lease itself before
# processing, so hammering a range on the node that can re-acquire its lease
# runs the allocator on it. Loops start failing-and-retrying before the flicker
# and become effective the instant a quorum exists.
# ---------------------------------------------------------------------------

hammer_shard() {
  local node="$1"; shift
  local url rid
  url="http://$(http_of "$node")/_admin/v1/enqueue_range"
  while [[ ! -f "$STOP_FLAG" ]]; do
    for rid in "$@"; do
      curl -s -m 1 -X POST "$url" \
        -H 'Content-Type: application/json' \
        -d "{\"node_id\":$node,\"queue\":\"replicate\",\"range_id\":$rid,\"skip_should_queue\":true}" \
        >/dev/null 2>&1 || true
      [[ -f "$STOP_FLAG" ]] && return
    done
    sleep 0.05
  done
}

start_hammer() {
  rm -f "$STOP_FLAG"
  HAMMER_PIDS=()
  local node s k
  for node in "${SURVIVORS[@]}" "${FLICKER[@]}"; do
    for (( s = 0; s < PAR; s++ )); do
      local shard=()
      for (( k = s; k < ${#TARGET_RIDS[@]}; k += PAR )); do
        shard+=("${TARGET_RIDS[$k]}")
      done
      (( ${#shard[@]} > 0 )) || continue
      hammer_shard "$node" "${shard[@]}" &
      HAMMER_PIDS+=("$!")
    done
  done
}

stop_hammer() {
  touch "$STOP_FLAG"
  local pid
  for pid in "${HAMMER_PIDS[@]:-}"; do
    [[ -n "$pid" ]] && wait "$pid" 2>/dev/null
  done
  HAMMER_PIDS=()
}

# ---------------------------------------------------------------------------
# Evidence
# ---------------------------------------------------------------------------

# Committed "range over-replicated" voter removals since $1 (cluster timestamp).
overrep_count_since() {
  local since="$1" host
  host=$(live_host) || return 1
  sql_scalar "$host" \
    "SELECT count(*) FROM system.rangelog
      WHERE timestamp > '$since' AND \"eventType\" = 'remove_voter'
        AND info LIKE '%range over-replicated%'"
}

# Of those, the ones that stripped a LIVE replica. During the trim window the
# only down node is $ABSENT, so an over-replicated removal whose removed node is
# anything other than $ABSENT dropped a live voter — the fault we are after.
live_overrep_removals_since() {
  local since="$1" host
  host=$(live_host) || return 1
  sql_scalar "$host" \
    "SELECT count(*) FROM system.rangelog
      WHERE timestamp > '$since' AND \"eventType\" = 'remove_voter'
        AND info LIKE '%range over-replicated%'
        AND (info::JSONB->'RemovedReplica'->>'node_id')::INT <> $ABSENT"
}

# Committed "store dead" removals since $1 (must stay 0: the timeout is infinite).
storedead_count_since() {
  local since="$1" host
  host=$(live_host) || return 1
  sql_scalar "$host" \
    "SELECT count(*) FROM system.rangelog
      WHERE timestamp > '$since' AND info LIKE '%store dead%'"
}

# The allocator's decision line at vmodule=3: "remove voter - need=3, have=[45]",
# logged only by a blind leaseholder sizing a healthy RF-5 range to 3.
decision_count() {
  local total=0 i c
  for i in "${SURVIVORS[@]}" "${FLICKER[@]}"; do
    c=$(grep -cE 'remove voter.* - need=3, have=[45]' "$(node_log "$i")" 2>/dev/null)
    total=$((total + ${c:-0}))
  done
  printf '%s' "$total"
}

decision_samples() {
  local i
  for i in "${SURVIVORS[@]}" "${FLICKER[@]}"; do
    grep -hE 'remove voter.* - need=3, have=[45]' "$(node_log "$i")" 2>/dev/null \
      | sed "s/^/  n$i: /" | head -2
  done | head -4
}

dump_rangelog_since() {
  local since="$1" host
  host=$(live_host) || return 1
  timeout "$SQL_TIMEOUT" "$CRDB" sql --insecure --host="$host" --format=table -e \
    "SELECT timestamp, \"rangeID\", \"storeID\", \"eventType\",
            info::JSONB->>'Reason' AS reason,
            info::JSONB->'RemovedReplica'->>'node_id' AS removed_node
       FROM system.rangelog
      WHERE timestamp > '$since'
        AND \"eventType\" IN ('add_voter','remove_voter')
      ORDER BY timestamp" 2>/dev/null
}

# ---------------------------------------------------------------------------
# One reproduction attempt
#
# Returns: 0 committed over-replicated trim; 2 decision logged but no commit
#          (lost the cache race); 1 neither.
# ---------------------------------------------------------------------------

attempt() {
  local since="$1"
  local idx

  # 1. Kill the flicker pair + the absent node: liveness range drops to 2/5.
  for idx in "${FLICKER[@]}" "$ABSENT"; do
    log "  SIGKILL n$idx"
    kill_node "$idx"
  done
  log "  wedging ${WEDGE}s (liveness range has no quorum; survivors cannot heartbeat)"
  sleep "$WEDGE"

  # 2. Restart both survivors. Gossip infostores are in-memory, so this blanks
  #    the liveness cache cluster-wide — and with the liveness range leaderless
  #    there is nothing to repopulate it from.
  log "  SIGKILL + restart survivors n${SURVIVORS[0]},n${SURVIVORS[1]} (cluster-wide gossip blackout)"
  for idx in "${SURVIVORS[@]}"; do kill_node "$idx"; done
  for idx in "${SURVIVORS[@]}"; do start_node "$idx"; done
  log "  settling ${SETTLE}s (survivors up, blind, wedged)"
  sleep "$SETTLE"

  # 3. Hammer first, then flicker: the instant quorum exists, dozens of blocked
  #    enqueue -> lease -> allocator chains complete against still-cold caches.
  start_hammer
  log "  reviving flicker pair n${FLICKER[0]}+n${FLICKER[1]} (4 live, n$ABSENT absent: count<=4, need=3)"
  for idx in "${FLICKER[@]}"; do start_node "$idx"; done

  # 4. Watch for committed trims (rangelog is authoritative; polled best-effort).
  local deadline=$((SECONDS + WATCH)) committed=0 c
  while (( SECONDS < deadline )); do
    c=$(overrep_count_since "$since") || c=""
    if [[ "$c" =~ ^[0-9]+$ ]] && (( c > 0 )); then
      committed=1
      log "  COMMITTED: $c 'range over-replicated' removal(s) in rangelog"
      break
    fi
    sleep 1
  done
  stop_hammer

  # Every node was restarted this attempt, so each cockroach.log holds only this
  # attempt's decisions; accumulate across attempts.
  local dec
  dec=$(decision_count)
  if (( dec > 0 )) && [[ -z "$DECISION_SAMPLE" ]]; then
    DECISION_SAMPLE=$(decision_samples)
  fi
  DECISIONS_TOTAL=$((DECISIONS_TOTAL + dec))

  (( committed == 1 )) && return 0
  (( dec > 0 )) && return 2
  return 1
}

# Restart every downed node and wait for all target ranges to climb back to RF 5.
heal() {
  log "healing: restarting downed nodes, waiting for RF 5 everywhere"
  local i
  for i in "${INDICES[@]}"; do
    [[ "${NODE_UP[$i]:-0}" == 1 ]] || start_node "$i"
  done
  wait_for_n_live "${#INDICES[@]}" || log "  warning: not all nodes came live"
  if wait_targets_rf5; then
    log "  all ${#TARGET_RIDS[@]} target ranges back to RF 5"
  else
    log "  warning: some target ranges did not return to RF 5 within ${HEAL_TIMEOUT}s"
  fi
}

# ---------------------------------------------------------------------------
# Setup
# ---------------------------------------------------------------------------

preflight() {
  command -v "$CRDB" >/dev/null 2>&1 || [[ -x "$CRDB" ]] \
    || die "cockroach binary not found at '$CRDB' (set \$CRDB to a v22.1 build)"
  command -v timeout >/dev/null || die "the 'timeout' utility is required"
  command -v curl >/dev/null || die "curl is required (replicate-queue hammer)"
  log "cockroach: $("$CRDB" version 2>/dev/null | sed -n 's/^Build Tag:[[:space:]]*//p')"
}

setup_cluster() {
  log "wiping previous cluster data under $CLUSTER_DIR"
  rm -rf "$CLUSTER_DIR"
  mkdir -p "$CLUSTER_DIR"

  # CockroachDB assigns node/store IDs in the order nodes first JOIN, not by
  # directory. Start strictly sequentially — init n1 alone, then add one node at
  # a time, waiting for each to be counted live — so dir i == node i == store i,
  # deterministically. Otherwise role assignment and lease parking would be keyed
  # on the wrong nodes.
  log "starting n1 and initializing cluster"
  start_node 1
  local host deadline
  host=$(host_of 1)
  deadline=$((SECONDS + LIVE_TIMEOUT))
  until timeout "$SQL_TIMEOUT" "$CRDB" init --insecure --host="$host" >/dev/null 2>&1; do
    (( SECONDS < deadline )) || die "cluster init failed"
    sleep 1
  done
  wait_for_n_live 1 || die "n1 did not come live after init"

  local i
  for i in 2 3 4 5; do
    log "adding n$i"
    start_node "$i"
    wait_for_n_live "$i" || die "cluster did not reach $i live nodes after starting n$i"
  done
  log "all ${#INDICES[@]} nodes live"

  verify_identity_map
}

# Assert the deterministic mapping held: the node advertising each directory's
# RPC address carries the matching node ID, and its single store the matching
# store ID. Fail loudly otherwise.
verify_identity_map() {
  local host i got_node got_store
  host=$(host_of 1)
  for i in "${INDICES[@]}"; do
    got_node=$(sql_scalar "$host" \
      "SELECT node_id FROM crdb_internal.gossip_nodes WHERE address = '127.0.0.1:$((RPC_BASE + i))'") \
      || die "could not read node_id for dir n$i"
    [[ "$got_node" == "$i" ]] \
      || die "identity map broken: dir n$i advertises as node $got_node (expected $i)"
    got_store=$(sql_scalar "$host" \
      "SELECT store_id FROM crdb_internal.kv_store_status WHERE node_id = $i") \
      || die "could not read store_id for node $i"
    [[ "$got_store" == "$i" ]] \
      || die "identity map broken: node $i owns store $got_store (expected $i)"
  done
  log "identity map verified: dir n<i> == node i == store i for all ${#INDICES[@]} nodes"
}

configure() {
  local host
  host=$(host_of 1)

  # Ten years ~= infinity: makes the "store dead" removal path unreachable, so
  # any committed voter removal in this run is the "range over-replicated" path.
  log "setting server.time_until_store_dead = 87600h (store-dead removals now impossible)"
  sql_must "$host" "SET CLUSTER SETTING server.time_until_store_dead = '87600h';"

  log "applying RF 5 to all zones"
  local zone
  for zone in default meta liveness system timeseries; do
    sql_must "$host" "ALTER RANGE $zone CONFIGURE ZONE USING num_replicas = 5;"
  done

  log "creating ~$NUM_RANGES target ranges"
  sql_must "$host" "CREATE DATABASE IF NOT EXISTS repro;"
  sql_must "$host" "CREATE TABLE IF NOT EXISTS repro.target (id INT PRIMARY KEY, v STRING);"
  sql_must "$host" "ALTER TABLE repro.target CONFIGURE ZONE USING num_replicas = 5;"
  sql_must "$host" "INSERT INTO repro.target SELECT g, repeat('x',64) FROM generate_series(0, $((NUM_RANGES * 100 - 1))) AS g;"

  local splits="" k
  for (( k = 1; k < NUM_RANGES; k++ )); do splits+="($((k * 100))),"; done
  sql_must "$host" "ALTER TABLE repro.target SPLIT AT VALUES ${splits%,};"
}

# ---------------------------------------------------------------------------
# Report
# ---------------------------------------------------------------------------

report() {
  local since="$1" host
  host=$(live_host)

  banner "FINAL REPORT"

  local over live dead
  over=$(overrep_count_since "$since"); over="${over:-?}"
  live=$(live_overrep_removals_since "$since"); live="${live:-?}"
  dead=$(storedead_count_since "$since"); dead="${dead:-?}"

  echo "Committed 'range over-replicated' removals:  $over"
  echo "  ...of which stripped a LIVE replica:       $live   (removed node was up, not n$ABSENT)"
  echo "Committed 'store dead' removals:             $dead   (must be 0: timeout is infinite)"
  echo "Blind 'remove voter need=3' decisions:       $DECISIONS_TOTAL   (allocator, vmodule=3)"
  echo

  if [[ "$over" =~ ^[0-9]+$ ]] && (( over > 0 )); then
    echo "Replica-change history for this run (every removal reason is 'range"
    echo "over-replicated' or 'abandoned learner replica' — never 'store dead'):"
    dump_rangelog_since "$since" | tee "$CLUSTER_DIR/rangelog-evidence.txt"
    echo
    echo "(also saved to $CLUSTER_DIR/rangelog-evidence.txt)"
  fi

  if [[ -n "$DECISION_SAMPLE" ]]; then
    echo
    echo "Sample blind decisions (healthy RF-5 ranges sized to 3 from a phantom node count):"
    printf '%s\n' "$DECISION_SAMPLE"
  fi
}

# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------

main() {
  preflight
  setup_cluster
  configure

  log "waiting for all target ranges to reach RF 5"
  discover_target_rids || die "target ranges never appeared"
  wait_targets_rf5 || die "target ranges never all reached RF 5"
  log "${#TARGET_RIDS[@]} target ranges at RF 5 (r${TARGET_RIDS[0]}..r${TARGET_RIDS[-1]})"

  local since
  since=$(sql_scalar "$(host_of 1)" "SELECT now()") || die "could not read cluster time"

  local attempt_no committed=0 rc
  for (( attempt_no = 1; attempt_no <= MAX_ATTEMPTS; attempt_no++ )); do
    banner "ATTEMPT $attempt_no / $MAX_ATTEMPTS"
    park_leases
    attempt "$since"
    rc=$?

    if (( rc == 0 )); then
      committed=1
      banner "SUCCESS on attempt $attempt_no: a blind leaseholder COMMITTED a 'range over-replicated' removal on a healthy RF-5 range"
      heal
      break
    elif (( rc == 2 )); then
      log "attempt $attempt_no: decision fired ($DECISIONS_TOTAL total 'remove voter need=3' lines) but no commit — lost the cache race"
    else
      log "attempt $attempt_no: no blind decision observed this attempt"
    fi
    heal
  done

  report "$since"

  if (( committed == 1 )); then
    log "reproduction succeeded: committed over-replicated trim with an infinite store-dead timeout"
    exit 0
  elif (( DECISIONS_TOTAL > 0 )); then
    log "mechanism reproduced (decisions logged) but no commit landed; rerun or raise MAX_ATTEMPTS"
    exit 0
  fi
  log "did NOT observe the mechanism; rerun or raise MAX_ATTEMPTS / SETTLE / WATCH"
  exit 1
}

main "$@"
