# CockroachDB RF collapse reproduction

A black-box reproduction of [omicron#10658], showing how a cold gossip cache can
lead to Cockroach determining that ranges are over-replicated. See the
discussion there for more information.

## The reproduction

[`repro-over-replicated.sh`](repro-over-replicated.sh) is a simple reproduction script.

* The script configures a `server.time_until_store_dead` to a very large value,
  effectively infinity, to show that Cockroach's "store dead" analysis is
  largely unrelated to the RF collapse bug.
* The script reproduces committed `range over-replicated` removals of live
  replicas.

Setting the store dead timeout to infinity actually makes the bug slightly worse
overall, because there's a much higher chance a live node is kicked out of the
replica set.

## Requirements

- A CockroachDB v22.1 `cockroach` binary. Set `$CRDB` to its path, or put it
  on `$PATH`. The behavior reproduced here is specific to v22.1's
  `GetNodeCount`-from-local-cache allocator; later releases add an authoritative
  KV scan (`ScanNodeVitalityFromKV`).
- `bash`, `curl`, and `timeout(1)`.
- Loopback ports `26257`–`26261` (RPC) and `8080`–`8084` (HTTP) free.

## Usage

```console
$ CRDB=/path/to/cockroach ./repro-over-replicated.sh
```

The script stands up a 5-node single-store cluster on localhost and does what's
described below.

The script's tunables (all environment variables): `CRDB`, `CLUSTER_DIR`, `NUM_RANGES`,
`MAX_ATTEMPTS`, `WEDGE`, `SETTLE`, `WATCH`, `PAR`.

### Expected output

Something like:

```
Committed 'range over-replicated' removals:  105
  ...of which stripped a LIVE replica:       105   (removed node was up, not n5)
Committed 'store dead' removals:             0   (must be 0: timeout is infinite)
Blind 'remove voter need=3' decisions:       248   (allocator, vmodule=3)
```

followed by the range-change history, whose every removal reason is `range
over-replicated` or `abandoned learner replica`, and a sample of the allocator's
decisions (`remove voter - need=3, have=5`). The rangelog is also saved to
`$CLUSTER_DIR/rangelog-evidence.txt`.

Note that this is a non-deterministic race, so we do a few things to make the
race much more likely (see below). The script loops for up to `MAX_ATTEMPTS`
attempts (default 20), though in practice a single attempt reproduces the race.

## How it works

For a 5-node CRDB cluster, where the nodes are labelled **n1** to **n5**:

- **n5** stays down the whole time -- its liveness record never returns during
  the window, so a cold gossip cache is only populated by up to 4 nodes.
- **n3, n4** are the "flicker" pair: killed alongside n5 to drop the liveness
  range below quorum, then revived together to restore a committing quorum.
- **n1, n2** are killed and restarted, so they come up with a cold gossip cache.
  Every lease targeted by the script is held by them, so a blind node can re-lease
  its ranges using only its own record and run the allocator on them.

The race is non-deterministic, so we do a few things to make reproductions more
likely:

1. The script creates many different ranges to increase the chance that the bug
   occurs.
2. The script sets a short `COCKROACH_SCAN_INTERVAL` (30s).
3. The script hammers the admin `enqueue_range` endpoint, which forces the allocator to
   make decisions on that range.

[omicron#10658]: https://github.com/oxidecomputer/omicron/issues/10658
