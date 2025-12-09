#!/bin/bash

cat << 'EOF'
================================================================================
                    MULTI-REGION ARCHITECTURE SUMMARY
================================================================================

OVERVIEW
--------
Geo-distributed read-side for low-latency queries worldwide while maintaining
single-region write path for consistency.

ARCHITECTURE
------------

┌─────────────────────────────────────────────────────────────────────┐
│                         WRITE PATH (Single Region)                  │
│                                                                     │
│  Client → Gateway → Payments API → Kafka → Ledger → PostgreSQL     │
│                                                   (us-east1 only)   │
└─────────────────────────────────────────────────────────────────────┘

┌─────────────────────────────────────────────────────────────────────┐
│                    CDC PIPELINE (Multi-Region)                      │
│                                                                     │
│  PostgreSQL WAL (us-east1)                                          │
│         │                                                           │
│         └──→ Flink CDC (reads from single PG)                       │
│              │                                                      │
│              ├──→ TaskManagers (us-east1) → CRDB (us-east1)        │
│              ├──→ TaskManagers (us-west1) → CRDB (us-west1)        │
│              └──→ TaskManagers (eu-west1) → CRDB (eu-west1)        │
│                                                                     │
│  Flink distributes writes to local CRDB nodes for low latency      │
└─────────────────────────────────────────────────────────────────────┘

┌─────────────────────────────────────────────────────────────────────┐
│                     READ PATH (Multi-Region)                        │
│                                                                     │
│  Client (US East)  → Balance API → CRDB us-east1 (local, < 10ms)   │
│  Client (US West)  → Balance API → CRDB us-west1 (local, < 10ms)   │
│  Client (EU West)  → Balance API → CRDB eu-west1 (local, < 10ms)   │
│                                                                     │
│  Uses follower reads for eventually consistent queries             │
└─────────────────────────────────────────────────────────────────────┘


COCKROACHDB TOPOLOGY
--------------------

Region       Nodes   Storage   Role
────────────────────────────────────────────────────────
us-east1     3       100Gi     PRIMARY REGION
us-west1     3       100Gi     SECONDARY
eu-west1     3       100Gi     SECONDARY

Total: 9 nodes, ~900Gi storage

Configuration:
  - Replication Factor: 3
  - Survival Goal: REGION FAILURE
  - Max Latency (cross-region): ~150ms
  - Follower Read Latency: < 10ms


FLINK TOPOLOGY
--------------

Component           Region      Replicas   Purpose
───────────────────────────────────────────────────────────────────────
JobManager          us-east1    1          Coordination
TaskManager         us-east1    3          CDC processing → local CRDB
TaskManager         us-west1    3          CDC processing → local CRDB
TaskManager         eu-west1    3          CDC processing → local CRDB

Total: 10 pods (1 JM + 9 TM)

Checkpoints: S3 bucket (cross-region replicated)
State Backend: RocksDB with incremental checkpoints


DATA DISTRIBUTION (Geo-Partitioning)
-------------------------------------

Account IDs are hashed to determine home region:

  account_id starts with 0-2  →  us-east1
  account_id starts with 3-5  →  us-west1
  account_id starts with 6-9  →  eu-west1

Example:
  - 01234567-89ab-cdef-0123-456789abcdef  →  us-east1
  - 45678901-23ab-cdef-0123-456789abcdef  →  us-west1
  - 89abcdef-0123-4567-89ab-cdef01234567  →  eu-west1

Tables:
  - account_balances:        REGIONAL BY ROW (partitioned)
  - transaction_history:     REGIONAL BY ROW (partitioned)
  - account_summaries:       GLOBAL (replicated everywhere)
  - payment_status:          REGIONAL BY TABLE IN PRIMARY REGION


READ CONSISTENCY MODES
----------------------

1. Strong Consistency (default)
   - Reads from leader replica
   - Up-to-date data
   - Latency: 50-150ms cross-region

2. Follower Reads (optional)
   - Reads from nearest follower
   - 5s staleness acceptable
   - Latency: < 10ms local

Usage:
  // Strong consistency
  GET /api/v1/balance/{id}

  // Follower reads (eventual)
  GET /api/v1/balance/{id}?follower=true


LATENCY EXPECTATIONS
--------------------

Operation                Local Region    Cross-Region
─────────────────────────────────────────────────────────
Write to PostgreSQL      10-50ms         N/A (single)
CDC → CRDB (Flink)       100-300ms       100-300ms
Read (leader)            5-20ms          50-150ms
Read (follower)          < 10ms          < 10ms
Full write→read cycle    120-400ms       120-400ms


FAILURE SCENARIOS
-----------------

Scenario                          Impact                  Recovery
────────────────────────────────────────────────────────────────────────
Region failure (1 region)         Reads: Automatic        Immediate
                                  Writes: Available       (Raft quorum)

2 regions fail                    System unavailable      Manual

PostgreSQL down                   Writes down             HA failover
                                  Reads: Available        (if configured)

Flink TaskManager crash           CDC delayed             Auto-restart
                                  Reads: Stale            from checkpoint

CRDB node crash                   Automatic rebalance     < 1 minute
                                  No data loss


COST ESTIMATION (Monthly)
-------------------------

Component              Count   Instance Type    Cost/Month
──────────────────────────────────────────────────────────────
CockroachDB            9       n2-standard-8    $2,400
Flink TaskManagers     9       n2-standard-4    $1,200
Flink JobManager       1       n2-standard-2    $140
PostgreSQL             1       db.m5.2xlarge    $300
Storage (CRDB)         900Gi   SSD              $180
S3 (Flink checkpoints) -       -                $50
──────────────────────────────────────────────────────────────
Total                                           ~$4,270/month

Savings vs. Single-Region CRDB:
  - 3x read capacity without proportional cost increase
  - Low latency worldwide


MONITORING METRICS
------------------

CockroachDB:
  - crdb.replication.quiescent (per region)
  - crdb.sql.query.latency.p99 (per region)
  - crdb.liveness.livenodes (per region)

Flink:
  - flink.taskmanager.job.task.numRecordsIn (per region)
  - flink.checkpoint.duration (global)
  - flink.rocksdb.mem-table-flush-pending (per TaskManager)

Application:
  - balance_query_latency{region="us-east1"}
  - crdb_connection_pool_active{region="us-west1"}


DEPLOYMENT COMMANDS
-------------------

# Full multi-region deployment
chmod +x deploy-multi-region.sh
./deploy-multi-region.sh

# Verify replication
kubectl exec -it cockroachdb-us-east1-0 -n ledger-platform -- \
  /cockroach/cockroach sql --insecure \
  --execute="SHOW REGIONS FROM DATABASE ledger_read;"

# Check Flink distribution
kubectl get pods -n ledger-platform -l component=taskmanager \
  -o custom-columns=NAME:.metadata.name,REGION:.metadata.labels.region

# Test geo-routing
curl http://<us-east1-lb>/api/v1/balance/<account-id-0>
curl http://<us-west1-lb>/api/v1/balance/<account-id-4>
curl http://<eu-west1-lb>/api/v1/balance/<account-id-7>


KEY DESIGN DECISIONS
--------------------

Q: Why single-region PostgreSQL?
A: Ledger writes are sequential, append-only. Multi-region PG adds
   complexity without benefit. If needed later, migrate to CRDB writes.

Q: Why partition data by account ID prefix?
A: Simple, deterministic, no external service needed. Alternative:
   use account metadata (country, etc.) for true geo-locality.

Q: Why Flink TaskManagers in all regions?
A: Co-located with CRDB nodes for low-latency writes from CDC pipeline.
   Reduces cross-region network traffic.

Q: Why follower reads?
A: Balance queries are high-frequency, eventual consistency acceptable.
   5s staleness is fine for most use cases. Critical reads use leader.

Q: S3 vs local checkpoints?
A: S3 enables cross-region recovery. If JobManager crashes, new JM can
   resume from S3. Local checkpoints lost on region failure.


NEXT STEPS
----------

1. Configure AWS S3 bucket for Flink checkpoints:
   - Create: s3://ledger-flink-checkpoints-global
   - Enable versioning and cross-region replication
   - Set lifecycle policy (delete checkpoints > 7 days)

2. Set up GKE/EKS multi-region cluster:
   - 3 regions with node pools
   - Label nodes with topology.kubernetes.io/region
   - Configure cross-region networking

3. Implement smart routing:
   - GeoIP-based routing to nearest region
   - Or: client-side region selection

4. Add monitoring dashboards:
   - Per-region latency breakdown
   - Replication lag metrics
   - Cross-region bandwidth usage

5. Test failure scenarios:
   - Simulate region failure
   - Verify automatic failover
   - Measure recovery time

================================================================================
EOF