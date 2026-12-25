# HardcodedRFchain

An independent, real-PBFT Go reference implementation and benchmarking framework for **RF-Chain** (*a rollback-free inter-shard transaction processing scheme against malicious brokers*), including comparison modes against:

- **NM** — Normal Mode (all brokers honest baseline)
- **MM** — Malicious Mode (BrokerChain-style real source-shard rollback on failure)
- **RF-Chain** — Rollback-Free Mode (deposit-backed compensation on the Manager Shard without rolling back the source shard)
- **Hash vs. CLPA partitioning** — Static modulo-`k` address hashing vs. Community-aware Label Propagation Algorithm (CLPA)

Every transaction executes over **real OS processes** communicating via HTTP with **authenticated Ed25519 PBFT consensus** (`PRE-PREPARE`, `PREPARE`, `COMMIT`, certified `VIEW-CHANGE`/`NEW-VIEW`), **domain-separated Merkle block proofs**, **isolated broker signing services**, and **durable BoltDB storage** with genesis-to-head replay verification.

> **Important scope note:** This is a standalone Go implementation of the RF-Chain cross-shard protocol (`rfchain/` + `cmd/rfchain/`). It does **not** contain the original BlockEmulator/BrokerChain codebase and models a single Manager Shard (`MS0`) with `k` Transaction Shards (`TS0..TS(k-1)`) over localhost HTTP (no WAN bandwidth shaping).

---

## Key Features & Fixes Included

- **Rollback-free compensation engine** (`OpReserve` → `OpSourcePay` → `OpArm` → `OpAttempt`/`OpClose` → `OpCompensate` → `OpDeliver` → `OpAck`) using canonical `math/big.Int` decimal strings and strict value-conservation checks (`TotalConserved`).
- **Real BrokerChain-style rollback mode (`MM`)** (`OpSourceRollback` + `OpCancel`) to compare rollback vs. rollback-free schemes on identical workloads.
- **Fault injection & malicious broker detection:** `wrong_value`, `wrong_receiver`, `withhold` (timeout), and `insufficient_liquidity`.
- **Multi-shard & multi-node topology:** Configurable transaction shards `k` (`2–16`), PBFT replicas per shard `n` (`n >= 4`, `n % 3 == 1`), and broker count `bs` (`1–100`).
- **Community-aware CLPA partitioning** (`cmd/rfchain/clpa.go`) and **deterministic 9-column Ethereum-format workload generator** (`gen-workload`).
- **Real wire-byte & storage metering** (`cmd/rfchain/comm_meter.go`): `/metrics` endpoint on every replica and broker plus BoltDB `.db` file sizing.
- **Hardened PBFT & protocol bug fixes** (covered by permanent regression tests in `rfchain/regressions_test.go`):
  1. Cross-shard clock-skew tolerance (`MaxClockSkewMillis = 250`) under `pbft-v3`.
  2. Synchronous `tryProposeLocked` to prevent leader self-equivocation races in `loop()`.
  3. Automatic clearing of stale invalid `Pending` commands on followers.
  4. Peer rotation & forward-progress check in `catchUp()` against Byzantine peers.
  5. Rejects non-zero self-reported activity score `gamma` in `OpFund`.
  6. Compact batch marker in `State.Applied` (eliminates duplicated child events per batch).
  7. Preserves certified `NEW-VIEW` value timestamps even when `Prepared == nil`.
  8. Route-aware `SelectBrokerForRoute` checking broker home accounts in both source and destination shards.

---

## Repository Structure

```text
.
├── go.mod                          # Go 1.19 module (single dep: boltdb/bolt v1.3.1)
├── go.sum
├── run_rfchain_benchmark.ps1       # Interactive real-simulation benchmark runner (Windows)
├── rfchain/                        # Core protocol library
│   ├── types.go                    # Wire types & 18 operation constants
│   ├── crypto.go                   # Ed25519 domain-separated signing & quorum checks
│   ├── block.go                    # BlockHeader, Merkle tree & tx/event binding
│   ├── batch.go / batch_client.go  # Atomic block batching (up to 2000 txs) & compact proofs
│   ├── state.go                    # Deterministic shard state machine & conservation audit
│   ├── pbft.go / pbft_replica.go   # Authenticated HTTP PBFT engine & BoltDB adapter
│   ├── replica.go                  # Durable replica server, replay verification & client
│   └── *_test.go                   # Unit, integration & regression test suites
└── cmd/rfchain/                    # CLI & benchmarking driver
    ├── main.go                     # init, node, broker, demo, replay, benchmark, inspect
    ├── broker.go / broker_batch.go # Isolated broker HTTP signing service
    ├── workload.go                 # BlockEmulator CSV reader & single-tx driver
    ├── clpa.go                     # CLPA graph partitioning & gen-workload CSV generator
    ├── comm_meter.go               # /metrics byte counter & BoltDB storage measurement
    ├── benchmark.go                # Batched wave driver (NM / MM / RF-Chain) & audit
    ├── pbft_probe.go               # Live PBFT consensus probe
    └── *_test.go                   # CLI, broker, workload & benchmark tests
```

---

## 1. Prerequisites & Installation

### Requirements
- **OS:** Windows 10/11 (PowerShell 5.1+) — the Go binary itself also builds on Linux/macOS.
- **Go:** **Go 1.19 or newer** (tested with **Go 1.27.5**).
- **Git:** To clone the repository.
- **Hardware:** A standard laptop CPU works well for low-CPU tests (`k = 2–3` shards, `n = 4` nodes/shard, `12–40` transactions).

### Install Go & Git

**Windows (using `winget`):**
```powershell
winget install --id GoLang.Go --exact --accept-package-agreements --accept-source-agreements
winget install --id Git.Git --exact --accept-package-agreements --accept-source-agreements
```
> Close and reopen PowerShell after installing so `go` and `git` are on your `PATH`.

**Linux (Ubuntu/Debian):**
```bash
sudo apt update && sudo apt install -y golang-go git
```

**macOS (Homebrew):**
```bash
brew install go git
```

### Verify Installation
```powershell
go version
git --version
```

---

## 2. Clone & Download Dependencies

```powershell
git clone https://github.com/ShariarAlamTasfi/HardcodedRFchain.git
cd HardcodedRFchain
go mod download
```

*(Only one external dependency is required: `github.com/boltdb/bolt v1.3.1`.)*

---

## 3. Run Static Checks & Full Test Suite

```powershell
go vet ./...
go test -count=1 ./...
```

Run with verbose output (note: `TestBatchCapacity2000ProducesEveryActualInclusion` verifies a full 2,000-tx Merkle block and takes ~40–45 seconds on a typical CPU):
```powershell
go test -v -count=1 ./rfchain -run TestRegression_
go test -v -count=1 ./rfchain
go test -v -count=1 ./cmd/rfchain
```

---

## 4. Run the Real-Simulation Benchmark (Recommended)

### Option A: Interactive Script (Windows PowerShell)

```powershell
.\run_rfchain_benchmark.ps1
```

Press **Enter** to accept the low-CPU defaults, or type your own values:
- **Mode:** `compare` (runs **NM + MM + RF-Chain** back-to-back on the same dataset), `rfchain`, `nm`, or `mm`
- **Partition:** `hash`, `clpa`, or `both`
- **TX shards `k`:** e.g. `2` or `3` *(spawns `(k + 1) * n` PBFT replica processes)*
- **Nodes per shard `n`:** `4` *(must satisfy `n >= 4` and `n % 3 == 1`: `4, 7, 10, ...`)*
- **Brokers `bs`:** e.g. `3`
- **Transactions:** e.g. `16`, `20`, or `40`
- **Malicious ratio `α %`:** `0`–`100` (e.g. `50`)
- **Batch size / Concurrency / Timeout (ms):** e.g. `4` / `8` / `1500`
- **Dataset CSV path:** leave blank to auto-generate a deterministic 9-column Ethereum-format CSV

### Option B: Non-Interactive Command (Great for Reproducible Runs)

Run a full 6-way real-PBFT comparison (`NM`, `MM`, `RF-Chain` × `hash`, `clpa`):
```powershell
powershell -NoProfile -ExecutionPolicy Bypass -File ".\run_rfchain_benchmark.ps1" `
  -NonInteractive -Mode compare -Partition both `
  -Shards 2 -NodesPerShard 4 -Brokers 3 `
  -TxCount 16 -FaultRate 50 -BatchSize 4 -Concurrency 8 -TimeoutMs 1200 -Seed 42
```

Run a 3-shard real-PBFT simulation (`16` replicas + `3` brokers = `19` OS processes):
```powershell
powershell -NoProfile -ExecutionPolicy Bypass -File ".\run_rfchain_benchmark.ps1" `
  -NonInteractive -Mode rfchain -Partition hash `
  -Shards 3 -NodesPerShard 4 -Brokers 3 `
  -TxCount 12 -FaultRate 50 -BatchSize 4 -Concurrency 6 -TimeoutMs 1200 -Seed 7
```

### Benchmark Output Files
Each session writes to `rf-runs/session-<timestamp>/`:
- **`results_summary.csv`** — graph-ready CSV (one row per run) with `Mode`, `Partition`, `Shards`, `NodesPerShard`, `Brokers`, `FaultPct`, `TxCount`, `DeliveredTPS`, `SettledTPS`, `MeanLat_s`, `MedianLat_s`, `P95Lat_s`, `MinLat_s`, `MaxLat_s`, `CrossRatioPct`, `Direct`, `Ordinary`, `Compensated`, `RolledBack`, `Refused`, `CommKB_Total`, `CommKB_PerTx`, `StorageKB_Total`, `ShardVariance`, `Blocks`, `MeanBlockOcc`, `Workload_s`, `Conserved`, `Agreed`.
- **`<run-name>/benchmark-metrics.json`** — full JSON summary including `phase_seconds` and `txs_per_shard`.
- **`<run-name>/benchmark-events.jsonl`** — signed cryptographic proof trace of executed commands.

---

## 5. Manual CLI Usage (Step by Step, Any OS)

1. **Build the binary:**
   ```bash
   go build -o bin/rfchain ./cmd/rfchain
   # On Windows: go build -o bin/rfchain.exe ./cmd/rfchain
   ```

2. **Generate a deterministic Ethereum-format CSV workload (optional if you have your own 9-column BlockEmulator CSV):**
   ```bash
   ./bin/rfchain gen-workload --out workload.csv --count 16 --accounts 12 --seed 42
   ```

3. **Initialize a cluster directory:**
   ```bash
   ./bin/rfchain init --run ./rf-runs/manual --base-port 24500 \
     --dataset workload.csv --count 16 \
     --shards 2 --nodes-per-shard 4 --brokers 3 \
     --partition clpa --batch-capacity 4 --timeout-ms 1500
   ```

4. **Start every PBFT replica and broker process** (one terminal/background process per member listed in `./rf-runs/manual/config.json`):
   ```bash
   ./bin/rfchain node --run ./rf-runs/manual --domain TS0 --member TS0-0
   # ... repeat for TS0-0..3, TS1-0..3, MS0-0..3 ...
   ./bin/rfchain broker --run ./rf-runs/manual --broker broker-a
   # ... repeat for broker-b, broker-c ...
   ```

5. **Run a probe, benchmark, demo, or restart inspection:**
   ```bash
   # Quick consensus health probe
   ./bin/rfchain pbft-probe --run ./rf-runs/manual --domain MS0 --id probe-1

   # Run real benchmark (mode: rfchain | nm | mm)
   ./bin/rfchain benchmark --run ./rf-runs/manual --dataset workload.csv \
     --count 16 --concurrency 8 --batch-size 4 --mode rfchain --fault-rate 50 --seed 42

   # Stop all nodes, restart them, then verify genesis-to-head replay preservation
   ./bin/rfchain inspect --run ./rf-runs/manual
   ```

   For the 5-case functional demo (`honest`, `wrong_value`, `wrong_receiver`, `withhold`, `cancelled` on a fresh `init` without `--dataset`):
   ```bash
   ./bin/rfchain demo --run ./rf-runs/manual-demo
   ```

---

## 6. Sample Real Output (Low-CPU Laptop Test)

Results from running `compare` (`k=2`, `n=4`, `bs=3`, `16` txs, `α=50%`, `batch=4`, `concurrency=8`, `timeout=1200ms`):

| Mode | Partition | Delivered TPS | Mean Lat (s) | P95 Lat (s) | Cross-Shard % | Compensated | Rolled Back | Comm (KB/tx) | Conserved / Agreed |
| :--- | :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| **NM** | HASH | 6.910 | 0.448 | 0.838 | 31.2% | 0 | 0 | 756.30 | PASS / PASS |
| **MM** | HASH | 3.864 | 0.470 | 0.968 | 31.2% | 0 | 2 | 1,149.16 | PASS / PASS |
| **RFCHAIN** | HASH | 3.753 | 0.591 | 1.579 | 31.2% | 2 | 0 | 1,413.54 | PASS / PASS |
| **NM** | CLPA | 9.226 | 0.328 | 0.608 | 18.8% | 0 | 0 | 584.01 | PASS / PASS |
| **MM** | CLPA | 5.269 | 0.369 | 0.701 | 18.8% | 0 | 1 | 672.77 | PASS / PASS |
| **RFCHAIN** | CLPA | 4.772 | 0.531 | 1.084 | 18.8% | 1 | 0 | 785.07 | PASS / PASS |

*(Numbers vary by CPU and disk speed because every transaction performs real Ed25519 signing, HTTP PBFT rounds, and BoltDB fsyncs.)*

---

## 7. Troubleshooting

- **`go: command not found`:** Reopen PowerShell after installing Go, or add `C:\Program Files\Go\bin` to your `PATH`.
- **Port already in use / leftover processes:** Pick a different `--base-port` / `-BasePort`, or stop leftover processes with `Get-Process rfchain -ErrorAction SilentlyContinue | Stop-Process -Force`.
- **High CPU usage:** Use `k = 2`, `n = 4`, `TxCount = 12–20`, and `BatchSize = 4`. Each extra shard adds `n` live HTTP servers doing full Ed25519 verification and BoltDB fsyncs.
- **CSV format errors:** Custom datasets must be 9-column BlockEmulator CSV format where column 3 = sender `0x...`, column 4 = recipient `0x...`, columns 6–7 = `"0"`, and column 8 = canonical positive integer amount.

---

## References

- **BrokerChain:** H. Huang et al., *"BrokerChain: A Cross-Shard Blockchain Protocol for Account/Balance-based State Sharding,"* IEEE INFOCOM 2022.
- **RF-Chain:** J. Ma et al., *"RF-Chain: A rollback-free inter-shard transaction processing scheme against malicious brokers,"* Peer-to-Peer Networking and Applications, 2026 (`doi:10.1007/s12083-026-02204-y`).
- **CLPA:** C. Li et al., *"Achieving Scalability and Load Balance across Blockchain Shards for State Sharding,"* IEEE SRDS 2022.
