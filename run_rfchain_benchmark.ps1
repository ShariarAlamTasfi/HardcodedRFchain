<#
.SYNOPSIS
  Interactive REAL-SIMULATION benchmark runner for RF-Chain vs NM vs MM (Rollback).
  Spawns real PBFT replica OS processes + real broker HTTP services (no demos, no mocks).
  Produces bold terminal tables and a graph-ready CSV summary.

.EXAMPLE
  .\run_rfchain_benchmark.ps1
  .\run_rfchain_benchmark.ps1 -NonInteractive -Mode compare -Partition both -Shards 2 -NodesPerShard 4 -Brokers 3 -TxCount 20 -FaultRate 50
#>
param(
    [switch]$NonInteractive,
    [string]$Mode = "compare",
    [string]$Partition = "hash",
    [int]$Shards = 2,
    [int]$NodesPerShard = 4,
    [int]$Brokers = 3,
    [int]$TxCount = 20,
    [int]$FaultRate = 50,
    [int]$BatchSize = 4,
    [int]$Concurrency = 8,
    [int]$TimeoutMs = 1500,
    [int]$BasePort = 24500,
    [int]$Seed = 42,
    [string]$Dataset = ""
)

$ErrorActionPreference = "Stop"
$RepoRoot = Split-Path -Parent $MyInvocation.MyCommand.Path

function Find-GoExe {
    $cmd = Get-Command go -ErrorAction SilentlyContinue
    if ($cmd) { return $cmd.Source }
    foreach ($candidate in @("C:\Program Files\Go\bin\go.exe", "C:\Go\bin\go.exe", "$env:USERPROFILE\go\bin\go.exe")) {
        if (Test-Path $candidate) { return $candidate }
    }
    throw "Go compiler not found. Install Go 1.19+ and try again."
}

function Prompt-Value([string]$Label, [string]$Default) {
    $raw = Read-Host "$Label [$Default]"
    if ([string]::IsNullOrWhiteSpace($raw)) { return $Default }
    return $raw.Trim()
}

function Wait-EndpointHealth([string]$Url, [int]$MaxSeconds = 20) {
    $deadline = (Get-Date).AddSeconds($MaxSeconds)
    while ((Get-Date) -lt $deadline) {
        try {
            $resp = Invoke-WebRequest -Uri ($Url.TrimEnd('/') + "/health") -UseBasicParsing -TimeoutSec 2
            if ($resp.StatusCode -eq 200) { return $true }
        } catch {
            Start-Sleep -Milliseconds 150
        }
    }
    return $false
}

function Stop-Cluster($Procs) {
    foreach ($p in $Procs) {
        try {
            if ($p -and -not $p.HasExited) {
                Stop-Process -Id $p.Id -Force -ErrorAction SilentlyContinue
            }
        } catch {}
    }
}

Clear-Host
Write-Host "========================================================================" -ForegroundColor Cyan
Write-Host "   RF-CHAIN REAL-SIMULATION BENCHMARK RUNNER (No Demo / Real PBFT)" -ForegroundColor Cyan
Write-Host "========================================================================" -ForegroundColor Cyan
Write-Host ""

if (-not $NonInteractive) {
    $Mode          = (Prompt-Value "Mode (rfchain / nm / mm / compare)" $Mode).ToLower()
    $Partition     = (Prompt-Value "Partition (hash / clpa / both)" $Partition).ToLower()
    $Shards        = [int](Prompt-Value "Number of TX shards k (2-8 recommended for low CPU)" "$Shards")
    $NodesPerShard = [int](Prompt-Value "Nodes per shard n (4, 7, 10...; 4 recommended)" "$NodesPerShard")
    $Brokers       = [int](Prompt-Value "Number of brokers bs (1-10; 3 recommended)" "$Brokers")
    $TxCount       = [int](Prompt-Value "Number of transactions (e.g. 12, 20, 40)" "$TxCount")
    $FaultRate     = [int](Prompt-Value "Malicious tx ratio alpha % (0-100)" "$FaultRate")
    $BatchSize     = [int](Prompt-Value "Batch size (max txs per PBFT block)" "$BatchSize")
    $Concurrency   = [int](Prompt-Value "Wave concurrency (active txs per wave)" "$Concurrency")
    $TimeoutMs     = [int](Prompt-Value "Timeout deadline in ms (e.g. 1200-2000)" "$TimeoutMs")
    $Dataset       = Prompt-Value "Optional CSV dataset path (Enter = auto-generate)" $Dataset
}

if ($NodesPerShard -lt 4 -or ($NodesPerShard % 3) -ne 1) {
    throw "NodesPerShard must be >= 4 and satisfy n % 3 == 1 (e.g. 4, 7, 10)."
}
if ($Shards -lt 2 -or $Shards -gt 16) {
    throw "Shards must be between 2 and 16."
}
if ($BatchSize -lt 1 -or $BatchSize -gt 2000) {
    throw "BatchSize must be between 1 and 2000."
}

$GoExe = Find-GoExe
$RunsRoot = Join-Path $RepoRoot "rf-runs"
$BinDir = Join-Path $RepoRoot "bin"
New-Item -ItemType Directory -Force -Path $RunsRoot | Out-Null
New-Item -ItemType Directory -Force -Path $BinDir | Out-Null

$Exe = Join-Path $BinDir "rfchain.exe"
Write-Host ""
Write-Host "[1/3] Building real rfchain.exe binary with $GoExe ..." -ForegroundColor Yellow
Push-Location $RepoRoot
try {
    & $GoExe build -o $Exe ./cmd/rfchain
    if ($LASTEXITCODE -ne 0) { throw "go build failed" }
} finally {
    Pop-Location
}

$Stamp = Get-Date -Format "yyyyMMdd-HHmmss"
$SessionDir = Join-Path $RunsRoot "session-$Stamp"
New-Item -ItemType Directory -Force -Path $SessionDir | Out-Null

if ([string]::IsNullOrWhiteSpace($Dataset)) {
    $Dataset = Join-Path $SessionDir "workload.csv"
    $Accounts = [Math]::Max(8, $Shards * 6)
    Write-Host "[2/3] Generating deterministic 9-column Ethereum-format workload ($TxCount txs, $Accounts accounts)..." -ForegroundColor Yellow
    & $Exe gen-workload --out $Dataset --count $TxCount --accounts $Accounts --seed $Seed --cross-percent 60
    if ($LASTEXITCODE -ne 0) { throw "gen-workload failed" }
} else {
    if (-not (Test-Path $Dataset)) { throw "Dataset not found: $Dataset" }
    Write-Host "[2/3] Using supplied dataset: $Dataset" -ForegroundColor Yellow
}

$ModesToRun = switch ($Mode) {
    "compare" { @("nm", "mm", "rfchain") }
    "rfchain" { @("rfchain") }
    "rf-chain" { @("rfchain") }
    "nm" { @("nm") }
    "mm" { @("mm") }
    default { throw "Unknown mode '$Mode'. Use rfchain, nm, mm, or compare." }
}

$PartitionsToRun = switch ($Partition) {
    "both" { @("hash", "clpa") }
    "hash" { @("hash") }
    "clpa" { @("clpa") }
    default { throw "Unknown partition '$Partition'. Use hash, clpa, or both." }
}

$TotalReplicas = ($Shards + 1) * $NodesPerShard
$PortStride = $TotalReplicas + $Brokers + 10
$Results = @()
$RunIndex = 0

Write-Host "[3/3] Running real multi-process PBFT simulations ($($ModesToRun.Count * $PartitionsToRun.Count) run(s), $TotalReplicas replicas + $Brokers brokers each)..." -ForegroundColor Yellow
Write-Host ""

foreach ($part in $PartitionsToRun) {
    foreach ($m in $ModesToRun) {
        $RunPort = $BasePort + ($RunIndex * $PortStride)
        $RunIndex++
        $RunName = "$m-$part-k$Shards-n$NodesPerShard-tx$TxCount"
        $RunDir = Join-Path $SessionDir $RunName
        Write-Host ">>> STARTING REAL SIMULATION: $RunName (port base=$RunPort)" -ForegroundColor Magenta

        & $Exe init --run $RunDir --base-port $RunPort --dataset $Dataset --count $TxCount `
            --shards $Shards --nodes-per-shard $NodesPerShard --brokers $Brokers `
            --partition $part --batch-capacity $BatchSize --timeout-ms $TimeoutMs
        if ($LASTEXITCODE -ne 0) { throw "init failed for $RunName" }

        $Cfg = Get-Content (Join-Path $RunDir "config.json") -Raw | ConvertFrom-Json
        $Procs = @()
        try {
            $AllDomains = $Cfg.committees.PSObject.Properties.Name
            foreach ($domain in $AllDomains) {
                foreach ($member in $Cfg.committees.$domain.members) {
                    $p = Start-Process -FilePath $Exe `
                        -ArgumentList @("node", "--run", "`"$RunDir`"", "--domain", $domain, "--member", $member.id) `
                        -PassThru -WindowStyle Hidden
                    $Procs += $p
                }
            }
            $BrokerNames = $Cfg.broker_urls.PSObject.Properties.Name
            foreach ($br in $BrokerNames) {
                $p = Start-Process -FilePath $Exe `
                    -ArgumentList @("broker", "--run", "`"$RunDir`"", "--broker", $br) `
                    -PassThru -WindowStyle Hidden
                $Procs += $p
            }

            # Wait until EVERY single replica and broker reports /health 200 OK.
            foreach ($domain in $AllDomains) {
                foreach ($member in $Cfg.committees.$domain.members) {
                    if (-not (Wait-EndpointHealth $member.url 25)) {
                        throw "Replica $($member.id) at $($member.url) failed health check."
                    }
                }
            }
            foreach ($br in $BrokerNames) {
                $bUrl = $Cfg.broker_urls.$br
                if (-not (Wait-EndpointHealth $bUrl 25)) {
                    throw "Broker $br at $bUrl failed health check."
                }
            }

            $RunFault = if ($m -eq "nm") { 0 } else { $FaultRate }
            & $Exe benchmark --run $RunDir --dataset $Dataset --count $TxCount `
                --concurrency $Concurrency --batch-size $BatchSize --mode $m `
                --fault-rate $RunFault --seed $Seed
            if ($LASTEXITCODE -ne 0) { throw "benchmark failed for $RunName" }

            $Metrics = Get-Content (Join-Path $RunDir "benchmark-metrics.json") -Raw | ConvertFrom-Json
            $Results += [PSCustomObject]@{
                Mode            = $Metrics.mode.ToUpper()
                Partition       = $Metrics.partition.ToUpper()
                Shards          = $Metrics.shards
                NodesPerShard   = $Metrics.nodes_per_shard
                Brokers         = $Metrics.brokers
                FaultPct        = $Metrics.fault_rate_percent
                TxCount         = $TxCount
                DeliveredTPS    = [Math]::Round($Metrics.delivered_tps, 3)
                SettledTPS      = [Math]::Round($Metrics.completed_original_tps, 3)
                MeanLat_s       = [Math]::Round($Metrics.credit_latency_mean_seconds, 3)
                MedianLat_s     = [Math]::Round($Metrics.credit_latency_median_seconds, 3)
                P95Lat_s        = [Math]::Round($Metrics.credit_latency_p95_seconds, 3)
                MinLat_s        = [Math]::Round($Metrics.credit_latency_min_seconds, 3)
                MaxLat_s        = [Math]::Round($Metrics.credit_latency_max_seconds, 3)
                CrossRatioPct   = [Math]::Round($Metrics.cross_shard_ratio_percent, 1)
                Direct          = $Metrics.direct_txs
                Ordinary        = $Metrics.ordinary_completed
                Compensated     = $Metrics.compensated_completed
                RolledBack      = $Metrics.rolled_back_count
                Refused         = $Metrics.unavailable_count
                CommKB_Total    = [Math]::Round($Metrics.comm_bytes_total / 1024.0, 2)
                CommKB_PerTx    = [Math]::Round($Metrics.comm_bytes_per_tx / 1024.0, 2)
                StorageKB_Total = [Math]::Round($Metrics.storage_bytes_total / 1024.0, 2)
                ShardVariance   = [Math]::Round($Metrics.shard_workload_variance, 2)
                Blocks          = $Metrics.unique_finalized_workload_blocks
                MeanBlockOcc    = [Math]::Round($Metrics.mean_workload_block_occupancy, 2)
                Workload_s      = [Math]::Round($Metrics.workload_seconds, 3)
                Conserved       = if ($Metrics.conservation_passed) { "PASS" } else { "FAIL" }
                Agreed          = if ($Metrics.all_replicas_agreed) { "PASS" } else { "FAIL" }
            }
        } finally {
            Stop-Cluster $Procs
            Start-Sleep -Milliseconds 300
        }
    }
}

$CsvOut = Join-Path $SessionDir "results_summary.csv"
$Results | Export-Csv -Path $CsvOut -NoTypeInformation -Encoding UTF8

Write-Host ""
Write-Host "========================================================================" -ForegroundColor Green
Write-Host "                   BENCHMARK RESULTS (REAL SIMULATION)                  " -ForegroundColor Green
Write-Host "========================================================================" -ForegroundColor Green

foreach ($r in $Results) {
    Write-Host ""
    Write-Host ("  >>> MODE: {0}  |  PARTITION: {1}  |  k={2} shards  n={3} nodes/shard  bs={4} brokers  alpha={5}% <<<" -f $r.Mode, $r.Partition, $r.Shards, $r.NodesPerShard, $r.Brokers, $r.FaultPct) -ForegroundColor White -BackgroundColor DarkBlue
    Write-Host ("      DELIVERED TPS   : {0} tx/s   (Settled TPS: {1} tx/s)" -f $r.DeliveredTPS, $r.SettledTPS) -ForegroundColor Yellow
    Write-Host ("      LATENCY (mean)  : {0} s      (Median: {1} s | P95: {2} s | Min: {3} s | Max: {4} s)" -f $r.MeanLat_s, $r.MedianLat_s, $r.P95Lat_s, $r.MinLat_s, $r.MaxLat_s) -ForegroundColor Yellow
    Write-Host ("      CROSS-SHARD %   : {0}%       (Direct={1} | Ordinary={2} | Compensated={3} | RolledBack={4} | Refused={5})" -f $r.CrossRatioPct, $r.Direct, $r.Ordinary, $r.Compensated, $r.RolledBack, $r.Refused) -ForegroundColor Cyan
    Write-Host ("      COMM OVERHEAD   : {0} KB total  ({1} KB/tx)" -f $r.CommKB_Total, $r.CommKB_PerTx) -ForegroundColor Cyan
    Write-Host ("      STORAGE (Bolt)  : {0} KB total  |  Shard Variance: {1}  |  Blocks: {2} (avg {3} cmd/blk)" -f $r.StorageKB_Total, $r.ShardVariance, $r.Blocks, $r.MeanBlockOcc) -ForegroundColor Cyan
    Write-Host ("      TOTAL TIME      : {0} s      |  Conservation: {1}  |  All Replicas Agreed: {2}" -f $r.Workload_s, $r.Conserved, $r.Agreed) -ForegroundColor Green
}

Write-Host ""
Write-Host "Graph-ready summary CSV:" -ForegroundColor White
Write-Host "  $CsvOut" -ForegroundColor Green
Write-Host "Full per-run JSON metrics & proof traces saved under:" -ForegroundColor White
Write-Host "  $SessionDir" -ForegroundColor Green
Write-Host "========================================================================" -ForegroundColor Green
Write-Host ""

$Results | Format-Table Mode, Partition, Shards, TxCount, FaultPct, DeliveredTPS, MeanLat_s, P95Lat_s, CrossRatioPct, Compensated, RolledBack, CommKB_PerTx, StorageKB_Total, ShardVariance, Conserved -AutoSize
