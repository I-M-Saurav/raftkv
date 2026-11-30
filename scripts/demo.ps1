<#
.SYNOPSIS
  One-command interview demo for RaftKV: build, start a cluster, and walk through
  election, replication, leader failover, crash recovery and loss of quorum.

.EXAMPLE
  powershell -ExecutionPolicy Bypass -File .\scripts\demo.ps1
  powershell -ExecutionPolicy Bypass -File .\scripts\demo.ps1 -NodeCount 3
  powershell -ExecutionPolicy Bypass -File .\scripts\demo.ps1 -NoPause
#>
param(
    [ValidateRange(3,10)]
    [int]$NodeCount = 5,
    [switch]$NoPause,      # run straight through without waiting for Enter
    [switch]$SkipBuild
)

$ErrorActionPreference = "Stop"
Set-Location (Join-Path $PSScriptRoot "..")   # always run from the repo root

$script:nodes = @{}   # id -> process

# ---------------------------------------------------------------- helpers ---
function Say($text, $color = "Cyan") { Write-Host $text -ForegroundColor $color }

function Step($title, $talk) {
    Write-Host ""
    Say ("=" * 70) DarkGray
    Say $title Yellow
    if ($talk) { Say ("  say: " + $talk) DarkGray }
    Say ("=" * 70) DarkGray
    if (-not $NoPause) { [void](Read-Host "  (press Enter to run)") }
}

function HttpPort($id) { 8080 + $id }
function RaftPort($id) { 9000 + $id }

function Get-Status($id) {
    try {
        return Invoke-RestMethod -Uri "http://localhost:$(HttpPort $id)/status" -TimeoutSec 1
    } catch { return $null }
}

function Show-Cluster {
    $rows = foreach ($id in 1..$NodeCount) {
        $s = Get-Status $id
        if ($s) {
            [pscustomobject]@{ Node = $id; State = $s.state; Term = $s.term; Leader = $s.leader_id
                               Commit = $s.commit_index; Applied = $s.last_applied }
        } else {
            [pscustomobject]@{ Node = $id; State = "DOWN"; Term = "-"; Leader = "-"; Commit = "-"; Applied = "-" }
        }
    }
    $rows | Format-Table -AutoSize | Out-String | Write-Host
}

function Find-Leader {
    foreach ($id in 1..$NodeCount) {
        $s = Get-Status $id
        if ($s -and $s.state -eq "Leader") { return $id }
    }
    return $null
}

# Wait until exactly one live leader exists and every live node agrees on it.
function Wait-ForLeader([int]$timeoutSec = 15, [int]$exclude = 0) {
    $deadline = (Get-Date).AddSeconds($timeoutSec)
    while ((Get-Date) -lt $deadline) {
        $leaders = @()
        foreach ($id in 1..$NodeCount) {
            if ($id -eq $exclude) { continue }
            $s = Get-Status $id
            if ($s -and $s.state -eq "Leader") { $leaders += $id }
        }
        if ($leaders.Count -eq 1) { return $leaders[0] }
        Start-Sleep -Milliseconds 200
    }
    return $null
}

function Start-Node($id) {
    $nodeArgs = @("--id", "$id", "--raft-addr", "localhost:$(RaftPort $id)", "--http-addr", ":$(HttpPort $id)")
    $script:nodes[$id] = Start-Process -FilePath ".\raftkv.exe" -ArgumentList $nodeArgs -PassThru
}

function Stop-Node($id) {
    $p = $script:nodes[$id]
    if ($p -and -not $p.HasExited) { Stop-Process -Id $p.Id -Force }
}

function Kv-Put($id, $key, $value) {
    try {
        $r = Invoke-WebRequest -Uri "http://localhost:$(HttpPort $id)/kv/$key" -Method Put `
             -Body $value -ContentType "text/plain" -UseBasicParsing -TimeoutSec 6
        return [int]$r.StatusCode
    } catch {
        if ($_.Exception.Response) { return [int]$_.Exception.Response.StatusCode }
        return "no response"
    }
}

function Kv-Get($id, $key) {
    try {
        $r = Invoke-WebRequest -Uri "http://localhost:$(HttpPort $id)/kv/$key" -UseBasicParsing -TimeoutSec 2
        return $r.Content
    } catch { return $null }
}

# Followers apply a little after the leader, so poll briefly.
function Wait-ForValue($id, $key, $expected, [int]$timeoutSec = 5) {
    $deadline = (Get-Date).AddSeconds($timeoutSec)
    while ((Get-Date) -lt $deadline) {
        if ((Kv-Get $id $key) -eq $expected) { return $true }
        Start-Sleep -Milliseconds 100
    }
    return $false
}

function Show-Reads($key, $ids) {
    foreach ($id in $ids) {
        $v = Kv-Get $id $key
        if ($null -eq $v) { $v = "(not found / node down)" }
        Write-Host ("  GET node {0} /kv/{1}  ->  {2}" -f $id, $key, $v)
    }
}

# --------------------------------------------------------------- preflight ---
if (-not (Get-Command go -ErrorAction SilentlyContinue)) {
    Write-Host "Go is not installed or not on PATH. Install it from https://go.dev/dl/ and retry." -ForegroundColor Red
    exit 1
}

try {
    # ------------------------------------------------------------- 0. build ---
    Step "0. Build" "Single Go binary. Every node runs the same program, only flags differ."
    if (-not $SkipBuild) {
        go build -o raftkv.exe ./cmd/node
        if ($LASTEXITCODE -ne 0) { throw "go build failed" }
    }
    Say "  built raftkv.exe"

    # ------------------------------------------------------------ 1. start ---
    Step "1. Start a $NodeCount-node cluster" "Static membership from cluster.yaml. gRPC between nodes, HTTP for clients. Each node has its own WAL dir under data/."
    .\scripts\generate-config.ps1 -NodeCount $NodeCount | Out-Null
    if (Test-Path data) { Remove-Item -Recurse -Force data }
    foreach ($id in 1..$NodeCount) { Start-Node $id; Start-Sleep -Milliseconds 200 }
    $leader = Wait-ForLeader
    if (-not $leader) { throw "no leader elected within 15s - check the node windows for errors (Windows Firewall prompt?)" }
    Show-Cluster
    Say "  leader elected: node $leader" Green
    Say "  talking point: randomized 150-300ms election timeout, majority of $([math]::Floor($NodeCount/2)+1) votes, heartbeats every 50ms." DarkGray

    # --------------------------------------------------------- 2. replicate ---
    $follower = (1..$NodeCount | Where-Object { $_ -ne $leader })[0]
    Step "2. Write through a FOLLOWER (node $follower)" "A non-leader forwards the write to the leader. The leader appends to its log, replicates via AppendEntries, commits on majority, applies, then replies."
    $code = Kv-Put $follower "city" "roorkee"
    Say "  PUT node $follower /kv/city = roorkee   -> HTTP $code"
    [void](Wait-ForValue ($leader) "city" "roorkee")
    Start-Sleep -Milliseconds 300
    Show-Reads "city" (1..$NodeCount)
    Show-Cluster
    Say "  talking point: commit_index and last_applied match on every node. Reads are served locally (eventually consistent on followers)." DarkGray

    # ---------------------------------------------------------- 3. failover ---
    Step "3. Kill the leader (node $leader)" "Hard kill, no graceful shutdown. Followers stop receiving heartbeats, a timer fires, one becomes a candidate with term+1."
    $oldTerm = (Get-Status (($leader % $NodeCount) + 1)).term
    Stop-Node $leader
    $newLeader = Wait-ForLeader 15 $leader
    if (-not $newLeader) { throw "no new leader elected after killing node $leader" }
    Show-Cluster
    Say "  new leader: node $newLeader (term moved on from $oldTerm)" Green
    Say "  talking point: election restriction (5.4.1) means the new leader has every committed entry. Data survived:" DarkGray
    $alive = 1..$NodeCount | Where-Object { $_ -ne $leader }
    Show-Reads "city" $alive
    $code = Kv-Put $newLeader "after" "failover"
    Say "  PUT node $newLeader /kv/after = failover   -> HTTP $code"

    # ----------------------------------------------------------- 4. recover ---
    Step "4. Restart the dead node (node $leader)" "Its WAL has currentTerm, votedFor and the log. It comes back as a follower, sees a higher term, and catches up through AppendEntries."
    Start-Node $leader
    $ok = Wait-ForValue $leader "after" "failover" 10
    Show-Cluster
    if ($ok) {
        Say "  node $leader caught up and has the write it missed while it was down." Green
    } else {
        Say "  node $leader has not caught up yet (check its window)." Red
    }
    Say "  talking point: persist-before-respond. A restarted node can never forget a vote it already cast." DarkGray

    # ------------------------------------------------------------ 5. quorum ---
    $majority = [math]::Floor($NodeCount / 2) + 1
    Step "5. Lose quorum: kill $majority of $NodeCount nodes" "Raft picks consistency over availability (CAP). With no majority, nothing can be committed, so writes must fail rather than diverge."
    $victims = @(1..$NodeCount | Select-Object -First $majority)
    $survivors = @(1..$NodeCount | Where-Object { $victims -notcontains $_ })
    foreach ($v in $victims) { Stop-Node $v }
    Start-Sleep -Seconds 1
    $target = $survivors[0]
    $code = Kv-Put $target "nope" "should-not-commit"
    Say "  PUT node $target /kv/nope   -> $code   (expected: failure, e.g. 503 or 504)" Yellow
    Say "  reads still work from local state:" DarkGray
    Show-Reads "city" $survivors
    Say "  restarting the killed nodes restores quorum..." DarkGray
    foreach ($v in $victims) { Start-Node $v }
    $l = Wait-ForLeader 20
    if ($l) { Say "  quorum restored, leader is node $l" Green } else { Say "  no leader yet - give it a few more seconds" Red }
    Show-Cluster

    Write-Host ""
    Say "Demo complete. Nodes are still running - try curl.exe against http://localhost:8081/status etc." Green
    Say "Press Enter to shut down the cluster." DarkGray
    [void](Read-Host)
}
finally {
    foreach ($id in @($script:nodes.Keys)) { Stop-Node $id }
    Say "Cluster stopped." DarkGray
}
