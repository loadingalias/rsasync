# The movable echo against the local echo on one Windows host, both on IOCP (R538): the CPU of the
# server for each request, and the latency of the client. Run it on this Mac, from a detached
# worktree of the commit, on a host with 16 or more CPUs:
#
#   DEV_REPO_ROOT=<worktree> ~/dev-machines/dev-machine run rsasync aws-windows-intel-gnr-profile \
#     --ephemeral --execute powershell.exe -NoProfile -ExecutionPolicy Bypass -File probe/run-windows.ps1
#
# Each cell `<connections>:<rate>:<workers>` runs the echoes in the order of `-Order`, one window
# each: `base` serves from local workers, `movable` from movable workers, and `plain` from local
# tasks with movable streams, so the ratios of `probe/compare-guard.py` are those of each echo to
# the local echo. The server runs on
# CPUs 0-3 and the client (8 workers) on CPUs 4-11, each by the affinity of its process, because
# the runtime binds no thread on Windows. 1 s into the window of the client, after its connects
# (3 s) and its warm-up (`-Warmup`), and for 8 s, the script counts the cycles
# (`QueryProcessCycleTime`) and the CPU time of the server, in user mode and in all. A window starts when
# the connections of the earlier windows left too few free ports: each one holds its port in
# `TIME_WAIT`, and the dynamic range has 55,536 ports. It writes the files of `probe/compare-guard.py` to `target\windows-bench`, and then
# prints each of them after a line `=== <file>`, because an ephemeral host keeps no file.
param(
    [string]$Cells = '1000:100000:4 10000:100000:4',
    [string]$Order = 'base plain movable movable plain base base plain movable movable plain base',
    [int]$Window = 20,
    [int]$Warmup = 10
)
$ErrorActionPreference = 'Stop'
Set-Location (Split-Path -Parent $PSScriptRoot)
Add-Type -Namespace Probe -Name Native -MemberDefinition @'
[System.Runtime.InteropServices.DllImport("kernel32.dll", SetLastError = true)]
public static extern bool QueryProcessCycleTime(System.IntPtr process, out ulong cycles);
'@

cargo build --quiet --release --locked -p probe
if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }
$probe = (Resolve-Path 'target\release\probe.exe').Path
$evidence = 'target\windows-bench'
Remove-Item -Recurse -Force -ErrorAction SilentlyContinue $evidence
New-Item -ItemType Directory -Path $evidence | Out-Null

'== host'
cmd /c ver
(Get-CimInstance Win32_Processor | Select-Object -First 1).Name
"logical processors: $([Environment]::ProcessorCount)"
netsh int ipv4 set dynamicport tcp start=10000 num=55536 | Out-Null
netsh int ipv4 show dynamicport tcp

# The cycles and the CPU time of `process`.
function Measure-Server($process) {
    $cycles = [uint64]0
    if (-not [Probe.Native]::QueryProcessCycleTime($process.Handle, [ref]$cycles)) {
        throw 'QueryProcessCycleTime failed'
    }
    $process.Refresh()
    @{ Cycles = $cycles; Time = $process.TotalProcessorTime; User = $process.UserProcessorTime }
}

foreach ($cell in $Cells.Split(' ')) {
    $connections, $rate, $workers = $cell.Split(':')
    $index = 0
    foreach ($echo in $Order.Split(' ')) {
        $index++
        $name = "c$connections-r$rate-w$index-$echo"
        "== $name"
        for ($i = 0; $i -lt 60; $i++) {
            $waiting = @(Get-NetTCPConnection -State TimeWait -ErrorAction SilentlyContinue).Count
            if ($waiting + [int]$connections -le 45000) { break }
            Start-Sleep -Seconds 5
        }
        $serve = switch ($echo) {
            'base' { "server --workers $workers" }
            'plain' { "server --workers $workers --echo plain" }
            default { "server --workers 0 --movable $workers --echo movable" }
        }
        $log = "$evidence\$name.server.log"
        $server = Start-Process -FilePath $probe -ArgumentList "$serve --port 7000 --completions 64" -PassThru -NoNewWindow `
            -RedirectStandardOutput $log -RedirectStandardError "$log.err"
        $server.ProcessorAffinity = [IntPtr]0xF
        for ($i = 0; $i -lt 100 -and -not (Select-String -Path $log -Pattern 'listening' -Quiet); $i++) {
            Start-Sleep -Milliseconds 100
        }
        if (-not (Select-String -Path $log -Pattern 'listening' -Quiet)) { throw "the server of $name did not listen" }
        $client = Start-Process -FilePath $probe -PassThru -NoNewWindow `
            -ArgumentList "client --target 127.0.0.1:7000 --connections $connections --rate $rate --workers 8 --warmup $Warmup --window $Window --seed 1" `
            -RedirectStandardOutput "$evidence\$name.client.json" -RedirectStandardError "$evidence\$name.client.err"
        # The handle stays open, so the exit code of the client stays readable after its exit.
        $null = $client.Handle
        $client.ProcessorAffinity = [IntPtr]0xFF0
        Start-Sleep -Seconds (3 + $Warmup + 1)
        $before = Measure-Server $server
        $clock = [Diagnostics.Stopwatch]::StartNew()
        Start-Sleep -Seconds 8
        $after = Measure-Server $server
        $scale = 8000 / $clock.Elapsed.TotalMilliseconds
        $client.WaitForExit()
        Stop-Process -Id $server.Id -Force
        Start-Sleep -Seconds 2
        # The counts of 8 s, in the CSV form of `perf stat -x,`: the CPU time in milliseconds.
        $time = ($after.Time - $before.Time).TotalMilliseconds * $scale
        $user = ($after.User - $before.User).TotalMilliseconds * $scale
        $cycles = ($after.Cycles - $before.Cycles) * $scale
        "{0:F3},msec,task-clock`n{1:F3},msec,user-time`n{2:F0},,cycles" -f $time, $user, $cycles |
            Set-Content "$evidence\$name.perf.csv"
        Get-Content "$evidence\$name.client.json" -Tail 1
        if ($client.ExitCode -ne 0) { "the client of $name failed: $(Get-Content "$evidence\$name.client.err")" }
    }
}

foreach ($file in Get-ChildItem $evidence -File) {
    "=== $($file.Name)"
    Get-Content $file.FullName
}
