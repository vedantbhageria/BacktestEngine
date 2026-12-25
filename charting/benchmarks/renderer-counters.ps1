param([string]$ProcessIds, [int]$SampleCount = 0)
$ids = @($ProcessIds.Split(',') | ForEach-Object { [int]$_ })
$ErrorActionPreference = 'Continue'
try {
    $arguments = @{Counter='\GPU Engine(*)\Utilization Percentage'; SampleInterval=1; ErrorAction='SilentlyContinue'}
    if ($SampleCount -gt 0) { $arguments.MaxSamples = $SampleCount } else { $arguments.Continuous = $true }
    Get-Counter @arguments |
        ForEach-Object {
            $engines = @{}
            foreach ($counter in $_.CounterSamples) {
                if ($counter.Status -in 0,1 -and $counter.InstanceName -match '^pid_(\d+)_(.+)$' -and $ids -contains [int]$Matches[1]) {
                    $engine = $Matches[2]
                    $engines[$engine] = [double]$engines[$engine] + [Math]::Max(0, $counter.CookedValue)
                }
            }
            $processes = @(Get-Process -Id $ids -ErrorAction SilentlyContinue)
            $maxEngine = ($engines.Values | Measure-Object -Maximum).Maximum
            $gpu = if ($null -eq $maxEngine) { 0.0 } else { [double]$maxEngine }
            [pscustomobject]@{
                timestamp = [DateTimeOffset]::UtcNow.ToUnixTimeMilliseconds()
                gpuBusiestEnginePct = $gpu
                gpuEngines = $engines
                privateBytes = ($processes | Measure-Object PrivateMemorySize64 -Sum).Sum
                workingSetBytes = ($processes | Measure-Object WorkingSet64 -Sum).Sum
            } | ConvertTo-Json -Compress -Depth 4
        }
} catch {
    [pscustomobject]@{error=$_.Exception.Message} | ConvertTo-Json -Compress
}
