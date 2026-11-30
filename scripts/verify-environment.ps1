[CmdletBinding()]
param()

$ErrorActionPreference = 'Stop'
$ProjectRoot = Split-Path -Parent $PSScriptRoot
Push-Location $ProjectRoot
$PassCount = 0
$FailCount = 0
$Name = $null
$LocalCsv = $null
$Download = $null

function Write-Pass([string]$Message) {
    Write-Host "PASS: $Message" -ForegroundColor Green
    $script:PassCount++
}
function Write-Fail([string]$Message) {
    Write-Host "FAIL: $Message" -ForegroundColor Red
    $script:FailCount++
}
function Invoke-ComposeText([string[]]$ComposeArgs) {
    $result = & docker compose @ComposeArgs 2>&1
    if ($LASTEXITCODE -ne 0) { throw "docker compose $($ComposeArgs -join ' ') failed: $result" }
    return ($result -join "`n")
}
function Test-ServiceHealthy([string]$Service) {
    $id = (& docker compose ps --all -q $Service 2>$null | Select-Object -First 1)
    if (-not $id) { return $false }
    $state = (& docker inspect -f '{{if .State.Health}}{{.State.Health.Status}}{{else}}{{.State.Status}}{{end}}' $id 2>$null | Select-Object -First 1)
    return $state -eq 'healthy'
}
function Test-Ui([string]$Service, [string]$ContainerPort, [string]$Path) {
    $mapped = (& docker compose port $Service $ContainerPort 2>$null | Select-Object -First 1)
    if (-not $mapped) { throw "No host port mapping for ${Service}:$ContainerPort" }
    $hostPort = ($mapped -split ':')[-1]
    $response = Invoke-WebRequest -Uri "http://localhost:$hostPort$Path" -UseBasicParsing -TimeoutSec 10
    if ($response.StatusCode -ne 200) { throw "HTTP $($response.StatusCode) from ${Service} UI" }
}

try {
    Write-Host 'Checking Compose configuration and service health...'
    try { Invoke-ComposeText @('config', '--quiet') | Out-Null; Write-Pass 'Compose configuration is valid' }
    catch { Write-Fail $_.Exception.Message }

    $services = @('namenode','datanode','resourcemanager','nodemanager','spark-master','spark-worker')
    for ($attempt = 0; $attempt -lt 90; $attempt++) {
        $allHealthy = $true
        foreach ($service in $services) { if (-not (Test-ServiceHealthy $service)) { $allHealthy = $false } }
        if ($allHealthy) { break }
        Start-Sleep -Seconds 2
    }
    foreach ($service in $services) {
        if (Test-ServiceHealthy $service) { Write-Pass "$service is healthy" }
        else { Write-Fail "$service is not healthy" }
    }
    foreach ($service in @('storage-init','hdfs-init')) {
        $id = (& docker compose ps --all -q $service 2>$null | Select-Object -First 1)
        if ($id) { $code = (& docker inspect -f '{{.State.ExitCode}}' $id 2>$null | Select-Object -First 1) } else { $code = $null }
        if ($code -eq '0') { Write-Pass "$service completed successfully" }
        else { Write-Fail "$service has not completed successfully (exit: $code)" }
    }

    $safeMode = Invoke-ComposeText @('exec','-T','namenode','hdfs','dfsadmin','-safemode','get')
    if ($safeMode -match 'Safe mode is OFF') { Write-Pass 'HDFS is out of safe mode' } else { Write-Fail 'HDFS is in safe mode' }
    $report = Invoke-ComposeText @('exec','-T','namenode','hdfs','dfsadmin','-report')
    if ($report -match 'Live datanodes \(1\)') { Write-Pass 'one DataNode is registered' } else { Write-Fail 'one DataNode is registered' }
    & docker compose exec -T namenode hdfs dfs -test -d /user/omar/input 2>$null
    if ($LASTEXITCODE -eq 0) { Write-Pass 'HDFS user input directory exists' } else { Write-Fail 'HDFS user input directory exists' }

    $rmCheck = & docker compose exec -T resourcemanager sh -lc "curl -fsS http://localhost:8088/ws/v1/cluster/info >/dev/null && curl -fsS http://localhost:8088/ws/v1/cluster/metrics | grep -Eq 'availableMB[^0-9]*[1-9]'" 2>&1
    if ($LASTEXITCODE -eq 0) { Write-Pass 'YARN responds and reports available cluster memory' } else { Write-Fail 'YARN metrics are unavailable' }
    $nodes = Invoke-ComposeText @('exec','-T','resourcemanager','yarn','node','-list','-all')
    if ($nodes -match 'RUNNING') { Write-Pass 'YARN has a RUNNING NodeManager' } else { Write-Fail 'YARN NodeManager is not registered' }

    $masterProbe = "import json,urllib.request; print(json.dumps(json.load(urllib.request.urlopen('http://spark-master:8080/json/',timeout=5))))"
    $masterProbeB64 = [Convert]::ToBase64String([Text.Encoding]::UTF8.GetBytes($masterProbe))
    $masterJson = Invoke-ComposeText @('exec','-T','spark-master','python3','-c',"exec(__import__('base64').b64decode('$masterProbeB64'))")
    $master = $masterJson | ConvertFrom-Json
    if ($master.status -eq 'ALIVE') { Write-Pass 'Spark Master is ALIVE' } else { Write-Fail 'Spark Master is unavailable' }
    if (@($master.workers | Where-Object { $_.state -eq 'ALIVE' }).Count -gt 0) { Write-Pass 'Spark Worker is registered and ALIVE' } else { Write-Fail 'Spark Worker is not registered' }

    foreach ($ui in @(
        @{ Service='namenode'; Port='9870'; Path='/' },
        @{ Service='resourcemanager'; Port='8088'; Path='/ws/v1/cluster/info' },
        @{ Service='spark-master'; Port='8080'; Path='/' },
        @{ Service='spark-worker'; Port='8081'; Path='/' }
    )) {
        try { Test-Ui $ui.Service $ui.Port $ui.Path; Write-Pass "$($ui.Service) web UI responds" }
        catch { Write-Fail "$($ui.Service) web UI: $($_.Exception.Message)" }
    }

    $Name = "verify-$([guid]::NewGuid().ToString('N')).csv"
    $LocalCsv = Join-Path $ProjectRoot "data\input\$Name"
    $Download = Join-Path $ProjectRoot "data\output\$Name"
    @('item,quantity,unit_price_cents','apple,2,150','banana,3,200') | Set-Content -LiteralPath $LocalCsv -Encoding ascii
    $RemoteCsv = "/user/omar/input/$Name"
    & docker compose exec -T namenode hdfs dfs -put "/workspace/data/input/$Name" $RemoteCsv
    $putCode = $LASTEXITCODE
    if ($putCode -eq 0) {
        & docker compose exec -T namenode hdfs dfs -get $RemoteCsv "/workspace/data/output/$Name"
        if ($LASTEXITCODE -eq 0 -and (Compare-Object (Get-Content -LiteralPath $LocalCsv) (Get-Content -LiteralPath $Download)).Count -eq 0) { Write-Pass 'HDFS upload, download, and content comparison succeeded' }
        else { Write-Fail 'HDFS upload/download integration failed' }
    } else { Write-Fail 'HDFS upload/download integration failed' }

    $Stamp = [guid]::NewGuid().ToString('N')
    $MrOut = "/user/omar/verification/wordcount-$Stamp"
    & docker compose exec -T namenode hdfs dfs -mkdir -p /user/omar/verification
    & docker compose exec -T namenode yarn jar /opt/hadoop/share/hadoop/mapreduce/hadoop-mapreduce-examples-3.5.0.jar wordcount $RemoteCsv $MrOut
    if ($LASTEXITCODE -eq 0) {
        & docker compose exec -T namenode hdfs dfs -test -s "$MrOut/part-r-00000"
        if ($LASTEXITCODE -eq 0) { Write-Pass 'MapReduce wordcount completed through YARN' } else { Write-Fail 'MapReduce output is missing' }
    } else { Write-Fail 'MapReduce-on-YARN integration failed' }

    $shellCommand = 'printf ''print("PYSPARK_SHELL_OK")\nexit()\n'' | script -q -e -c "/opt/spark/bin/pyspark --master spark://spark-master:7077" /dev/null'
    $shellOutput = Invoke-ComposeText @('exec','-T','spark-master','bash','-lc',$shellCommand)
    if ($shellOutput -match 'PYSPARK_SHELL_OK') { Write-Pass 'PySpark shell started successfully' } else { Write-Fail 'PySpark shell test failed' }
    $ShellUiClosed = $false
    for ($attempt = 0; $attempt -lt 30; $attempt++) {
        & docker compose exec -T spark-master sh -lc 'curl -fsS --max-time 1 http://spark-master:4040/ >/dev/null 2>&1' 2>$null
        if ($LASTEXITCODE -ne 0) { $ShellUiClosed = $true; break }
        Start-Sleep -Seconds 1
    }
    if ($ShellUiClosed) { Write-Pass 'PySpark shell released the Application UI port' }
    else { Write-Fail 'PySpark shell UI did not release port 4040' }

    $Parquet = "/user/omar/verification/spark-$Stamp.parquet"
    $AppMapping = (& docker compose port spark-master 4040 2>$null | Select-Object -First 1)
    if (-not $AppMapping) {
        Write-Fail 'Spark Application UI port is not published'
    } else {
        $AppPort = ($AppMapping -split ':')[-1]
        $SparkStdout = [System.IO.Path]::GetTempFileName()
        $SparkStderr = [System.IO.Path]::GetTempFileName()
        try {
            $DockerPath = (Get-Command docker).Source
            $SparkArgs = @('compose','exec','-T','spark-master','/opt/spark/bin/spark-submit','--master','spark://spark-master:7077','/opt/project/scripts/test-integration.py',$RemoteCsv,$Parquet)
            $SparkProcess = Start-Process -FilePath $DockerPath -ArgumentList $SparkArgs -WindowStyle Hidden -PassThru -RedirectStandardOutput $SparkStdout -RedirectStandardError $SparkStderr
            $AppUiReady = $false
            for ($attempt = 0; $attempt -lt 40; $attempt++) {
                try {
                    $response = Invoke-WebRequest -Uri "http://localhost:$AppPort/" -UseBasicParsing -TimeoutSec 2
                    if ($response.StatusCode -eq 200) { $AppUiReady = $true; break }
                } catch { }
                $SparkProcess.Refresh()
                if ($SparkProcess.HasExited) { break }
                Start-Sleep -Milliseconds 500
            }
            if ($AppUiReady) { Write-Pass "Spark Application UI responds on localhost:$AppPort while the job runs" }
            else { Write-Fail 'Spark Application UI did not respond on its published port' }
            $SparkProcess.WaitForExit()
            $SparkOutput = (Get-Content -LiteralPath $SparkStdout -Raw) + (Get-Content -LiteralPath $SparkStderr -Raw)
            if ($SparkOutput) { Write-Host $SparkOutput }
            & docker compose exec -T namenode hdfs dfs -test -e "$Parquet/_SUCCESS" *> $null
            $ParquetSuccess = $LASTEXITCODE -eq 0
            $SparkAssertions = ($SparkOutput -match 'PASS: PySpark created and displayed DataFrames\.') -and ($SparkOutput -match 'PASS: transformed Parquet written to and read from HDFS:') -and ($SparkOutput -match 'PASS: Spark Application UI returned HTTP 200:')
            if ($SparkProcess.ExitCode -eq 0) {
                Write-Pass 'Spark read CSV from HDFS, transformed and wrote/read Parquet'
            } elseif (($null -eq $SparkProcess.ExitCode) -and $SparkAssertions -and $ParquetSuccess) {
                Write-Pass 'Spark read CSV from HDFS, transformed and wrote/read Parquet (HDFS output and application assertions verified; Windows did not expose the process exit code)'
            } else {
                Write-Fail "Spark-to-HDFS DataFrame integration failed (exit code: $($SparkProcess.ExitCode); HDFS _SUCCESS: $ParquetSuccess)"
            }
        } finally {
            Remove-Item -LiteralPath $SparkStdout,$SparkStderr -Force -ErrorAction SilentlyContinue
        }
    }
}
catch {
    Write-Fail $_.Exception.Message
}
finally {
    if ($Name) { & docker compose exec -T namenode hdfs dfs -rm -f "/user/omar/input/$Name" *> $null }
    if ($LocalCsv -and (Test-Path -LiteralPath $LocalCsv)) { Remove-Item -LiteralPath $LocalCsv -Force }
    if ($Download -and (Test-Path -LiteralPath $Download)) { Remove-Item -LiteralPath $Download -Force }
    Pop-Location
}

Write-Host "`nVerification summary: $PassCount passed, $FailCount failed."
if ($FailCount -gt 0) { exit 1 }
exit 0
