param(

    [ValidateSet(100, 500, 1000)]
    [int]$Rate = 100,

    [ValidateSet(10, 30, 60)]
    [int]$WindowSeconds = 10

)

$ErrorActionPreference = "Stop"

$projectRoot = Split-Path -Parent $PSScriptRoot

Push-Location $projectRoot

function Assert-CommandSuccess {

    if ($LASTEXITCODE -ne 0) {

        throw "External command failed."
    }
}


function New-BenchmarkTopic {

    param([string]$Topic)

    docker compose exec -T broker `
        /opt/kafka/bin/kafka-topics.sh `
        --bootstrap-server broker:19092 `
        --create `
        --topic $Topic `
        --partitions 1 `
        --replication-factor 1 `
        --config message.timestamp.type=LogAppendTime

    Assert-CommandSuccess
}


function Get-EndOffset {

    param([string]$Topic)

    $raw = docker compose exec -T broker `
        /opt/kafka/bin/kafka-get-offsets.sh `
        --bootstrap-server broker:19092 `
        --topic $Topic `
        --time -1

    Assert-CommandSuccess

    if (@($raw).Count -ne 1) {

        throw "Expected one Kafka partition."
    }

    return [long](($raw.Trim() -split ":")[-1])
}


$containerStarted = $false
$experimentPassed = $false

try {

    $limit = 10000

    $expectedWindows = switch ($WindowSeconds) {

        10 { 35 }
        30 { 16 }
        60 { 8 }
    }

    $suffix = [Guid]::NewGuid().ToString("N").Substring(0, 6)

    $timestamp = Get-Date -Format "yyyyMMdd-HHmmss"

    $runId = "perf-$Rate-${WindowSeconds}s-$timestamp-$suffix"

    $inputTopic = "$runId-input"

    $outputTopic = "$runId-results"

    $containerName = "ethereum-$runId"

    $directory = ".\outputs\phase2\performance"

    $replayerDirectory = ".\outputs\phase2\replayer"

    New-Item -ItemType Directory -Force `
        $directory, $replayerDirectory | Out-Null

    $readyName = "${runId}_ready.json"

    $executionName = "${runId}_execution.json"

    $scopeName = "${runId}_scope.json"

    $validationName = "${runId}_validation.json"

    $readyPath = Join-Path $directory $readyName

    docker compose up -d --wait broker

    Assert-CommandSuccess

    New-BenchmarkTopic -Topic $inputTopic

    New-BenchmarkTopic -Topic $outputTopic

    if (
        (Get-EndOffset $inputTopic) -ne 0 -or
        (Get-EndOffset $outputTopic) -ne 0
    ) {

        throw "Benchmark topics must be empty."
    }

    $sparkArgs = @(

        "--master", "local[4]"

        "--driver-memory", "2g"

        "--conf", "spark.sql.session.timeZone=UTC"

        "--conf", "spark.sql.shuffle.partitions=8"

        "--conf", "spark.sql.streaming.noDataMicroBatches.enabled=true"

        "--conf", "spark.jars.ivy=/tmp/spark-ivy"

        "--packages", "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.10"

        "--repositories", "https://repo.maven.apache.org/maven2"

        "/opt/spark/jobs/advanced_streaming_analytics.py"

        "--topic", $inputTopic

        "--output-topic", $outputTopic

        "--run-id", $runId

        "--start-offset", "0"

        "--window-seconds", "$WindowSeconds"

        "--watermark-seconds", "120"

        "--max-offsets-per-trigger", "2000"

        "--mode", "processing-time"

        "--trigger-seconds", "5"

        "--timeout-seconds", "900"

        "--expected-input-records", "$limit"

        "--expected-output-records", "$expectedWindows"

        "--benchmark-ready", "/opt/spark/performance/$readyName"

        "--report", "/opt/spark/performance/$executionName"
    )

    Write-Host "`nSTARTING SPARK BENCHMARK"

    docker compose run -d `
        --name $containerName `
        spark @sparkArgs

    Assert-CommandSuccess

    $containerStarted = $true

    $deadline = (Get-Date).AddSeconds(180)

    while (-not (Test-Path $readyPath)) {

        if ((Get-Date) -gt $deadline) {

            throw "Spark readiness timeout."
        }

        $running = docker inspect `
            --format '{{.State.Running}}' `
            $containerName

        Assert-CommandSuccess

        if ($running -ne "true") {

            throw "Spark stopped before readiness."
        }

        Start-Sleep -Seconds 2
    }

    Write-Host "`nSPARK READY"

    $previousReports = @(

        Get-ChildItem $replayerDirectory `
            -Filter "replay_metrics_*.json" `
            -File |
            ForEach-Object { $_.FullName }
    )

    Write-Host "`nSTARTING PRODUCER"

    docker compose run --rm replayer `
        --bootstrap-servers broker:19092 `
        --dataset /app/data/processed/ethereum_sorted.parquet `
        --topic $inputTopic `
        --rate $Rate `
        --limit $limit

    Assert-CommandSuccess

    $newReports = @(

        Get-ChildItem $replayerDirectory `
            -Filter "replay_metrics_*.json" `
            -File |
            Where-Object {

                $_.FullName -notin $previousReports
            }
    )

    if ($newReports.Count -ne 1) {

        throw "Expected exactly one new replay report."
    }

    $replayPath = Join-Path `
        $directory "${runId}_replay.json"

    Copy-Item $newReports[0].FullName $replayPath

    $replay = Get-Content `
        $replayPath -Raw | ConvertFrom-Json

    if (
        $replay.messages_delivered -ne $limit -or
        $replay.delivery_failures -ne 0 -or
        $replay.pending_delivery_count -ne 0
    ) {

        throw "Producer delivery validation failed."
    }

    Write-Host "`nWAITING FOR SPARK COMPLETION"

    $deadline = (Get-Date).AddSeconds(900)

    while ($true) {

        $running = docker inspect `
            --format '{{.State.Running}}' `
            $containerName

        Assert-CommandSuccess

        if ($running -eq "false") {

            break
        }

        if ((Get-Date) -gt $deadline) {

            throw "Spark completion timeout."
        }

        Start-Sleep -Seconds 3
    }

    $exitCode = docker inspect `
        --format '{{.State.ExitCode}}' `
        $containerName

    Assert-CommandSuccess

    if ($exitCode -ne "0") {

        throw "Spark execution failed."
    }

    docker logs --tail 30 $containerName

    $inputEnd = Get-EndOffset $inputTopic

    $outputEnd = Get-EndOffset $outputTopic

    if (
        $inputEnd -ne $limit -or
        $outputEnd -ne $expectedWindows
    ) {

        throw "Kafka record count mismatch."
    }

    $scope = [ordered]@{

        run_id = $runId

        input_topic = $inputTopic

        input_start_offset = 0

        input_end_offset_exclusive = $inputEnd

        output_topic = $outputTopic

        output_start_offset = 0

        output_end_offset_exclusive = $outputEnd

        window_seconds = $WindowSeconds
    }

    $scopePath = Join-Path $directory $scopeName

    $validationPath = Join-Path $directory $validationName

    $scope | ConvertTo-Json -Depth 8 |
        Set-Content $scopePath -Encoding utf8

    Write-Host "`nINDEPENDENT VALIDATION"

    python -m scripts.verify_advanced_analytics `
        --scope $scopePath `
        --report $validationPath `
        --window-seconds $WindowSeconds `
        --watermark-seconds 120

    Assert-CommandSuccess

    $execution = Get-Content `
        (Join-Path $directory $executionName) `
        -Raw | ConvertFrom-Json

    $validation = Get-Content `
        $validationPath -Raw | ConvertFrom-Json

    if (
        $execution.execution_status -ne "completed" -or
        $execution.input_records -ne $limit -or
        $execution.output_records -ne $expectedWindows -or
        $execution.rows_dropped_by_watermark -ne 0 -or
        $validation.validation_passed -ne $true
    ) {

        throw "Benchmark validation failed."
    }

    $summary = [ordered]@{

        run_id = $runId

        target_rate = $Rate

        actual_producer_rate = `
            $replay.actual_rate_messages_per_second

        window_seconds = $WindowSeconds

        input_records = $inputEnd

        output_records = $outputEnd

        unique_result_ids = $validation.unique_result_ids

        finalized_transactions = `
            $validation.finalized_transactions

        pending_transactions = `
            $validation.pending_transactions

        spark_duration_seconds = `
            $execution.duration_seconds

        delivery_failures = $replay.delivery_failures

        rows_dropped_by_watermark = `
            $execution.rows_dropped_by_watermark

        mismatch_count = $validation.mismatch_count

        validation_passed = $true
    }

    $summaryPath = Join-Path `
        $directory "${runId}_summary.json"

    $summary | ConvertTo-Json -Depth 8 |
        Set-Content $summaryPath -Encoding utf8

    Write-Host "`nPERFORMANCE EXPERIMENT SUMMARY"

    $summary | ConvertTo-Json -Depth 8

    $experimentPassed = $true

    Write-Host "`nPERFORMANCE EXPERIMENT PASSED"

}
finally {

    if ($containerStarted) {

        if ($experimentPassed) {

            docker rm $containerName | Out-Null

        }
        else {

            docker logs --tail 100 $containerName

            docker stop $containerName | Out-Null

            Write-Host "Container retained for diagnostics."
        }
    }

    Pop-Location
}