param(
    [ValidateRange(1, 1200000)]
    [int]$Limit = 50000,

    [ValidateRange(1, 100000)]
    [int]$Rate = 500,

    [ValidateRange(1, 100000)]
    [int]$MaxOffsetsPerTrigger = 5000
)

$ErrorActionPreference = "Stop"

$projectRoot = Split-Path -Parent $PSScriptRoot

Push-Location $projectRoot

function Assert-CommandSuccess {

    if ($LASTEXITCODE -ne 0) {

        throw "External command failed."
    }
}

function Get-KafkaEndOffset {

    param([string]$Topic)

    $raw = docker compose exec -T broker `
        /opt/kafka/bin/kafka-get-offsets.sh `
        --bootstrap-server broker:19092 `
        --topic $Topic `
        --time -1

    Assert-CommandSuccess

    if (@($raw).Count -ne 1) {

        throw "Expected a single Kafka partition."
    }

    return [long](($raw.Trim() -split ":")[-1])
}

try {

    $inputTopic = "raw-tx-stream"
    $outputTopic = "analysis-results"

    $outputDirectory = ".\outputs\phase2\streaming"

    New-Item `
        -ItemType Directory `
        -Path $outputDirectory `
        -Force | Out-Null

    $suffix = [Guid]::NewGuid().ToString("N").Substring(0, 6)

    $runPrefix = "advanced-main-" +
        (Get-Date -Format "yyyyMMdd-HHmmss") +
        "-$suffix"

    Write-Host "`nSTARTING KAFKA"

    docker compose up -d --wait broker

    Assert-CommandSuccess

    docker compose exec -T broker `
        /opt/kafka/bin/kafka-topics.sh `
        --bootstrap-server broker:19092 `
        --create `
        --if-not-exists `
        --topic $outputTopic `
        --partitions 1 `
        --replication-factor 1

    Assert-CommandSuccess

    $inputStart = Get-KafkaEndOffset `
        -Topic $inputTopic

    Write-Host "`n========================================"
    Write-Host "REPLAYING HISTORICAL TRANSACTIONS"
    Write-Host "========================================"

    Write-Host "Input start offset: $inputStart"
    Write-Host "Transaction limit: $Limit"
    Write-Host "Target rate: $Rate"

    docker compose run --rm replayer `
        --bootstrap-servers broker:19092 `
        --dataset /app/data/processed/ethereum_sorted.parquet `
        --topic $inputTopic `
        --rate $Rate `
        --limit $Limit

    Assert-CommandSuccess

    $inputEnd = Get-KafkaEndOffset `
        -Topic $inputTopic

    if (($inputEnd - $inputStart) -ne $Limit) {

        throw "Kafka input record count mismatch."
    }

    Write-Host "`nInput range: $inputStart to $inputEnd"

    $windowResults = @()

    foreach ($windowSeconds in @(10, 30, 60)) {

        Write-Host "`n========================================"

        Write-Host "ANALYZING ${windowSeconds}-SECOND WINDOWS"

        Write-Host "========================================"

        $currentInputEnd = Get-KafkaEndOffset `
            -Topic $inputTopic

        if ($currentInputEnd -ne $inputEnd) {

            throw "Input topic changed during experiment."
        }

        $runId = "$runPrefix-${windowSeconds}s"

        $outputStart = Get-KafkaEndOffset `
            -Topic $outputTopic

        $executionName = "${runId}_execution.json"

        $scopeName = "${runId}_scope.json"

        $validationName = "${runId}_validation.json"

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

            "--start-offset", [string]$inputStart

            "--window-seconds", [string]$windowSeconds

            "--watermark-seconds", "120"

            "--max-offsets-per-trigger", [string]$MaxOffsetsPerTrigger

            "--top-n", "5"

            "--z-threshold", "3.0"

            "--min-samples", "10"

            "--sample-limit", "5"

            "--mode", "available-now"

            "--timeout-seconds", "1800"
        )

        docker compose run --rm spark @sparkArgs `
            --report "/opt/spark/output/$executionName"

        Assert-CommandSuccess

        $outputEnd = Get-KafkaEndOffset `
            -Topic $outputTopic

        $outputCount = $outputEnd - $outputStart

        $execution = Get-Content `
            "$outputDirectory\$executionName" `
            -Raw | ConvertFrom-Json

        if (
            $execution.execution_status -ne "completed" -or
            $execution.input_records -ne $Limit -or
            $execution.output_records -ne $outputCount -or
            $execution.rows_dropped_by_watermark -ne 0 -or
            $outputCount -le 0
        ) {

            throw "Streaming execution validation failed."
        }

        $currentInputEnd = Get-KafkaEndOffset `
            -Topic $inputTopic

        if ($currentInputEnd -ne $inputEnd) {

            throw "Input topic changed during processing."
        }

        $scope = [ordered]@{

            run_id = $runId

            input_topic = $inputTopic

            input_start_offset = $inputStart

            input_end_offset_exclusive = $inputEnd

            output_topic = $outputTopic

            output_start_offset = $outputStart

            output_end_offset_exclusive = $outputEnd

            window_seconds = $windowSeconds
        }

        $scopePath = "$outputDirectory\$scopeName"

        $validationPath = (
            "$outputDirectory\$validationName"
        )

        $scope | ConvertTo-Json -Depth 8 |
            Set-Content $scopePath -Encoding utf8

        Write-Host "`nINDEPENDENT ANALYTICS VALIDATION"

        python -m scripts.verify_advanced_analytics `
            --scope $scopePath `
            --report $validationPath `
            --window-seconds $windowSeconds `
            --watermark-seconds 120 `
            --top-n 5 `
            --z-threshold 3.0 `
            --min-samples 10 `
            --sample-limit 5

        Assert-CommandSuccess

        $validation = Get-Content `
            $validationPath `
            -Raw | ConvertFrom-Json

        if (
            $validation.validation_passed -ne $true -or
            $validation.finalized_transactions -ne `
                $execution.finalized_transactions -or
            $validation.actual_output_records -ne `
                $outputCount
        ) {

            throw "Independent validation failed."
        }

        $windowResults += [pscustomobject][ordered]@{

            window_seconds = $windowSeconds

            run_id = $runId

            input_records = $Limit

            output_records = $outputCount

            unique_result_ids = $validation.unique_result_ids

            total_reference_windows = `
                $validation.total_reference_windows

            pending_windows = $validation.pending_windows

            finalized_transactions = `
                $validation.finalized_transactions

            pending_transactions = `
                $validation.pending_transactions

            duration_seconds = `
                $execution.duration_seconds

            anomaly_counts = `
                $validation.anomaly_counts

            threshold_borderline_observations = `
                $validation.threshold_borderline_observations

            mismatch_count = $validation.mismatch_count

            validation_passed = `
                $validation.validation_passed

            scope_file = $scopeName

            execution_report = $executionName

            validation_report = $validationName
        }
    }

    $totalResults = [long]((
        $windowResults |
            Measure-Object -Property output_records -Sum
    ).Sum)

    $summary = [ordered]@{

        experiment_id = $runPrefix

        input_topic = $inputTopic

        output_topic = $outputTopic

        source_transactions = $Limit

        target_replay_rate = $Rate

        input_start_offset = $inputStart

        input_end_offset_exclusive = $inputEnd

        watermark_seconds = 120

        max_offsets_per_trigger = $MaxOffsetsPerTrigger

        total_output_records = $totalResults

        minimum_output_requirement = 100

        minimum_output_requirement_met = (
            $totalResults -ge 100
        )

        window_results = $windowResults

        validation_passed = (
            $windowResults.Count -eq 3 -and
            $totalResults -ge 100
        )
    }

    $summaryPath = (
        "$outputDirectory\advanced_main_summary.json"
    )

    $summary | ConvertTo-Json -Depth 12 |
        Set-Content $summaryPath -Encoding utf8

    Write-Host "`n========================================"
    Write-Host "MAIN ANALYTICS EXPERIMENT RESULTS"
    Write-Host "========================================"

    $windowResults | Format-Table `
        window_seconds, `
        input_records, `
        output_records, `
        pending_windows, `
        finalized_transactions, `
        mismatch_count, `
        validation_passed `
        -AutoSize

    Write-Host "`nTotal validated results: $totalResults"

    Write-Host "Report saved: $summaryPath"

    if (-not $summary.validation_passed) {

        throw "Minimum output requirement was not met."
    }

    Write-Host "`nMAIN ANALYTICS EXPERIMENT PASSED"

}
finally {

    Pop-Location
}