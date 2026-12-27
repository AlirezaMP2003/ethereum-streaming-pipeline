$ErrorActionPreference = "Stop"

$runId = "watermark-" + (Get-Date -Format "yyyyMMdd-HHmmss")
$inputTopic = "$runId-input"
$outputTopic = "$runId-results"

function Assert-DockerSuccess {
    if ($LASTEXITCODE -ne 0) {
        throw "Docker command failed."
    }
}

function Get-EndOffset {
    param([string]$Topic)

    $raw = docker compose exec -T broker `
        /opt/kafka/bin/kafka-get-offsets.sh `
        --bootstrap-server broker:19092 `
        --topic $Topic `
        --time -1

    Assert-DockerSuccess

    return [long](($raw.Trim() -split ":")[-1])
}

function New-TestMessage {
    param(
        [int]$Id,
        [string]$EventTime,
        [string]$Value
    )

    $hash = "0x" + $Id.ToString("x64")

    $record = [ordered]@{
        hash = $hash
        block_number = 12345000 + $Id
        block_timestamp = $EventTime
        from_address = "0x" + ("1" * 40)
        to_address = "0x" + ("2" * 40)
        value = $Value
        gas = 21000
        gas_price = 1000000000
        ingestion_time = [DateTimeOffset]::UtcNow.ToString("o")
    }

    $json = $record | ConvertTo-Json -Compress

    return "$hash|$json"
}

function Send-TestMessages {
    param([string[]]$Messages)

    $Messages | docker compose exec -T broker `
        /opt/kafka/bin/kafka-console-producer.sh `
        --bootstrap-server broker:19092 `
        --topic $inputTopic `
        --property "parse.key=true" `
        --property "key.separator=|"

    Assert-DockerSuccess
}

function Start-SparkRun {
    param([string]$ReportName)

    docker compose run --rm spark `
        --master "local[4]" `
        --driver-memory 2g `
        --conf "spark.sql.session.timeZone=UTC" `
        --conf "spark.sql.shuffle.partitions=8" `
        --conf "spark.sql.streaming.noDataMicroBatches.enabled=true" `
        --conf "spark.jars.ivy=/tmp/spark-ivy" `
        --packages "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.10" `
        --repositories "https://repo.maven.apache.org/maven2" `
        /opt/spark/jobs/streaming_analytics.py `
        --topic $inputTopic `
        --output-topic $outputTopic `
        --run-id $runId `
        --start-offset 0 `
        --window-seconds 10 `
        --watermark-seconds 120 `
        --max-offsets-per-trigger 2000 `
        --mode available-now `
        --report "/opt/spark/output/$ReportName"

    Assert-DockerSuccess
}

function Test-Window {
    param(
        $Messages,
        [string]$Start,
        [int]$Count,
        [string]$Total
    )

    $matching = @(
        $Messages | Where-Object {
            ([datetimeoffset]$_.window_start).UtcDateTime.ToString(
                "yyyy-MM-ddTHH:mm:ss'Z'"
            ) -eq $Start
        }
    )

    return (
        $matching.Count -eq 1 -and
        $matching[0].tx_count -eq $Count -and
        [string]$matching[0].total_value -eq $Total
    )
}

Write-Host "`nCREATING ISOLATED TEST TOPICS"

foreach ($topic in @($inputTopic, $outputTopic)) {

    docker compose exec -T broker `
        /opt/kafka/bin/kafka-topics.sh `
        --bootstrap-server broker:19092 `
        --create `
        --topic $topic `
        --partitions 1 `
        --replication-factor 1

    Assert-DockerSuccess
}

Write-Host "`nSTAGE A: INITIAL EVENTS"

$stageA = @(
    (New-TestMessage 1 "2021-05-01T00:00:02" "10")
    (New-TestMessage 2 "2021-05-01T00:02:03" "30")
    (New-TestMessage 3 "2021-05-01T00:03:00" "20")
)

Send-TestMessages -Messages $stageA

$reportA = "${runId}_stage_a.json"

Start-SparkRun -ReportName $reportA

$afterA = Get-EndOffset -Topic $outputTopic

Write-Host "`nSTAGE B: LATE EVENTS"

$stageB = @(
    (New-TestMessage 4 "2021-05-01T00:02:06" "40")
    (New-TestMessage 5 "2021-05-01T00:00:04" "999")
    (New-TestMessage 6 "2021-05-01T00:05:20" "50")
)

Send-TestMessages -Messages $stageB

$reportB = "${runId}_stage_b.json"

Start-SparkRun -ReportName $reportB

$afterB = Get-EndOffset -Topic $outputTopic

if ($afterB -ne 3) {
    throw "Expected 3 finalized output messages, received $afterB."
}

Write-Host "`nREADING FINALIZED WINDOWS"

$rawMessages = docker compose exec -T broker `
    /opt/kafka/bin/kafka-console-consumer.sh `
    --bootstrap-server broker:19092 `
    --topic $outputTopic `
    --partition 0 `
    --offset 0 `
    --max-messages 3 `
    --timeout-ms 30000

Assert-DockerSuccess

$messages = @(
    $rawMessages |
        Where-Object { $_ -match '^\s*\{' } |
        ForEach-Object { $_ | ConvertFrom-Json }
)

$a = Get-Content `
    ".\outputs\phase2\streaming\$reportA" `
    -Raw | ConvertFrom-Json

$b = Get-Content `
    ".\outputs\phase2\streaming\$reportB" `
    -Raw | ConvertFrom-Json

$checks = [ordered]@{
    first_input_count_valid = ($a.input_records -eq 3)

    second_input_count_valid = ($b.input_records -eq 3)

    first_output_count_valid = ($afterA -eq 1)

    final_output_count_valid = ($afterB -eq 3)

    same_query_id = ($a.query_id -eq $b.query_id)

    first_stage_dropped_zero = (
        $a.rows_dropped_by_watermark -eq 0
    )

    second_stage_dropped_one = (
        $b.rows_dropped_by_watermark -eq 1
    )

    closed_window_unchanged = (
        Test-Window $messages "2021-05-01T00:00:00Z" 1 "10"
    )

    allowed_late_event_included = (
        Test-Window $messages "2021-05-01T00:02:00Z" 2 "70"
    )

    third_window_valid = (
        Test-Window $messages "2021-05-01T00:03:00Z" 1 "20"
    )

    unique_result_ids = (
        @($messages.result_id | Sort-Object -Unique).Count -eq 3
    )

    run_ids_valid = (
        @(
            $messages | Where-Object {
                $_.run_id -ne $runId -or
                $_.analysis_type -ne "window_summary"
            }
        ).Count -eq 0
    )
}

$passed = $checks.Values -notcontains $false

$report = [ordered]@{
    run_id = $runId
    input_topic = $inputTopic
    output_topic = $outputTopic
    window_seconds = 10
    watermark_seconds = 120
    total_input_records = (
        $a.input_records + $b.input_records
    )
    finalized_windows = $afterB
    rows_dropped_by_watermark = (
        $a.rows_dropped_by_watermark +
        $b.rows_dropped_by_watermark
    )
    checks = $checks
    windows = $messages
    validation_passed = $passed
}

$reportPath = ".\outputs\phase2\streaming\${runId}_validation.json"

$jsonReport = $report | ConvertTo-Json -Depth 10

$jsonReport | Set-Content $reportPath -Encoding utf8

Write-Host "`n========================================"
Write-Host "WATERMARK VALIDATION RESULTS"
Write-Host "========================================"

Write-Output $jsonReport

Write-Host "`nReport saved: $reportPath"

if (-not $passed) {
    throw "Watermark validation failed."
}

Write-Host "`nALL WATERMARK VALIDATION CHECKS PASSED"