$ErrorActionPreference = "Stop"

Set-Location (Split-Path -Parent $PSScriptRoot)

function Invoke-Docker {
    docker @args
    if ($LASTEXITCODE -ne 0) {
        throw "Docker command failed: $args"
    }
}

Write-Host "========================================"
Write-Host "DATA INGESTION TO HDFS"
Write-Host "========================================"

$files = @(
    "amazon-purchases.csv",
    "survey.csv"
)

$hdfsPath = "/user/hadoop/raw"

# Validate local datasets
foreach ($file in $files) {
    if (-not (Test-Path ".\data\$file")) {
        throw "Dataset not found: data/$file"
    }
}

# Create HDFS directory
Invoke-Docker compose exec -T namenode hdfs dfs -mkdir -p $hdfsPath

# Upload datasets
foreach ($file in $files) {

    docker compose exec -T namenode hdfs dfs -test -e "$hdfsPath/$file"

    if ($LASTEXITCODE -eq 0) {
        Write-Host "File already exists: $file. Skipping upload."
    }
    elseif ($LASTEXITCODE -eq 1) {
        Invoke-Docker compose exec -T namenode hdfs dfs -put "/data/$file" "$hdfsPath/"
    }
    else {
        throw "Unable to check HDFS file: $file"
    }

    # Verify file size
    $localSize = (Get-Item ".\data\$file").Length
    $remoteSize = Invoke-Docker compose exec -T namenode hdfs dfs -stat '%b' "$hdfsPath/$file"

    if ($localSize -ne [long]$remoteSize) {
        throw "File size mismatch: $file"
    }

    Write-Host "Verified: $file" -ForegroundColor Green
}

# Verify HDFS files
Invoke-Docker compose exec -T namenode hdfs dfs -ls -h $hdfsPath
Invoke-Docker compose exec -T namenode hdfs fsck $hdfsPath

Write-Host "DATA INGESTION COMPLETED" -ForegroundColor Green