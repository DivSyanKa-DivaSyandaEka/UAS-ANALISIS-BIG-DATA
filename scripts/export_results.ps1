$ErrorActionPreference = "Stop"

Set-Location (Split-Path -Parent $PSScriptRoot)

Write-Host "========================================"
Write-Host "EXPORT MAPREDUCE RESULTS"
Write-Host "========================================"

$resultDir = ".\mapreduce\results"
$resultFile = "$resultDir\category_count.tsv"

$hdfsOutput = "/user/hadoop/output/category_count"

# Verify successful MapReduce job
docker compose exec -T namenode hdfs dfs -test -e "$hdfsOutput/_SUCCESS"

if ($LASTEXITCODE -ne 0) {
    throw "Successful MapReduce output not found."
}

# Read MapReduce result
$records = docker compose exec -T namenode hdfs dfs -cat "$hdfsOutput/part-00000"

if ($LASTEXITCODE -ne 0) {
    throw "Unable to read MapReduce results."
}

# Validate result
$summary = $records | ForEach-Object {
    [long](($_ -split "`t")[-1])
} | Measure-Object -Sum

Write-Host "Category groups : $($summary.Count)"
Write-Host "Total records   : $($summary.Sum)"

if ($summary.Sum -ne 1850717) {
    throw "Record count validation failed."
}

# Save validated output
New-Item -ItemType Directory -Force $resultDir | Out-Null

$records | Set-Content -Encoding utf8 $resultFile

# Generate Top 10 categories
if (Get-Command py -ErrorAction SilentlyContinue) {
    py .\mapreduce\summarize_results.py
}
else {
    python .\mapreduce\summarize_results.py
}

if ($LASTEXITCODE -ne 0) {
    throw "Category summary generation failed."
}

Write-Host "EXPORT AND VALIDATION COMPLETED" -ForegroundColor Green
