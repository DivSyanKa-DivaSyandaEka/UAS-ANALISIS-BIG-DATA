$ErrorActionPreference = "Stop"

Set-Location (Split-Path -Parent $PSScriptRoot)

Write-Host "========================================"
Write-Host "AMAZON CATEGORY COUNT - MAPREDUCE"
Write-Host "========================================"

$inputPath = "/user/hadoop/raw/amazon-purchases.csv"
$outputPath = "/user/hadoop/output/category_count"

# Verify input dataset
docker compose exec -T namenode hdfs dfs -test -e $inputPath

if ($LASTEXITCODE -ne 0) {
    throw "Input dataset is not available in HDFS."
}

# Prevent overwriting existing results
docker compose exec -T namenode hdfs dfs -test -e $outputPath

if ($LASTEXITCODE -eq 0) {
    Write-Host "MapReduce output directory already exists."
    Write-Host "Existing results are preserved."
    exit 0
}
elseif ($LASTEXITCODE -ne 1) {
    throw "Unable to check output directory."
}

# Run Hadoop Streaming
docker compose exec -T resourcemanager yarn jar /opt/hadoop/share/hadoop/tools/lib/hadoop-streaming-3.4.2.jar `
    -D mapreduce.framework.name=yarn `
    -D mapreduce.job.name=Amazon_Category_Count `
    -D mapreduce.job.reduces=1 `
    -files file:///mapreduce/mapper.py,file:///mapreduce/reducer.py `
    -mapper "python mapper.py" `
    -reducer "python reducer.py" `
    -input $inputPath `
    -output $outputPath

if ($LASTEXITCODE -ne 0) {
    throw "MapReduce execution failed."
}

# Verify successful output
docker compose exec -T namenode hdfs dfs -test -e "$outputPath/_SUCCESS"

if ($LASTEXITCODE -ne 0) {
    throw "MapReduce success marker was not found."
}

docker compose exec -T namenode hdfs dfs -ls -h $outputPath

Write-Host "MAPREDUCE COMPLETED" -ForegroundColor Green
