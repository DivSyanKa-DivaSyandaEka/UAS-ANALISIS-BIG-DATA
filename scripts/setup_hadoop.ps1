$ErrorActionPreference = "Stop"

Set-Location (Split-Path -Parent $PSScriptRoot)

function Invoke-Docker {
    docker @args
    if ($LASTEXITCODE -ne 0) {
        throw "Docker command failed: $args"
    }
}

Write-Host "========================================"
Write-Host "HADOOP CLUSTER SETUP"
Write-Host "========================================"

# Validate Docker and Compose configuration
Invoke-Docker info --format '{{.ServerVersion}}'
Invoke-Docker compose config --quiet

# Check Hadoop image
docker image inspect apache/hadoop:3.4.2 2>$null | Out-Null

if ($LASTEXITCODE -ne 0) {
    Invoke-Docker pull apache/hadoop:3.4.2
}

# Stop HDFS services before initialization
Invoke-Docker compose stop namenode datanode

# Prepare NameNode volume permissions
Invoke-Docker compose run --rm --no-deps --user root --entrypoint /bin/bash namenode -c "chown -R hadoop:users /tmp/hadoop-hadoop/dfs/name && chmod 700 /tmp/hadoop-hadoop/dfs/name"

# Prepare DataNode volume permissions
Invoke-Docker compose run --rm --no-deps --user root --entrypoint /bin/bash datanode -c "chown -R hadoop:users /tmp/hadoop-hadoop/dfs/data && chmod 700 /tmp/hadoop-hadoop/dfs/data"


# Check storage state
$nnState = Invoke-Docker compose run -T --rm --no-deps --entrypoint /bin/bash namenode -c 'if test -f /tmp/hadoop-hadoop/dfs/name/current/VERSION; then echo INITIALIZED; elif ls -A /tmp/hadoop-hadoop/dfs/name | grep -q .; then echo UNKNOWN; else echo EMPTY; fi'

$dnState = Invoke-Docker compose run -T --rm --no-deps --entrypoint /bin/bash datanode -c 'if ls -A /tmp/hadoop-hadoop/dfs/data | grep -q .; then echo NOT_EMPTY; else echo EMPTY; fi'

if ($nnState -contains "INITIALIZED") {
    Write-Host "NameNode already initialized. Skipping format."
}
elseif (($nnState -contains "EMPTY") -and ($dnState -contains "EMPTY")) {
    Write-Host "Initializing new HDFS storage..."
    Invoke-Docker compose run --rm --no-deps namenode hdfs namenode -format -nonInteractive
}
else {
    throw "Unexpected HDFS storage state. Automatic formatting aborted."
}

# Start NameNode
Invoke-Docker compose up -d --pull never namenode


# Wait for NameNode
Write-Host "Waiting for NameNode..."

$ready = $false

for ($i = 1; $i -le 30; $i++) {

    $previousPreference = $ErrorActionPreference

    try {
        $ErrorActionPreference = "Continue"

        docker compose exec -T namenode hdfs dfs -ls / 2>$null | Out-Null

        $exitCode = $LASTEXITCODE
    }
    finally {
        $ErrorActionPreference = $previousPreference
    }

    if ($exitCode -eq 0) {
        $ready = $true
        Write-Host "NameNode is ready." -ForegroundColor Green
        break
    }

    Write-Host "Waiting for NameNode ($i/30)..."
    Start-Sleep -Seconds 3
}

if (-not $ready) {
    throw "NameNode failed to become ready."
}

# Start remaining Hadoop services
Invoke-Docker compose up -d --pull never datanode resourcemanager nodemanager

# Wait for DataNode registration
Write-Host "Waiting for DataNode registration..."

$ready = $false

for ($i = 1; $i -le 30; $i++) {

    $previousPreference = $ErrorActionPreference

    try {
        $ErrorActionPreference = "Continue"

        $report = docker compose exec -T namenode hdfs dfsadmin -report 2>$null

        $exitCode = $LASTEXITCODE
    }
    finally {
        $ErrorActionPreference = $previousPreference
    }

    if (($exitCode -eq 0) -and ($report -match 'Live datanodes \([1-9][0-9]*\)')) {
        $ready = $true
        Write-Host "DataNode is ready." -ForegroundColor Green
        break
    }

    Write-Host "Waiting for DataNode ($i/30)..."
    Start-Sleep -Seconds 3
}

if (-not $ready) {
    throw "No live DataNode detected."
}

# Wait for HDFS safe mode to finish
Invoke-Docker compose exec -T namenode hdfs dfsadmin -safemode wait

# Final verification
Invoke-Docker compose ps
Invoke-Docker compose exec -T namenode hdfs dfsadmin -report

Write-Host "HADOOP SETUP COMPLETED" -ForegroundColor Green
