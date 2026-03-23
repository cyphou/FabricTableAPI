<#
.SYNOPSIS
    Deploy and run the mount_onelake_gold notebook on Azure Databricks.

.DESCRIPTION
    This script automates the full lifecycle:
      1. Authenticates to Azure (device code flow)
      2. Gets a Databricks access token via Azure AD
      3. Creates a single-node cluster (if needed)
      4. Imports the notebook to the Databricks workspace
      5. Submits a one-time run of the notebook
      6. Polls until the run completes and reports results

.PARAMETER DatabricksWorkspaceUrl
    The Databricks workspace URL (without trailing slash).

.PARAMETER NotebookLocalPath
    Local path to the mount_onelake_gold.py notebook file.

.PARAMETER ClusterName
    Name for the Databricks cluster. Default: "FabricGold-OneLake".

.PARAMETER AutoTerminationMinutes
    Minutes of inactivity before the cluster auto-terminates. Default: 30.

.EXAMPLE
    .\deploy_and_run.ps1
    .\deploy_and_run.ps1 -DatabricksWorkspaceUrl "https://adb-xxxxx.azuredatabricks.net"
#>

param(
    [string]$DatabricksWorkspaceUrl = "https://adb-1195684439975506.6.azuredatabricks.net",
    [string]$NotebookLocalPath = "$PSScriptRoot\mount_onelake_gold.py",
    [string]$ClusterName = "FabricGold-OneLake",
    [int]$AutoTerminationMinutes = 30
)

$ErrorActionPreference = "Stop"

# ──────────────────────────────────────────────────────────────────────────────
# Ensure Azure CLI is in PATH
# ──────────────────────────────────────────────────────────────────────────────
$azPaths = @(
    "C:\Program Files\Microsoft SDKs\Azure\CLI2\wbin",
    "C:\Program Files (x86)\Microsoft SDKs\Azure\CLI2\wbin"
)
foreach ($p in $azPaths) {
    if ((Test-Path $p) -and ($env:Path -notlike "*$p*")) {
        $env:Path += ";$p"
    }
}

if (-not (Get-Command az -ErrorAction SilentlyContinue)) {
    Write-Error "Azure CLI not found. Install it: winget install Microsoft.AzureCLI"
    exit 1
}

# ──────────────────────────────────────────────────────────────────────────────
# STEP 1: Authenticate to Azure
# ──────────────────────────────────────────────────────────────────────────────
Write-Host "`n[1/6] Checking Azure authentication..." -ForegroundColor Cyan

$account = az account show -o json 2>$null | ConvertFrom-Json
if (-not $account) {
    Write-Host "  Not logged in. Starting device code login..." -ForegroundColor Yellow
    az login --use-device-code
    $account = az account show -o json | ConvertFrom-Json
}
Write-Host "  Logged in as: $($account.user.name)" -ForegroundColor Green
Write-Host "  Tenant:       $($account.tenantId)" -ForegroundColor Green
Write-Host "  Subscription: $($account.name)" -ForegroundColor Green

# ──────────────────────────────────────────────────────────────────────────────
# STEP 2: Get Databricks access token
# ──────────────────────────────────────────────────────────────────────────────
Write-Host "`n[2/6] Acquiring Databricks access token..." -ForegroundColor Cyan

$DatabricksResourceId = "2ff814a6-3304-4ab8-85cb-cd0e6f879c1d"
$tokenResponse = az account get-access-token --resource $DatabricksResourceId -o json | ConvertFrom-Json
$token = $tokenResponse.accessToken

if (-not $token) {
    Write-Error "Failed to acquire Databricks access token."
    exit 1
}
Write-Host "  Token acquired (expires: $($tokenResponse.expiresOn))" -ForegroundColor Green

$headers = @{
    Authorization  = "Bearer $token"
    "Content-Type" = "application/json"
}

# ──────────────────────────────────────────────────────────────────────────────
# STEP 3: Get current user & create user folder
# ──────────────────────────────────────────────────────────────────────────────
Write-Host "`n[3/6] Resolving Databricks user identity..." -ForegroundColor Cyan

$me = Invoke-RestMethod -Uri "$DatabricksWorkspaceUrl/api/2.0/preview/scim/v2/Me" `
    -Method Get -Headers $headers
$userName = $me.userName
$notebookRemotePath = "/Users/$userName/mount_onelake_gold"

Write-Host "  User: $userName" -ForegroundColor Green
Write-Host "  Notebook target: $notebookRemotePath" -ForegroundColor Green

# Create user folder if needed
$mkdirBody = @{ path = "/Users/$userName" } | ConvertTo-Json
try {
    Invoke-RestMethod -Uri "$DatabricksWorkspaceUrl/api/2.0/workspace/mkdirs" `
        -Method Post -Headers $headers -Body $mkdirBody | Out-Null
} catch {
    # Folder may already exist — ignore
}

# ──────────────────────────────────────────────────────────────────────────────
# STEP 4: Import the notebook
# ──────────────────────────────────────────────────────────────────────────────
Write-Host "`n[4/6] Importing notebook to Databricks..." -ForegroundColor Cyan

if (-not (Test-Path $NotebookLocalPath)) {
    Write-Error "Notebook file not found: $NotebookLocalPath"
    exit 1
}

$fileBytes = [System.IO.File]::ReadAllBytes($NotebookLocalPath)
$b64Content = [System.Convert]::ToBase64String($fileBytes)

$importBody = @{
    path      = $notebookRemotePath
    language  = "PYTHON"
    overwrite = $true
    content   = $b64Content
    format    = "SOURCE"
} | ConvertTo-Json

$importResult = Invoke-RestMethod -Uri "$DatabricksWorkspaceUrl/api/2.0/workspace/import" `
    -Method Post -Headers $headers -Body $importBody

Write-Host "  Notebook imported (object_id: $($importResult.object_id))" -ForegroundColor Green

# ──────────────────────────────────────────────────────────────────────────────
# STEP 5: Create or reuse cluster
# ──────────────────────────────────────────────────────────────────────────────
Write-Host "`n[5/6] Setting up Databricks cluster..." -ForegroundColor Cyan

# Check for existing cluster with the same name
$clustersResponse = Invoke-RestMethod -Uri "$DatabricksWorkspaceUrl/api/2.0/clusters/list" `
    -Method Get -Headers $headers
$existingCluster = $clustersResponse.clusters | Where-Object { $_.cluster_name -eq $ClusterName }

if ($existingCluster) {
    $clusterId = $existingCluster.cluster_id
    $clusterState = $existingCluster.state
    Write-Host "  Found existing cluster '$ClusterName' ($clusterId) — state: $clusterState" -ForegroundColor Yellow

    if ($clusterState -eq "TERMINATED") {
        Write-Host "  Starting cluster..." -ForegroundColor Yellow
        $startBody = @{ cluster_id = $clusterId } | ConvertTo-Json
        Invoke-RestMethod -Uri "$DatabricksWorkspaceUrl/api/2.0/clusters/start" `
            -Method Post -Headers $headers -Body $startBody | Out-Null
    }
} else {
    Write-Host "  Creating single-node cluster '$ClusterName'..." -ForegroundColor Yellow

    $clusterBody = @{
        cluster_name            = $ClusterName
        spark_version           = "14.3.x-scala2.12"
        node_type_id            = "Standard_DS3_v2"
        num_workers             = 0
        spark_conf              = @{
            "spark.databricks.cluster.profile" = "singleNode"
            "spark.master"                     = "local[*]"
        }
        custom_tags             = @{
            ResourceClass = "SingleNode"
        }
        autotermination_minutes = $AutoTerminationMinutes
        azure_attributes        = @{
            availability = "ON_DEMAND_AZURE"
        }
    } | ConvertTo-Json -Depth 3

    $createResult = Invoke-RestMethod -Uri "$DatabricksWorkspaceUrl/api/2.0/clusters/create" `
        -Method Post -Headers $headers -Body $clusterBody
    $clusterId = $createResult.cluster_id
    Write-Host "  Cluster created: $clusterId" -ForegroundColor Green
}

# Wait for cluster to be RUNNING
Write-Host "  Waiting for cluster to be RUNNING..." -ForegroundColor Yellow
$maxWait = 600  # 10 minutes
$waited = 0
do {
    Start-Sleep -Seconds 15
    $waited += 15
    $clusterStatus = Invoke-RestMethod -Uri "$DatabricksWorkspaceUrl/api/2.0/clusters/get?cluster_id=$clusterId" `
        -Method Get -Headers $headers
    $state = $clusterStatus.state
    Write-Host "    Cluster state: $state ($waited`s elapsed)" -ForegroundColor Gray
} while ($state -notin @("RUNNING", "ERROR", "TERMINATED") -and $waited -lt $maxWait)

if ($state -ne "RUNNING") {
    Write-Error "Cluster did not reach RUNNING state. Current state: $state"
    exit 1
}
Write-Host "  Cluster is RUNNING!" -ForegroundColor Green

# ──────────────────────────────────────────────────────────────────────────────
# STEP 6: Submit notebook run & poll for completion
# ──────────────────────────────────────────────────────────────────────────────
Write-Host "`n[6/6] Submitting notebook run..." -ForegroundColor Cyan

$runBody = @{
    run_name          = "Mount OneLake Gold - $(Get-Date -Format 'yyyy-MM-dd HH:mm')"
    existing_cluster_id = $clusterId
    notebook_task     = @{
        notebook_path = $notebookRemotePath
    }
    timeout_seconds   = 3600
} | ConvertTo-Json -Depth 3

$runResult = Invoke-RestMethod -Uri "$DatabricksWorkspaceUrl/api/2.1/jobs/runs/submit" `
    -Method Post -Headers $headers -Body $runBody
$runId = $runResult.run_id

Write-Host "  Run submitted: run_id=$runId" -ForegroundColor Green
Write-Host "  View in browser: $DatabricksWorkspaceUrl/#job/0/run/$runId" -ForegroundColor Cyan

# Poll until complete
Write-Host "`n  Polling run status..." -ForegroundColor Yellow
$maxRunWait = 3600
$runWaited = 0
do {
    Start-Sleep -Seconds 20
    $runWaited += 20
    $runStatus = Invoke-RestMethod -Uri "$DatabricksWorkspaceUrl/api/2.1/jobs/runs/get?run_id=$runId" `
        -Method Get -Headers $headers
    $lifeCycleState = $runStatus.state.life_cycle_state
    $resultState = $runStatus.state.result_state
    Write-Host "    [$($runWaited)s] life_cycle=$lifeCycleState result=$resultState" -ForegroundColor Gray
} while ($lifeCycleState -notin @("TERMINATED", "SKIPPED", "INTERNAL_ERROR") -and $runWaited -lt $maxRunWait)

# ──────────────────────────────────────────────────────────────────────────────
# Results
# ──────────────────────────────────────────────────────────────────────────────
Write-Host "`n" + ("=" * 60) -ForegroundColor White
if ($resultState -eq "SUCCESS") {
    Write-Host "  NOTEBOOK RUN SUCCEEDED" -ForegroundColor Green
} else {
    Write-Host "  NOTEBOOK RUN RESULT: $resultState" -ForegroundColor Red
    if ($runStatus.state.state_message) {
        Write-Host "  Message: $($runStatus.state.state_message)" -ForegroundColor Red
    }
}

$runPageUrl = "$DatabricksWorkspaceUrl/#job/0/run/$runId"
Write-Host "  Run URL: $runPageUrl" -ForegroundColor Cyan
Write-Host "  Notebook: $notebookRemotePath" -ForegroundColor Cyan
Write-Host "  Cluster:  $ClusterName ($clusterId)" -ForegroundColor Cyan
Write-Host ("=" * 60) -ForegroundColor White
