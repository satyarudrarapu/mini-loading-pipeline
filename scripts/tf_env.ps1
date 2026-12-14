# tf_env.ps1 — load AWS credentials, add Terraform to PATH, and move into
# the terraform/ folder ready to run plan/apply/destroy.
#
# USAGE — from anywhere inside the USGS project:
#
#   . scripts\tf_env.ps1
#
# The leading dot (dot-sourcing) is required so the environment variables and
# the directory change stick in your current terminal.

$AWS     = "C:\Users\savenlaptop-45\AppData\Local\Programs\Amazon\AWSCLIV2\aws.exe"
$TF_BIN  = "C:\Users\savenlaptop-45\AppData\Local\Terraform\bin"
$PROJECT = "C:\Users\savenlaptop-45\OneDrive\Desktop\USGS"

# ── 1. Check AWS session is active ────────────────────────────────────────────
Write-Host "Checking AWS session..." -ForegroundColor Cyan
$test = & $AWS sts get-caller-identity --profile default 2>&1
if ($LASTEXITCODE -ne 0) {
    Write-Host ""
    Write-Host "ERROR: AWS session expired. Run this first, then try again:" -ForegroundColor Red
    Write-Host "  & '$AWS' login" -ForegroundColor Yellow
    Write-Host ""
    return
}

# ── 2. Export credentials into environment variables ─────────────────────────
$creds = (& $AWS configure export-credentials --profile default) | ConvertFrom-Json
$env:AWS_ACCESS_KEY_ID     = $creds.AccessKeyId
$env:AWS_SECRET_ACCESS_KEY = $creds.SecretAccessKey
$env:AWS_SESSION_TOKEN     = $creds.SessionToken
$env:AWS_DEFAULT_REGION    = "ap-southeast-2"

# ── 3. Remove AWS_PROFILE so Terraform uses env vars only ────────────────────
Remove-Item Env:\AWS_PROFILE -ErrorAction SilentlyContinue

# ── 4. Add Terraform to PATH ──────────────────────────────────────────────────
if ($env:PATH -notlike "*Terraform*") {
    $env:PATH = "$TF_BIN;" + $env:PATH
}

# ── 5. Move into the terraform/ folder ───────────────────────────────────────
Set-Location "$PROJECT\terraform"

# ── 6. Confirm everything is ready ───────────────────────────────────────────
$keyPreview = $env:AWS_ACCESS_KEY_ID.Substring(0, 8) + "..."
$tfVer      = terraform version -json | ConvertFrom-Json | Select-Object -ExpandProperty terraform_version

Write-Host ""
Write-Host "  AWS key   : $keyPreview" -ForegroundColor Green
Write-Host "  Region    : $env:AWS_DEFAULT_REGION" -ForegroundColor Green
Write-Host "  Terraform : v$tfVer" -ForegroundColor Green
Write-Host "  Folder    : $(Get-Location)" -ForegroundColor Green
Write-Host ""
Write-Host "Ready. Run:" -ForegroundColor White
Write-Host "  terraform plan" -ForegroundColor Yellow
Write-Host "  terraform apply" -ForegroundColor Yellow
