# tf_env.ps1 — load AWS credentials and set Terraform PATH for the current terminal.
# Run this once per terminal session before any terraform command:
#
#   . scripts\tf_env.ps1
#
# The leading dot (.) is called "dot-sourcing" — it runs the script in the
# CURRENT shell so the environment variables stick in your terminal.
# Without the dot the variables would only exist inside the script process and
# disappear immediately.

$AWS  = "C:\Users\savenlaptop-45\AppData\Local\Programs\Amazon\AWSCLIV2\aws.exe"
$TF   = "C:\Users\savenlaptop-45\AppData\Local\Terraform\bin"

# ── 1. Check AWS session is active ────────────────────────────────────────────
Write-Host "Loading AWS credentials..." -ForegroundColor Cyan
$test = & $AWS sts get-caller-identity --profile default 2>&1
if ($LASTEXITCODE -ne 0) {
    Write-Host ""
    Write-Host "ERROR: AWS session expired. Run this first:" -ForegroundColor Red
    Write-Host "  & '$AWS' login" -ForegroundColor Yellow
    Write-Host ""
    return   # stop here — don't set broken credentials
}

# ── 2. Export short-lived STS token into env vars ─────────────────────────────
$creds = (& $AWS configure export-credentials --profile default) | ConvertFrom-Json
$env:AWS_ACCESS_KEY_ID     = $creds.AccessKeyId
$env:AWS_SECRET_ACCESS_KEY = $creds.SecretAccessKey
$env:AWS_SESSION_TOKEN     = $creds.SessionToken
$env:AWS_DEFAULT_REGION    = "ap-southeast-2"

# ── 3. Remove profile hint so Terraform uses env vars only ────────────────────
Remove-Item Env:\AWS_PROFILE -ErrorAction SilentlyContinue

# ── 4. Add Terraform to PATH if not already there ─────────────────────────────
if ($env:PATH -notlike "*Terraform*") {
    $env:PATH = "$TF;" + $env:PATH
}

# ── 5. Confirm ────────────────────────────────────────────────────────────────
$keyPreview = $env:AWS_ACCESS_KEY_ID.Substring(0, 8) + "..."
Write-Host "AWS credentials loaded.  Key: $keyPreview  Region: $env:AWS_DEFAULT_REGION" -ForegroundColor Green
Write-Host "Terraform PATH added.    Version: $(terraform version -json | ConvertFrom-Json | Select-Object -ExpandProperty terraform_version)" -ForegroundColor Green
Write-Host ""
Write-Host "Ready. You can now run:" -ForegroundColor White
Write-Host "  terraform plan" -ForegroundColor Yellow
Write-Host "  terraform apply" -ForegroundColor Yellow
