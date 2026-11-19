# 收盘后日更入口（可挂 Windows 任务计划程序）
# 用法（管理员 PowerShell 可先手动测）:
#   cd D:\nb_workspace\nb_digger\scripts\daily_market_job
#   .\run_daily.ps1

$ErrorActionPreference = "Stop"
$JobDir = Split-Path -Parent $MyInvocation.MyCommand.Path
Set-Location $JobDir

$LogDir = Join-Path $JobDir "logs"
New-Item -ItemType Directory -Force -Path $LogDir | Out-Null
$Stamp = Get-Date -Format "yyyyMMdd_HHmmss"
$LogFile = Join-Path $LogDir "daily_$Stamp.log"

function Write-Log([string]$Msg) {
    $line = "$(Get-Date -Format 'yyyy-MM-dd HH:mm:ss') $Msg"
    Write-Host $line
    Add-Content -Path $LogFile -Value $line -Encoding UTF8
}

Write-Log "==== start daily_after_close ===="

# 优先用仓库 .venv，否则用 py 启动器
$RepoRoot = (Resolve-Path (Join-Path $JobDir "..\..")).Path
$VenvPy = Join-Path $RepoRoot ".venv\Scripts\python.exe"
if (Test-Path $VenvPy) {
    $Python = $VenvPy
} else {
    $Python = "py"
    $PyArgs = @("-3")
}

$Script = Join-Path $JobDir "daily_after_close.py"
$Config = Join-Path $JobDir "config.json"

Write-Log "python=$Python"
Write-Log "script=$Script"

try {
    if ($Python -eq "py") {
        & py -3 $Script --config $Config *>> $LogFile
    } else {
        & $Python $Script --config $Config *>> $LogFile
    }
    $code = $LASTEXITCODE
    Write-Log "exit_code=$code"
    if ($code -ne 0) { exit $code }
} catch {
    Write-Log "ERROR: $_"
    exit 1
}

Write-Log "==== done ===="
Write-Log "log=$LogFile"
Write-Log "reports=.\reports\"
