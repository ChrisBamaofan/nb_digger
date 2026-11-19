# 启动本机 Redis（winget: taizod1024.redis-windows-fork）
$RedisDir = Join-Path $env:LOCALAPPDATA "Programs\Redis for Windows"
$Server = Join-Path $RedisDir "redis-server.exe"
$Cli = Join-Path $RedisDir "redis-cli.exe"

if (-not (Test-Path $Server)) {
    Write-Error "未找到 redis-server.exe: $Server`n请先: winget install taizod1024.redis-windows-fork"
    exit 1
}

# 已在监听则跳过
try {
    $pong = & $Cli ping 2>$null
    if ($pong -eq "PONG") {
        Write-Host "Redis 已在运行 (127.0.0.1:6379)"
        exit 0
    }
} catch {}

Start-Process -FilePath $Server -WorkingDirectory $RedisDir -WindowStyle Minimized
Start-Sleep -Seconds 2
$pong = & $Cli ping
if ($pong -eq "PONG") {
    Write-Host "Redis 已启动: 127.0.0.1:6379  ($pong)"
} else {
    Write-Error "启动失败，请手动运行: $Server"
    exit 1
}
