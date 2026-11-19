# 本机 Redis（Windows 11）

已通过 winget 安装：**Redis for Windows (MSYS2) 8.10.3**  
路径：`%LOCALAPPDATA%\Programs\Redis for Windows\`

## 启动

```powershell
# 方式一
.\scripts\redis\start-redis.ps1

# 方式二
& "$env:LOCALAPPDATA\Programs\Redis for Windows\redis-server.exe"
```

默认：`127.0.0.1:6379`，无密码。

## 验证

```powershell
& "$env:LOCALAPPDATA\Programs\Redis for Windows\redis-cli.exe" ping
# 应返回 PONG
```

## 停止

在运行 redis-server 的窗口 Ctrl+C，或任务管理器结束 `redis-server.exe`。
