<#
.SYNOPSIS
    Syncs RexDB Orca Bot workgroup SOUL.md files into ~/.orca/bots/<name>/SOUL.md
    and prints the exact Orca UI / CLI verification steps.

.USAGE
    powershell -ExecutionPolicy Bypass -File .\scripts\setup_orca_workgroup.ps1
#>

$ErrorActionPreference = "Stop"

$RepoRoot = (Resolve-Path (Join-Path $PSScriptRoot "..")).Path
$WorkgroupDir = Join-Path $RepoRoot "docs\workgroup"
$OrcaBotsRoot = Join-Path $HOME ".orca\bots"

$Bots = @(
    @{
        Name    = "pm"
        Agent   = "claude"
        Purpose = "需求澄清、编写可验收规格、按 worktree 统一调度工作组"
        SoulSrc = "SOUL-pm.md"
    },
    @{
        Name    = "dev"
        Agent   = "claude"
        Purpose = "在独立 worktree 实现 Rust 代码与单测，保证 0 warnings 全绿"
        SoulSrc = "SOUL-dev.md"
    },
    @{
        Name    = "tester"
        Agent   = "claude"
        Purpose = "执行全量测试、混沌恢复与去噪基准，在 reports/ 出具带证据报告"
        SoulSrc = "SOUL-tester.md"
    },
    @{
        Name    = "shipper"
        Agent   = "antigravity"
        Purpose = "合并前代码评审、musl/Docker/systemd 交付把关与发布清单"
        SoulSrc = "SOUL-shipper.md"
    }
)

Write-Host "==> Syncing RexDB Orca Bot SOUL files to $OrcaBotsRoot" -ForegroundColor Cyan

$Utf8NoBom = New-Object System.Text.UTF8Encoding($false)

foreach ($bot in $Bots) {
    $srcPath = Join-Path $WorkgroupDir $bot.SoulSrc
    if (-not (Test-Path $srcPath)) {
        throw "Missing SOUL source file: $srcPath"
    }
    $botDir = Join-Path $OrcaBotsRoot $bot.Name
    New-Item -ItemType Directory -Force -Path $botDir | Out-Null
    $dstPath = Join-Path $botDir "SOUL.md"
    $content = [System.IO.File]::ReadAllText($srcPath, $Utf8NoBom)
    [System.IO.File]::WriteAllText($dstPath, $content, $Utf8NoBom)
    Write-Host ("  [OK] {0,-8} -> {1}" -f $bot.Name, $dstPath) -ForegroundColor Green
}

Write-Host ""
Write-Host "==> Orca Bot Registration Summary (UI: Bots -> + 新建 bot)" -ForegroundColor Cyan
foreach ($bot in $Bots) {
    Write-Host ("  Name: {0,-8} | Agent: {1,-11} | Purpose: {2}" -f $bot.Name, $bot.Agent, $bot.Purpose)
}

Write-Host ""
if (Get-Command orca -ErrorAction SilentlyContinue) {
    Write-Host "==> Detected 'orca' CLI at: $((Get-Command orca).Source)" -ForegroundColor Green
    Write-Host "    You can now send a test task via:"
    Write-Host "    orca orchestration send --to bot:pm --subject '工作组就绪确认' --body '请确认已读取最新 SOUL.md 并检查 RexDB 仓库基线。'"
} else {
    Write-Host "==> Note: 'orca' CLI is not in current PATH; complete Bot registration in Orca UI:" -ForegroundColor Yellow
    Write-Host "    1. 在 Orca 左侧 Bots 点击 '+ 新建 bot'，按上表创建 pm / dev / tester / shipper（SOUL.md 已同步至 ~/.orca/bots/<名称>/SOUL.md）"
    Write-Host "    2. 新建一个工作组群聊，拉入这 4 个 Bot，之后在群里向 @pm 下达任务即可。"
}
