<#
.SYNOPSIS
    一键构建并导出可供极空间 (ZOS) / 群晖 / 飞牛等 NAS 导入的 Docker 镜像 .tar 包。

.DESCRIPTION
    默认构建 x86_64 架构 (linux/amd64，适用于极空间 Z4Pro / Z423 / Z4S / T2S / P8 等)；
    若你的极空间为 ARM 架构 (如 Z2Pro / Z2S / Q2C 等)，请传入 -Arch arm64。
    内置 --provenance=false --sbom=false，避免新版 BuildKit 生成多清单签名导致极空间导入后显示 <none> 或报错。

.EXAMPLE
    # 默认导出 amd64 镜像包
    .\export_image.ps1

.EXAMPLE
    # 导出 arm64 镜像包（适用于极空间 Z2Pro / Z2S 等 ARM 机型）
    .\export_image.ps1 -Arch arm64
#>

param(
    [ValidateSet("amd64", "arm64")]
    [string]$Arch = "amd64",

    [string]$ImageName = "novel-dedup",
    # 留空则自动从 app.py 中提取实际 APP_VERSION（例如 1.3.0 -> 生成 novel-dedup-v1.3.0-amd64.tar）
    [string]$Version = "",

    # 默认输出到当前 Docker 工作目录 (novel-dedup\novel-dedup-v<版本号>-<架构>.tar)
    [string]$OutputPath = ""
)

$ErrorActionPreference = "Stop"
$WorkDir = Split-Path -Parent $MyInvocation.MyCommand.Definition
Set-Location $WorkDir

# 自动从 app.py 解析当前真实版本号 APP_VERSION
if ([string]::IsNullOrWhiteSpace($Version)) {
    $AppPyPath = Join-Path $WorkDir "app.py"
    if (Test-Path $AppPyPath) {
        $AppContent = Get-Content -Path $AppPyPath -Raw -Encoding UTF8
        if ($AppContent -match 'APP_VERSION\s*=\s*os\.environ\.get\(\s*"APP_VERSION"\s*,\s*"([^"]+)"') {
            $Version = $Matches[1].Trim()
        } elseif ($AppContent -match 'APP_VERSION\s*=\s*"([^"]+)"') {
            $Version = $Matches[1].Trim()
        }
    }
    if ([string]::IsNullOrWhiteSpace($Version)) {
        $Version = "latest"
    }
}

$CleanVer = $Version -replace '^[vV]', ''
$VersionTag = if ($CleanVer -eq "latest") { "latest" } else { "v$CleanVer" }

if ([string]::IsNullOrWhiteSpace($OutputPath)) {
    $OutputPath = Join-Path $WorkDir ("{0}-{1}-{2}.tar" -f $ImageName, $VersionTag, $Arch)
}

$FullTag = "{0}:latest" -f $ImageName
$VersionedFullTag = "{0}:{1}" -f $ImageName, $VersionTag
$Platform = "linux/{0}" -f $Arch

Write-Host "============================================================" -ForegroundColor Cyan
Write-Host " 极空间 (ZOS) Docker 镜像一键打包工具" -ForegroundColor Cyan
Write-Host " 工作目录 : $WorkDir"
Write-Host " 应用版本 : $VersionTag"
Write-Host " 目标架构 : $Platform"
Write-Host " 镜像标签 : $VersionedFullTag (同步标记 $FullTag)"
Write-Host " 导出路径 : $OutputPath"
Write-Host "============================================================" -ForegroundColor Cyan

# 1. 检查必要项目文件
$RequiredFiles = @("Dockerfile", "app.py", "requirements.txt")
foreach ($file in $RequiredFiles) {
    $path = Join-Path $WorkDir $file
    if (-not (Test-Path $path)) {
        Write-Host "[错误] 缺少关键构建文件: $path" -ForegroundColor Red
        exit 1
    }
}
Write-Host "[1/4] 项目文件完整性检查通过 (Dockerfile, app.py, requirements.txt)。" -ForegroundColor Green

# 2. 检查 Docker 服务状态
if (-not (Get-Command docker -ErrorAction SilentlyContinue)) {
    Write-Host "[错误] 未检测到 docker 命令，请先安装 Docker Desktop。" -ForegroundColor Red
    exit 1
}

cmd /c "docker info >nul 2>nul"
if ($LASTEXITCODE -ne 0) {
    Write-Host "[提示] 本机 Docker Desktop 引擎尚未启动！" -ForegroundColor Yellow
    $DesktopExe = "C:\Program Files\Docker\Docker\Docker Desktop.exe"
    if (Test-Path $DesktopExe) {
        Write-Host "请先启动 Docker Desktop（路径: $DesktopExe），等待左下角引擎图标变绿后重新运行本脚本。" -ForegroundColor Yellow
    } else {
        Write-Host "请先启动 Docker 服务后再重试。" -ForegroundColor Yellow
    }
    exit 1
}
Write-Host "[2/4] Docker 引擎连接正常。" -ForegroundColor Green

# Windows PowerShell 5.1 下原生命令向 stderr 输出构建进度时避免误触发终止异常，统一通过 $LASTEXITCODE 判断成败
$ErrorActionPreference = "Continue"

# 3. 确保目标架构基础镜像已就绪（优先复用本地同架构缓存；若缺失或架构不同则拉取，国内直连超时自动回退 DaoCloud 镜像源）
$BaseImage = "python:3.11-slim"
$MirrorBaseImage = "docker.m.daocloud.io/library/python:3.11-slim"
$CachedArch = ""
cmd /c "docker image inspect $BaseImage >nul 2>nul"
if ($LASTEXITCODE -eq 0) {
    $CachedArch = (docker image inspect $BaseImage --format "{{.Os}}/{{.Architecture}}").Trim()
}

$BuildBaseArg = $BaseImage
cmd /c "docker image inspect $MirrorBaseImage >nul 2>nul"
if ($LASTEXITCODE -eq 0) {
    $CachedArch = (docker image inspect $MirrorBaseImage --format "{{.Os}}/{{.Architecture}}").Trim()
    if ($CachedArch -eq $Platform) {
        $BuildBaseArg = $MirrorBaseImage
    }
}

if ($CachedArch -ne $Platform) {
    Write-Host "[准备] 本地未缓存 $Platform 架构的 $BaseImage，正在通过国内加速源拉取..." -ForegroundColor Cyan
    docker pull --platform $Platform $MirrorBaseImage
    if ($LASTEXITCODE -eq 0) {
        docker tag $MirrorBaseImage $BaseImage
        $BuildBaseArg = $MirrorBaseImage
    } else {
        Write-Host "[回退] 加速源拉取失败，尝试官方源拉取 $BaseImage ..." -ForegroundColor Yellow
        docker pull --platform $Platform $BaseImage
        if ($LASTEXITCODE -ne 0) {
            Write-Host "[错误] 基础镜像拉取失败，请检查网络连接或代理配置。" -ForegroundColor Red
            exit 1
        }
    }
}

# 4. 构建目标架构镜像（使用 --pull=false 直接复用本地基础镜像，禁用 provenance/sbom 附加清单确保极空间 ZOS 完美识别镜像名与标签）
# 禁用 BuildKit 默认的 provenance/sbom 附加清单，确保极空间 ZOS 导入后完美识别镜像名与标签
$env:BUILDX_NO_DEFAULT_ATTESTATIONS = "1"
Write-Host "[3/4] 正在构建镜像 ($Platform)..." -ForegroundColor Cyan
cmd /c "docker image rm -f $FullTag >nul 2>nul"
docker buildx build `
    --platform $Platform `
    --pull=false `
    --build-arg "BASE_IMAGE=$BuildBaseArg" `
    --provenance=false `
    --sbom=false `
    --load `
    -t $FullTag `
    .

if ($LASTEXITCODE -ne 0) {
    Write-Host "[回退] buildx 构建失败，尝试使用传统 docker build..." -ForegroundColor Yellow
    docker build --platform $Platform --build-arg "BASE_IMAGE=$BuildBaseArg" -t $FullTag .
    if ($LASTEXITCODE -ne 0) {
        Write-Host "[错误] Docker 镜像构建失败，请检查网络或 Docker Desktop 状态。" -ForegroundColor Red
        exit 1
    }
}

# 4. 同步打上语义版本号标签并导出带版本号的 .tar 包
$SaveTags = @($FullTag)
if ($VersionedFullTag -ne $FullTag) {
    docker tag $FullTag $VersionedFullTag
    $SaveTags = @($VersionedFullTag, $FullTag)
}

Write-Host "[4/4] 正在导出镜像到 $OutputPath ..." -ForegroundColor Cyan
if (Test-Path $OutputPath) {
    Remove-Item -Path $OutputPath -Force
}

docker save -o $OutputPath @SaveTags
if ($LASTEXITCODE -ne 0 -or -not (Test-Path $OutputPath)) {
    Write-Host "[错误] docker save 导出失败！" -ForegroundColor Red
    exit 1
}

$TarItem = Get-Item $OutputPath
if ($TarItem.Length -le 0) {
    Write-Host "[错误] 导出的 .tar 文件为空！" -ForegroundColor Red
    exit 1
}

$SizeMB = [Math]::Round($TarItem.Length / 1MB, 2)
Write-Host "============================================================" -ForegroundColor Green
Write-Host " 导出成功！可直接上传至极空间【Docker -> 镜像 -> 本地镜像导入】" -ForegroundColor Green
Write-Host " 文件路径 : $($TarItem.FullName)"
Write-Host " 文件大小 : $SizeMB MB ($($TarItem.Length) bytes)"
Write-Host "============================================================" -ForegroundColor Green
