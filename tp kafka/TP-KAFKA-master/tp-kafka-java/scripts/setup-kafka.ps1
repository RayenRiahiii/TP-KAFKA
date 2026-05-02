param(
    [string]$KafkaVersion = "3.9.0",
    [string]$ScalaVersion = "2.13"
)

$ErrorActionPreference = "Stop"

$ProjectRoot = (Resolve-Path (Join-Path $PSScriptRoot "..\..")).Path
$ToolsDir = Join-Path $ProjectRoot ".tools"
$KafkaFolder = "kafka_$ScalaVersion-$KafkaVersion"
$KafkaHome = Join-Path $ToolsDir $KafkaFolder
$Archive = Join-Path $ToolsDir "$KafkaFolder.tgz"
$KafkaData = Join-Path $ProjectRoot "kafka-data"
$LogDirs = Join-Path $KafkaData "logs"
$Config = Join-Path $KafkaData "server.properties"
$ClusterIdFile = Join-Path $KafkaData "cluster-id.txt"

function Get-KafkaCommandRoot {
    param([string]$KafkaHomePath)

    $ResolvedKafkaHome = (Resolve-Path $KafkaHomePath).Path
    $DriveLetter = "K"
    $DriveSpec = "$DriveLetter`:"
    $Existing = (& subst) | Where-Object { $_.StartsWith("$DriveLetter`:\:") } | Select-Object -First 1

    if ($Existing) {
        if ($Existing -notlike "*=> $ResolvedKafkaHome") {
            throw "$DriveSpec is already mapped to another path. Remove it with: subst $DriveSpec /D"
        }
    } else {
        subst $DriveSpec $ResolvedKafkaHome
    }

    return "$DriveLetter`:\"
}

New-Item -ItemType Directory -Force -Path $ToolsDir, $KafkaData, $LogDirs | Out-Null

if (-not (Test-Path $KafkaHome)) {
    if (-not (Test-Path $Archive)) {
        $Url = "https://archive.apache.org/dist/kafka/$KafkaVersion/$KafkaFolder.tgz"
        Write-Host "Downloading $Url"
        Invoke-WebRequest -Uri $Url -OutFile $Archive
    }

    Write-Host "Extracting $Archive"
    tar -xzf $Archive -C $ToolsDir
}

$LogDirsKafkaPath = $LogDirs.Replace("\", "/")
@"
process.roles=broker,controller
node.id=1
controller.quorum.voters=1@localhost:9093
listeners=PLAINTEXT://:9092,CONTROLLER://:9093
inter.broker.listener.name=PLAINTEXT
advertised.listeners=PLAINTEXT://localhost:9092
controller.listener.names=CONTROLLER
listener.security.protocol.map=CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT
num.network.threads=3
num.io.threads=8
socket.send.buffer.bytes=102400
socket.receive.buffer.bytes=102400
socket.request.max.bytes=104857600
log.dirs=$LogDirsKafkaPath
num.partitions=1
num.recovery.threads.per.data.dir=1
offsets.topic.replication.factor=1
transaction.state.log.replication.factor=1
transaction.state.log.min.isr=1
log.retention.hours=168
log.segment.bytes=1073741824
log.retention.check.interval.ms=300000
auto.create.topics.enable=true
"@ | Set-Content -Encoding ASCII -LiteralPath $Config

$MetaProperties = Join-Path $LogDirs "meta.properties"
if (-not (Test-Path $MetaProperties)) {
    $KafkaCommandRoot = Get-KafkaCommandRoot $KafkaHome
    $Storage = Join-Path $KafkaCommandRoot "bin\windows\kafka-storage.bat"
    $ClusterId = (& $Storage random-uuid).Trim()
    $ClusterId | Set-Content -Encoding ASCII -LiteralPath $ClusterIdFile
    & $Storage format --config $Config --cluster-id $ClusterId
    Write-Host "Formatted Kafka storage with cluster id: $ClusterId"
} else {
    $ClusterId = Get-Content -Raw -LiteralPath $ClusterIdFile -ErrorAction SilentlyContinue
    Write-Host "Kafka storage already formatted. Cluster id: $ClusterId"
}

Write-Host "Kafka home: $KafkaHome"
Write-Host "Config: $Config"
Write-Host "Data: $KafkaData"
