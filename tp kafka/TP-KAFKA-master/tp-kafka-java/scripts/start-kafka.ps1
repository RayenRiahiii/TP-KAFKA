param(
    [string]$Bootstrap = "localhost:9092"
)

$ErrorActionPreference = "Stop"

$ProjectRoot = (Resolve-Path (Join-Path $PSScriptRoot "..\..")).Path
$KafkaHome = Join-Path $ProjectRoot ".tools\kafka_2.13-3.9.0"
$KafkaData = Join-Path $ProjectRoot "kafka-data"
$Config = Join-Path $KafkaData "server.properties"
$PidFile = Join-Path $KafkaData "kafka.pid"
$OutLog = Join-Path $KafkaData "broker.out.log"
$ErrLog = Join-Path $KafkaData "broker.err.log"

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

if (-not (Test-Path $Config)) {
    throw "Kafka is not configured. Run scripts\setup-kafka.ps1 first."
}

$KafkaCommandRoot = Get-KafkaCommandRoot $KafkaHome
$StartScript = Join-Path $KafkaCommandRoot "bin\windows\kafka-server-start.bat"
$ApiVersions = Join-Path $KafkaCommandRoot "bin\windows\kafka-broker-api-versions.bat"

$Process = Start-Process `
    -FilePath $StartScript `
    -ArgumentList "`"$Config`"" `
    -WorkingDirectory $KafkaCommandRoot `
    -WindowStyle Hidden `
    -RedirectStandardOutput $OutLog `
    -RedirectStandardError $ErrLog `
    -PassThru

$Process.Id | Set-Content -Encoding ASCII -LiteralPath $PidFile
Write-Host "Kafka broker starting with pid $($Process.Id). Logs: $OutLog / $ErrLog"

for ($i = 0; $i -lt 30; $i++) {
    Start-Sleep -Seconds 2
    try {
        & $ApiVersions --bootstrap-server $Bootstrap *> $null
        Write-Host "Kafka broker is ready on $Bootstrap"
        exit 0
    } catch {
        if ($Process.HasExited) {
            throw "Kafka broker exited early. Check $OutLog and $ErrLog"
        }
    }
}

throw "Kafka did not become ready in time. Check $OutLog and $ErrLog"
