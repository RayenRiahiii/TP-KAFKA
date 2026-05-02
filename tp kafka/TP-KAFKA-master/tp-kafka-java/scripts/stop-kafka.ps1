param()

$ErrorActionPreference = "Stop"

$ProjectRoot = (Resolve-Path (Join-Path $PSScriptRoot "..\..")).Path
$KafkaHome = Join-Path $ProjectRoot ".tools\kafka_2.13-3.9.0"
$PidFile = Join-Path $ProjectRoot "kafka-data\kafka.pid"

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

$KafkaCommandRoot = Get-KafkaCommandRoot $KafkaHome
$StopScript = Join-Path $KafkaCommandRoot "bin\windows\kafka-server-stop.bat"

if (-not (Test-Path $StopScript)) {
    throw "Kafka stop script not found. Run scripts\setup-kafka.ps1 first."
}

& $StopScript
if (Test-Path $PidFile) {
    Remove-Item -LiteralPath $PidFile -Force
}
Write-Host "Kafka stop requested."
