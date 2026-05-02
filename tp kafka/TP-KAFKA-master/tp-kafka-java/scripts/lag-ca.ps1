param(
    [string]$Bootstrap = $(if ($env:KAFKA_BOOTSTRAP_SERVERS) { $env:KAFKA_BOOTSTRAP_SERVERS } else { "localhost:9092" })
)

if (-not $env:KAFKA_HOME) {
    $ProjectRoot = (Resolve-Path (Join-Path $PSScriptRoot "..\..")).Path
    $KafkaHome = Join-Path $ProjectRoot ".tools\kafka_2.13-3.9.0"
} else {
    $KafkaHome = $env:KAFKA_HOME
}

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
& (Join-Path $KafkaCommandRoot "bin\windows\kafka-consumer-groups.bat") --bootstrap-server $Bootstrap --describe --group ca-1
