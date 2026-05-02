param(
    [string]$Bootstrap = $(if ($env:KAFKA_BOOTSTRAP_SERVERS) { $env:KAFKA_BOOTSTRAP_SERVERS } else { "localhost:9092" })
)

$ProjectRoot = (Resolve-Path (Join-Path $PSScriptRoot "..\..")).Path
$LocalMaven = Join-Path $ProjectRoot ".tools\apache-maven-3.9.11\bin\mvn.cmd"

if (Get-Command mvn -ErrorAction SilentlyContinue) {
    $Maven = "mvn"
} elseif (Test-Path $LocalMaven) {
    $Maven = $LocalMaven
} else {
    throw "Maven not found. Install Maven or place it at $LocalMaven"
}

& $Maven exec:java "-Dexec.mainClass=tn.utm.kafka.TopicInitializer" "-Dexec.args=--bootstrap $Bootstrap"
