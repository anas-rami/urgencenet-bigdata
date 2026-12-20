$ErrorActionPreference = "Stop"

# Note : minio/mc ayant été retiré de Docker Hub, on utilise le miroir public Chainguard.
$McImage = "cgr.dev/chainguard/minio-client:latest"
$McHostEnv = "MC_HOST_local=http://minioadmin:minioadmin@minio:9000"

$Network = docker network ls --filter "name=bigdata-net" --format "{{.Name}}" | Select-Object -First 1
if (-not $Network) {
    throw "Réseau Docker 'bigdata-net' introuvable. Vérifiez que 'docker compose up -d' est bien lancé."
}
Write-Host "Réseau Docker détecté : $Network"

# Création d'un petit fichier .keep temporaire pour matérialiser les préfixes S3 dans MinIO
$TempDir = Join-Path ([System.IO.Path]::GetTempPath()) ("minio-init-" + [guid]::NewGuid().ToString("N"))
New-Item -ItemType Directory -Force -Path $TempDir | Out-Null
$KeepFile = Join-Path $TempDir ".keep"
[System.IO.File]::WriteAllText($KeepFile, "keep`n")

try {
    Write-Host "`n--- 1. Création du bucket 'lake' et des préfixes dans MinIO ---"
    docker run --rm --network $Network -e $McHostEnv $McImage mb --ignore-existing local/lake
    if ($LASTEXITCODE -ne 0) { throw "Échec lors de la création du bucket 'lake'." }

    foreach ($Prefix in @("bronze", "silver", "gold", "checkpoints")) {
        docker run --rm --network $Network -e $McHostEnv -v "${TempDir}:/work:ro" $McImage cp /work/.keep "local/lake/$Prefix/.keep"
        if ($LASTEXITCODE -ne 0) { throw "Échec lors de l'envoi de .keep dans $Prefix/." }
    }

    $DataDir = Join-Path $PSScriptRoot "data"
    if (Test-Path (Join-Path $DataDir "urgences_history.jsonl")) {
        Write-Host "`n--- 1b. Copie de urgences_history.jsonl vers local/lake/bronze/history/ ---"
        docker run --rm --network $Network -e $McHostEnv -v "${DataDir}:/data:ro" $McImage cp /data/urgences_history.jsonl local/lake/bronze/history/urgences_history.jsonl
        if ($LASTEXITCODE -ne 0) { throw "Échec lors de la copie de urgences_history.jsonl." }
    }
    if (Test-Path (Join-Path $DataDir "facilities.json")) {
        Write-Host "`n--- 1c. Copie de facilities.json vers local/lake/bronze/reference/ ---"
        docker run --rm --network $Network -e $McHostEnv -v "${DataDir}:/data:ro" $McImage cp /data/facilities.json local/lake/bronze/reference/facilities.json
        if ($LASTEXITCODE -ne 0) { throw "Échec lors de la copie de facilities.json." }
    }

    Write-Host "`n--- 2. Création du topic Kafka 'urgences' (3 partitions, réplication 1) ---"
    docker exec kafka /opt/kafka/bin/kafka-topics.sh `
        --bootstrap-server kafka:9092 `
        --create `
        --if-not-exists `
        --topic urgences `
        --partitions 3 `
        --replication-factor 1
    if ($LASTEXITCODE -ne 0) { throw "Échec lors de la création du topic Kafka 'urgences'." }

    Write-Host "`n--- Vérification MinIO : mc ls --recursive local/lake/ ---"
    docker run --rm --network $Network -e $McHostEnv $McImage ls --recursive local/lake/
    if ($LASTEXITCODE -ne 0) { throw "Échec lors du listing de local/lake/." }

    Write-Host "`n--- Vérification MinIO Bronze : mc ls --recursive local/lake/bronze/ ---"
    docker run --rm --network $Network -e $McHostEnv $McImage ls --recursive local/lake/bronze/
    if ($LASTEXITCODE -ne 0) { throw "Échec lors du listing de local/lake/bronze/." }

    Write-Host "`n--- Vérification Kafka : kafka-topics.sh --describe --topic urgences ---"
    docker exec kafka /opt/kafka/bin/kafka-topics.sh `
        --bootstrap-server kafka:9092 `
        --describe `
        --topic urgences
    if ($LASTEXITCODE -ne 0) { throw "Échec lors de la description du topic 'urgences'." }
}
finally {
    if (Test-Path $TempDir) {
        Remove-Item -Recurse -Force $TempDir
    }
}
