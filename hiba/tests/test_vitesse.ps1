# =====================================================
# test_vitesse.ps1 : test de bout en bout a une vitesse de rejeu donnee
# Membre 2 (Hiba) : traitement de flux
#
# Etapes : arret des jobs -> topics vides -> lancement des jobs Flink
#          -> rejeu des avis a la vitesse choisie -> verification pandas
#
# Usage (depuis n'importe quel dossier) :
#   powershell -ExecutionPolicy Bypass -File ..\hiba\tests\test_vitesse.ps1 -Rate 10
#   powershell -ExecutionPolicy Bypass -File ..\hiba\tests\test_vitesse.ps1 -Rate 300 -Limit 20000
# =====================================================

param(
    [int]$Rate = 100,     # messages par seconde
    [int]$Limit = 1000    # nombre d'avis rejoues
)

# On se place dans le dossier yousra (la ou se trouve docker-compose.yml)
$hiba = Split-Path $PSScriptRoot -Parent
$projet = Split-Path $hiba -Parent
Set-Location (Join-Path $projet "yousra")

$kafkaTopics = "/opt/kafka/bin/kafka-topics.sh"
$topics = @("reviews_raw", "ratings_agg", "sentiment_agg")

Write-Host ""
Write-Host "=== Test de vitesse : $Rate messages/s, $Limit avis ===" -ForegroundColor Cyan

# 1. Arret de tous les jobs Flink en cours
Write-Host "`n[1/6] Arret des jobs Flink en cours..."
$liste = docker compose exec -T jobmanager /opt/flink/bin/flink list -r 2>$null
foreach ($ligne in $liste) {
    if ($ligne -match ":\s*([0-9a-f]{32})\s*:") {
        docker compose exec -T jobmanager /opt/flink/bin/flink cancel $Matches[1] 2>$null | Out-Null
        Write-Host "  Job arrete : $($Matches[1])"
    }
}

# 2. Suppression puis recreation des topics (on repart de zero)
Write-Host "`n[2/6] Remise a zero des topics..."
foreach ($t in $topics) {
    docker compose exec -T kafka $kafkaTopics --bootstrap-server kafka:29092 --delete --topic $t 2>$null | Out-Null
}
Start-Sleep -Seconds 10
foreach ($t in $topics) {
    docker compose exec -T kafka $kafkaTopics --bootstrap-server kafka:29092 --create --if-not-exists --topic $t --partitions 3 --replication-factor 1 2>$null | Out-Null
    Write-Host "  Topic pret : $t"
}

# 3. Lancement des jobs Flink (ils attendent les avis)
Write-Host "`n[3/6] Lancement des jobs Flink..."
docker cp ..\hiba\sql\. reviews-jobmanager:/opt/flink/sql_hiba/ | Out-Null
docker compose exec -T jobmanager /opt/flink/bin/sql-client.sh -i /opt/flink/sql_hiba/01_source.sql -f /opt/flink/sql_hiba/02_ratings_agg.sql 2>$null | Select-String "Job ID"
docker compose exec -T jobmanager /opt/flink/bin/sql-client.sh -i /opt/flink/sql_hiba/01_source.sql -f /opt/flink/sql_hiba/03_sentiment_agg.sql 2>$null | Select-String "Job ID"

Write-Host "`n[4/6] Attente du demarrage des jobs (20 s)..."
Start-Sleep -Seconds 20

# 5. Rejeu des avis pendant que les jobs tournent
Write-Host "`n[5/6] Rejeu des avis a $Rate messages/s..."
python src/producer.py --rate $Rate --limit $Limit --topic reviews_raw --time-mode simulated --event-step-ms 5000

Write-Host "`nAttente de la fin des calculs Flink (30 s)..."
Start-Sleep -Seconds 30

# 6. Verification avec pandas
Write-Host "`n[6/6] Verification pandas..."
python ..\hiba\verification\verif_pandas.py --source-topic reviews_raw