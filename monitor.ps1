# Live view of the COVID-19 pipeline: Kafka topics -> NiFi -> Spark -> PostgreSQL
# Usage (from the project folder):  powershell -ExecutionPolicy Bypass -File .\monitor.ps1
# Press Ctrl+C to stop.

$kt = "/opt/kafka/bin"

function Get-TopicTotal($topic) {
    $out = docker compose exec -T kafka $kt/kafka-get-offsets.sh --bootstrap-server kafka:9092 --topic $topic 2>$null
    $sum = 0
    foreach ($line in $out) { $p = $line -split ':'; if ($p.Count -ge 3) { $sum += [int64]$p[2] } }
    return $sum
}

function Get-GroupLag($group) {
    $out = docker compose exec -T kafka $kt/kafka-consumer-groups.sh --bootstrap-server kafka:9092 --describe --group $group 2>$null
    $lag = 0
    foreach ($line in $out) {
        $c = ($line -split '\s+') | Where-Object { $_ }
        if ($c.Count -ge 6 -and $c[5] -match '^\d+$') { $lag += [int64]$c[5] }
    }
    return $lag
}

while ($true) {
    $raw      = Get-TopicTotal "covid_raw"
    $clean    = Get-TopicTotal "covid_clean"
    $rejected = Get-TopicTotal "covid_rejected"
    $nifiLag  = Get-GroupLag "nifi-covid-etl"

    $db = docker compose exec -T postgres psql -U covid_user -d covid_db -At -F '|' -c @"
select count(*),
       count(*) filter (where processed_at > now() - interval '1 minute'),
       coalesce(to_char(max(processed_at),'HH24:MI:SS'),'-'),
       coalesce(max(report_date)::text,'-')
from covid_country_daily;
"@
    $d = "$db".Trim() -split '\|'

    $top = docker compose exec -T postgres psql -U covid_user -d covid_db -c @"
select country, report_date, confirmed, deaths, mortality_rate, new_cases
from covid_country_daily
order by processed_at desc, confirmed desc limit 5;
"@

    Clear-Host
    Write-Host "=== COVID-19 PIPELINE LIVE MONITOR ===   $(Get-Date -Format 'HH:mm:ss')   (Ctrl+C to stop)" -ForegroundColor Cyan
    Write-Host ""
    Write-Host " [1] producer.py  ->  Kafka 'covid_raw'      : $raw messages total" -ForegroundColor Yellow
    Write-Host " [2] NiFi ETL     <-  still waiting to read  : $nifiLag messages (lag)" -ForegroundColor Yellow
    Write-Host " [3] NiFi ETL     ->  Kafka 'covid_clean'    : $clean batches" -ForegroundColor Yellow
    Write-Host "                  ->  Kafka 'covid_rejected' : $rejected batches" -ForegroundColor Yellow
    Write-Host " [4] Spark        ->  PostgreSQL table       : $($d[0]) rows  |  $($d[1]) updated in last minute  |  last write $($d[2])  |  latest date $($d[3])" -ForegroundColor Green
    Write-Host ""
    Write-Host " Latest rows written by Spark:" -ForegroundColor Cyan
    $top | ForEach-Object { Write-Host "  $_" }
    Write-Host ""
    Write-Host " NiFi UI : https://localhost:8443/nifi    Spark UI : http://localhost:4040" -ForegroundColor DarkGray
    Start-Sleep -Seconds 3
}
