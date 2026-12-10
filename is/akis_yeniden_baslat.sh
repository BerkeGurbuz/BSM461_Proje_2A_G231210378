#!/usr/bin/env bash
# Adım 11 — Z8 yeniden başlatma deneyi: akış çalışırken Ctrl+C, üretici göndermeye devam ederken 30 s bekle,
# aynı checkpoint ile yeniden başlat → kayıp ya da çift sayım var mı? (is/akis_kontrol.py ile doğrulanır)
#
#   bash is/akis_yeniden_baslat.sh        # proje kökünden; çıktılar kanit/akis-d3-*.txt
set -u
export MSYS_NO_PATHCONV=1
DC="docker compose"
K="/opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092"
AD=d3; KONU=satislar_d3

$DC exec -T kafka sh -c "$K --delete --topic $KONU 2>/dev/null; $K --create --topic $KONU --partitions 3" 2>&1 | grep -v JAVA_TOOL

# 1. çalıştırma
$DC exec -T spark spark-submit is/akis_satis.py --ad $AD --konu $KONU > kanit/akis-$AD-1.txt 2>&1 &
until grep -q "AKIS BASLADI" kanit/akis-$AD-1.txt; do sleep 2; done
sleep 30
$DC exec -T araclar python araclar/uretici.py --grup G231210378 --sablon satis --hiz 40 --sure 360 --konu $KONU \
    > kanit/akis-$AD-uretici.txt 2>&1 &
URETICI=$!
sleep 120
echo "Ctrl+C (SIGINT) akisa: $(date +%T)" | tee -a kanit/akis-$AD-1.txt
$DC exec -T spark sh -c "pkill -INT -f '[a]kis_satis.py --ad $AD'"
sleep 30                                    # iş kapalıyken üretici göndermeye devam ediyor
echo "yeniden baslatiliyor: $(date +%T)" | tee kanit/akis-$AD-2.txt

# 2. çalıştırma — aynı --ad = aynı checkpoint
$DC exec -T spark spark-submit is/akis_satis.py --ad $AD --konu $KONU --sure 330 >> kanit/akis-$AD-2.txt 2>&1
wait $URETICI
$DC exec -T spark spark-submit is/akis_kontrol.py --ad $AD --konu $KONU 2>&1 | grep -E "OLCUM|──|bölüm|^\|" \
    > kanit/akis-$AD-kontrol.txt
echo "bitti $(date +%T)"
