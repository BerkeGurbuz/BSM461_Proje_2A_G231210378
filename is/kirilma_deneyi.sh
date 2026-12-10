#!/usr/bin/env bash
# Adım 14 — Z11 "Bu sistem nerede kırılır?" deneyleri. Proje kökünden:
#   bash is/kirilma_deneyi.sh yuk 80        # K1: yük (olay/s) — 40 (kart ort.), 80 (kart tepe 2×), 400, 1000 ...
#   bash is/kirilma_deneyi.sh yuk 1000 m100k --max-ofset 100000   # K1 çözüm denemesi: 3. arg ad eki, sonrası akışa
#   bash is/kirilma_deneyi.sh kafka         # K2: akış + üretici çalışırken Kafka 60 s kapalı
#   bash is/kirilma_deneyi.sh es            # K3: akış ES'e yazarken Elasticsearch 60 s kapalı
#   bash is/kirilma_deneyi.sh es b          # ek 'b' (K3b/K2b): ayrı konu, checkpoint ve kanit/kirilma-es-b*.txt
#   bash is/kirilma_deneyi.sh s3            # K4: toplu iş yazarken S3 (SeaweedFS) kapanır
# Her deney kendi Kafka konusunu (satislar_k_<ad>) ve checkpoint'ini (akis_<ad>) kullanır; kanıt: kanit/kirilma-<ad>.txt
set -u
export MSYS_NO_PATHCONV=1
DC="docker compose"
KT="/opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092"
an() { date +%T; }

konu_kur() { $DC exec -T kafka sh -c "$KT --delete --topic $1 2>/dev/null; $KT --create --topic $1 --partitions 3" 2>&1 | grep Created; }
akis_bekle() { until grep -q "AKIS BASLADI\|Traceback" "$1"; do sleep 2; done; }
kontrol() { $DC exec -T spark spark-submit is/akis_kontrol.py --ad "$1" --konu "$2" ${3:-} 2>&1 | grep -E "OLCUM|bölüm"; }
es_sifirla() { for i in stok uyari ciro; do curl -s -X DELETE "localhost:9200/satis-$i" > /dev/null; done; }

case "$1" in
yuk)  # ── K1: yük ─────────────────────────────────────────────────────────────
  HIZ=$2; EK=${3:-}; AD=y$HIZ$EK; KONU=satislar_k_$AD; LOG=kanit/kirilma-yuk-$HIZ$EK.txt; shift 3 2>/dev/null || shift $#
  konu_kur $KONU > $LOG
  $DC exec -T spark spark-submit is/akis_satis.py --ad $AD --konu $KONU --es --sure 330 "$@" > kanit/kirilma-yuk-$HIZ$EK-akis.txt 2>&1 &
  akis_bekle kanit/kirilma-yuk-$HIZ$EK-akis.txt; sleep 30
  echo "$(an) uretici --hiz $HIZ --sure 240" >> $LOG
  $DC exec -T araclar python araclar/uretici.py --grup G231210378 --sablon satis --hiz $HIZ --sure 240 --konu $KONU 2>&1 | tail -1 >> $LOG
  echo "$(an) uretici bitti" >> $LOG
  wait
  grep -E "OLCUM|HATA" kanit/kirilma-yuk-$HIZ$EK-akis.txt >> $LOG
  kontrol $AD $KONU >> $LOG
  ;;
kafka)  # ── K2: Kafka kapanır ──────────────────────────────────────────────────
  S=${2:+-$2}; AD=kk${2:-}; KONU=satislar_k_$AD; LOG=kanit/kirilma-kafka$S.txt; P=kanit/kirilma-kafka$S
  konu_kur $KONU > $LOG
  $DC exec -T spark spark-submit is/akis_satis.py --ad $AD --konu $KONU --sure 600 > $P-akis-1.txt 2>&1 &
  akis_bekle $P-akis-1.txt; sleep 30
  $DC exec -T araclar python -u araclar/uretici.py --grup G231210378 --sablon satis --hiz 40 --sure 300 --konu $KONU \
      > $P-uretici.txt 2>&1 &
  URETICI=$!
  sleep 90
  echo "$(an) docker compose stop kafka" >> $LOG; $DC stop kafka >> $LOG 2>&1
  sleep 60
  echo "$(an) docker compose start kafka" >> $LOG; $DC start kafka >> $LOG 2>&1
  until $DC ps kafka --format "{{.Status}}" | grep -q healthy; do sleep 2; done; echo "$(an) kafka healthy" >> $LOG
  wait $URETICI; echo "$(an) uretici bitti: $(tail -1 $P-uretici.txt)" >> $LOG
  grep -E "TESLİM EDİLEMEDİ" $P-uretici.txt >> $LOG
  sleep 60
  if grep -q "AKIS DURDU" $P-akis-1.txt; then
      echo "$(an) akis kendiliginden durmus -> ayni checkpoint ile yeniden baslatiliyor" >> $LOG
      $DC exec -T spark spark-submit is/akis_satis.py --ad $AD --konu $KONU --sure 150 > $P-akis-2.txt 2>&1
  else
      wait
  fi
  grep -hE "OLCUM|HATA|AKIS" $P-akis-*.txt | cut -c1-400 >> $LOG
  kontrol $AD $KONU >> $LOG
  ;;
es)  # ── K3: Elasticsearch kapanır ──────────────────────────────────────────────
  S=${2:+-$2}; AD=ke${2:-}; KONU=satislar_k_$AD; LOG=kanit/kirilma-es$S.txt; P=kanit/kirilma-es$S
  konu_kur $KONU > $LOG; es_sifirla
  $DC exec -T spark spark-submit is/akis_satis.py --ad $AD --konu $KONU --es --sure 600 > $P-akis-1.txt 2>&1 &
  akis_bekle $P-akis-1.txt; sleep 30
  $DC exec -T araclar python -u araclar/uretici.py --grup G231210378 --sablon satis --hiz 40 --sure 300 --konu $KONU \
      > $P-uretici.txt 2>&1 &
  URETICI=$!
  sleep 90
  echo "$(an) docker compose stop elasticsearch" >> $LOG; $DC stop elasticsearch >> $LOG 2>&1
  sleep 60
  echo "$(an) akis durumu (ES kapaliyken): $(grep -c 'AKIS DURDU' $P-akis-1.txt) durdu satiri, $(grep -c ES_YENIDEN_DENEME $P-akis-1.txt) yeniden deneme satiri" >> $LOG
  echo "$(an) docker compose start elasticsearch" >> $LOG; $DC start elasticsearch >> $LOG 2>&1
  until curl -s localhost:9200/_cluster/health | grep -q '"status":"\(green\|yellow\)"'; do sleep 2; done
  echo "$(an) ES saglikli" >> $LOG
  if grep -q "AKIS DURDU" $P-akis-1.txt; then
      echo "$(an) akis durmus -> ayni checkpoint ile yeniden baslatiliyor" >> $LOG
      wait $URETICI
      $DC exec -T spark spark-submit is/akis_satis.py --ad $AD --konu $KONU --es --sure 150 > $P-akis-2.txt 2>&1
  else
      wait
  fi
  grep -h ES_YENIDEN_DENEME $P-akis-*.txt | sed -n '1p;$p' >> $LOG
  grep -hE "OLCUM|HATA|AKIS|RuntimeError|URLError" $P-akis-*.txt | cut -c1-400 | head -20 >> $LOG
  kontrol $AD $KONU --es >> $LOG
  ;;
s3)  # ── K4: S3 kapanır (toplu iş yazarken) ─────────────────────────────────────
  LOG=kanit/kirilma-s3.txt
  echo "$(an) toplu is basliyor" > $LOG
  $DC exec -T spark spark-submit is/toplu_is.py --explain /tmp/explain-s3.txt > kanit/kirilma-s3-toplu.txt 2>&1 &
  until grep -q "OLCUM|Z10 ham satir\|Traceback" kanit/kirilma-s3-toplu.txt 2>/dev/null; do sleep 1; done
  echo "$(an) toplu is sayim bitti, T1/T2 yazma asamasi -> docker compose stop s3" >> $LOG
  $DC stop s3 >> $LOG 2>&1
  sleep 45
  echo "$(an) docker compose start s3" >> $LOG; $DC start s3 >> $LOG 2>&1
  until $DC ps s3 --format "{{.Status}}" | grep -q healthy; do sleep 2; done; echo "$(an) s3 healthy" >> $LOG
  wait
  echo "$(an) toplu is cikti:" >> $LOG
  grep -E "OLCUM|Exception|Error|Traceback" kanit/kirilma-s3-toplu.txt | cut -c1-300 | head -12 >> $LOG
  ;;
esac
echo "$(an) bitti" >> ${LOG}
