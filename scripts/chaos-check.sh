#!/bin/sh
# =====================================================================
# Vòng 8: trả lời "có HA không" bằng số. Chạy trên 3 node MỘT máy đang chạy sạch (nên `make local-reset` trước).
#   make chaos-check                 9 kịch bản: cut k7a k7b k9 k8 k13 k14 k15 k10a (thứ tự này; k10a cuối vì đổi vai CSDL)
#   make chaos-check K="k7b k9"      chạy một phần
# Mỗi kịch bản: chạy nền một tiến trình bán ở CN2 (mỗi 0,5 giây, mỗi lượt một request_id) và một tiến trình xem
# dashboard qua cổng vào (GET /api/overview mỗi 1 giây, chờ 4 giây, lỗi thì sang cổng kế tiếp như trang); gây lỗi, giữ,
# phục hồi. Đo:
#   phát hiện      : từ lúc gây lỗi tới khi server thấy (bản sao A kết luận CN2 OFFLINE / sink A mất broker)
#   quầy, dashboard: tổng thời gian các lượt lỗi (mỗi lượt lỗi tính tới lượt kế tiếp)
#   khớp lại       : từ lúc phục hồi tới khi dấu vân tay của cả 3 bản sao BẰNG dấu vân tay tính từ chính 3 chi nhánh
#                    (GET /api/snapshot, cùng công thức md5 với query_digest)
#   sink đọc tiếp  : (K7b, K9) từ lúc phục hồi tới khi sự kiện cuối bán lúc mất broker có trong event_log cả 3 bản sao
#   mất            : lượt báo thành công (200, tại chỗ hay ghi hộ) mà không có trong stock_movement / handoff_rejected
# ĐẠT: khớp lại trong hạn, mất = 0; các kịch bản quầy phải không gián đoạn (cut, K7a, K7b, K9, K8) thì 0 lượt lỗi.
# Kết quả: bảng chaos-results/chaos-<giờ>.md (dán vào báo cáo), log thô trong chaos-results/chaos-<giờ>/ (không commit).
# Không tự reset (xoá dữ liệu); hệ chưa sạch thì dừng. Trước mỗi kịch bản nhập thêm hàng CN2 (mã dưới 150) để không
# hết hàng giữa chừng.
# =====================================================================
set -u
export MSYS_NO_PATHCONV=1
START=$(date +%s)
STAMP=$(date +%Y%m%d-%H%M%S)
RUN=chaos-results/chaos-$STAMP
REPORT=chaos-results/chaos-$STAMP.md
mkdir -p "$RUN"
GATES="http://localhost http://localhost:8012 http://localhost:8022"
ALL="cut k7a k7b k9 k8 k13 k14 k15 k10a"
FAILED=0

now() { date +%s%3N; }
secs() { awk -v a="$1" -v b="$2" 'BEGIN { printf "%.1f", (b - a) / 1000 }'; }
say() { echo "[$(date +%T)] $*" | tee -a "$RUN/run.log"; }
gate() { echo "$GATES" | cut -d' ' -f"$1"; }
rport() { case "$1" in A) echo 8000 ;; B) echo 8010 ;; C) echo 8020 ;; esac; }
post() { curl -s -m 4 -w ' %{http_code}' -H 'Content-Type: application/json' -d "$2" "$1" || true; }
probe() { curl -s -o /dev/null -m 2 "$1/lb/gateways.json"; }

# ---- dấu vân tay ----------------------------------------------------
# Từ chính 3 chi nhánh: "b:p:q" mọi ô, xếp theo (b, p), nối bằng dấu phẩy, md5, 8 ký tự (như query_digest)
fp_truth() {
  cells=$(for b in 1 2 3; do
    # echo: JSON không có xuống dòng cuối, thiếu thì ô cuối dính vào ô đầu của chi nhánh sau
    { curl -s -m 3 "http://localhost:$((8001 + (b - 1) * 10))/api/snapshot"; echo; } | tr '{' '\n' |
      sed -n "s/^\"product_id\":\([0-9]*\),\"qty_on_hand\":\([0-9]*\).*/$b:\1:\2/p"
  done | sort -t: -k1,1n -k2,2n)
  # Đủ 3 chi nhánh trả lời, cùng số ô (vòng 9: trụ sở thêm mặt hàng thì không còn cố định 60 ô)
  n1=$(echo "$cells" | grep -c '^1:'); n2=$(echo "$cells" | grep -c '^2:'); n3=$(echo "$cells" | grep -c '^3:')
  [ "$n1" -gt 0 ] && [ "$n1" -eq "$n2" ] && [ "$n1" -eq "$n3" ] || { echo none; return; }
  printf '%s' "$(echo "$cells" | paste -sd, -)" | md5sum | cut -c1-8
}
fp_replica() { curl -s -m 3 "http://localhost:$(rport "$1")/api/digest" | sed -n 's/.*"fingerprint":"\([0-9a-f]*\)".*/\1/p'; }
matched() {
  t=$(fp_truth)
  [ "$t" != none ] && [ "$(fp_replica A)" = "$t" ] && [ "$(fp_replica B)" = "$t" ] && [ "$(fp_replica C)" = "$t" ]
}

# ---- hệ sạch --------------------------------------------------------
# Chỉ 3 node (minigo-a/b/c); minigo-test-* của make test không tính
all_running() { ! docker ps -a --filter name=minigo- --format '{{.Names}} {{.State}}' | grep -E '^minigo-[abc]-' | grep -v topic-init | grep -qv ' running$'; }
standby_ok() {
  for n in a b c; do
    s=$(sh scripts/db.sh status "$n" 2>/dev/null)
    echo "$s" | grep -q streaming && echo "$s" | grep -q 'chế độ async' || return 1
  done
}
topup() {
  { curl -s -m 3 http://localhost:8011/api/snapshot; echo; } | tr '{' '\n' |   # echo: để read đọc cả ô cuối
    sed -n 's/^"product_id":\([0-9]*\),"qty_on_hand":\([0-9]*\).*/\1 \2/p' | while read -r p q; do
      [ "$q" -lt 150 ] && curl -s -o /dev/null -m 5 -H 'Content-Type: application/json' \
        -d "{\"product_id\":$p,\"qty\":300,\"request_id\":\"chaos-topup-$STAMP-$p-$(now)\"}" http://localhost:8011/api/receipt
    done
  true
}
ready() {   # $1: giây chờ tối đa
  topup
  end=$(($(date +%s) + $1))
  while [ "$(date +%s)" -lt "$end" ]; do
    all_running && standby_ok && matched && return 0
    sleep 2
  done
  say "Hệ chưa sạch: container $(all_running && echo đủ || echo THIẾU), standby $(standby_ok && echo 'streaming, async' || echo 'THIẾU hoặc không async')," \
      "dấu vân tay chi nhánh $(fp_truth), bản sao A $(fp_replica A) B $(fp_replica B) C $(fp_replica C)"
  return 1
}

# ---- tiến trình nền -------------------------------------------------
# sell <direct|gw> <log> <tiền tố request_id>: bán 1 cái ở CN2. direct: thẳng localhost:8011 (quầy mở thẳng chi nhánh).
# gw: qua cổng vào /cn2/ như POS: lỗi mạng, quá giờ thì dò cổng, cổng chết mới chuyển; chi nhánh lỗi (000, 5xx) thì ghi
# hộ lên bản sao A cùng request_id (409 khi đa số chưa kết luận OFFLINE). Dừng ở lượt bán tại chỗ thành công đầu tiên
# sau khi có file repaired (tối đa 60 giây sau đó). Log: giờ_ms mã đường request_id mã_hàng movement_id
sell() {
  i=0; g=1; : > "$2"
  while :; do
    i=$((i + 1)); rid="$3-$i"; pid=$((i % 20 + 1)); t0=$(now); via=branch
    body="{\"product_id\":$pid,\"qty\":1,\"request_id\":\"$rid\"}"
    if [ "$1" = direct ]; then out=$(post http://localhost:8011/api/sale "$body")
    else out=$(post "$(gate $g)/cn2/api/sale" "$body"); fi
    code=${out##* }
    if [ "$1" = gw ] && [ "$code" != 200 ]; then
      [ "$code" = 000 ] && ! probe "$(gate $g)" && g=$((g % 3 + 1))
      if [ "$code" = 000 ] || [ "$code" -ge 500 ]; then
        out=$(post "$(gate $g)/replica/A/api/handoff" "{\"branch_id\":2,\"product_id\":$pid,\"qty\":1,\"request_id\":\"$rid\"}")
        code=${out##* }; via=handoff
      fi
    fi
    mid=$(echo "$out" | sed -n 's/.*"movement_id":\([0-9]*\).*/\1/p')
    echo "$t0 $code $via $rid $pid ${mid:--}" >> "$2"
    if [ -f "$RUN/repaired" ]; then
      [ "$code" = 200 ] && [ "$via" = branch ] && break
      [ $(($(now) - $(cat "$RUN/repaired"))) -gt 60000 ] && break
    fi
    sleep 0.5
  done
}
# dash <log>: xem dashboard qua cổng vào như trang (lỗi mạng, quá 4 giây, 5xx thì sang cổng kế tiếp, không quay về)
dash() {
  g=1; : > "$1"
  while [ ! -f "$RUN/stop-dash" ]; do
    t0=$(now)
    code=$(curl -s -o /dev/null -m 4 -w '%{http_code}' "$(gate $g)/api/overview" || true)
    echo "$t0 $code $g" >> "$1"
    [ "$code" = 200 ] || g=$((g % 3 + 1))
    sleep 1
  done
}
# Tổng thời gian (giây) các lượt lỗi trong log, mỗi lượt lỗi tính tới lượt kế tiếp
gap() {
  awk -v end="$(now)" '{ t[NR] = $1; ok[NR] = ($2 == 200) } END {
    s = 0; for (i = 1; i <= NR; i++) if (!ok[i]) s += (i < NR ? t[i + 1] : end) - t[i]; printf "%.1f", s / 1000 }' "$1"
}
# Lượt báo thành công mà không có ở CN2 (primary hiện tại): phải là 0
lost() {
  db=$(sh scripts/db.sh primary b)
  have=$(docker exec "$db" psql -U app -d kho -tAX -c "SELECT request_id FROM stock_movement WHERE request_id LIKE '$1-%'
                                                       UNION SELECT request_id FROM handoff_rejected WHERE request_id LIKE '$1-%'")
  awk '$2 == 200 { print $4 }' "$2" | grep -cvxF "$(echo "$have" | grep . || echo '#')" || true
}

# ---- phát hiện ------------------------------------------------------
cn2_offline() {   # bản sao A kết luận CN2 OFFLINE (PT-13)
  curl -s -m 3 http://localhost:8000/api/nodes | sed 's/"branch_id":/\n&/g' | grep '^"branch_id":2,' | grep -q '"verdict":"OFFLINE"'
}
broker_lost() { curl -s -m 3 http://localhost:8000/api/stats | grep -q '"broker_ok":false'; }
resumed() {       # $1 movement_id, $2 mã hàng: cả 3 bản sao có dòng event_log (nhận qua Redpanda)
  for x in A B C; do
    curl -s -m 3 "http://localhost:$(rport $x)/api/trace?branch_id=2&movement_id=$1&product_id=$2" | grep -q '"via":"kafka"' || return 1
  done
}
wait_healthy() { i=0; until [ "$(docker inspect -f '{{.State.Health.Status}}' "$1")" = healthy ] || [ $i -ge "$2" ]; do i=$((i + 1)); sleep 1; done; }

# ---- một kịch bản ---------------------------------------------------
# Biến: NAME DESC MODE HOLD DETECT SINK NOSTOP LIMIT; hàm: pre fault repair clean
row() { echo "| $* |" >> "$REPORT"; }
scenario() {
  key=$KEY   # tên ngắn (cut, k7a…): dùng trong request_id và tên log, không có dấu cách
  if ! ready 180; then row "$NAME | $DESC | - | - | - | - | - | - | - | KHÔNG CHẠY (hệ chưa sạch)"; FAILED=1; return; fi
  pre
  rm -f "$RUN/repaired" "$RUN/stop-dash"
  rp="chaos-$key-$STAMP"; slog="$RUN/$key-sell.log"; dlog="$RUN/$key-dash.log"
  sell "$MODE" "$slog" "$rp" & spid=$!
  dash "$dlog" & dpid=$!
  sleep 5
  say "$NAME: $DESC, giữ $HOLD giây"
  t_fault=$(now); fault >> "$RUN/run.log" 2>&1
  det=-; end=$(($(date +%s) + HOLD))
  while [ "$(date +%s)" -lt "$end" ]; do
    [ "$det" = - ] && [ "$DETECT" != - ] && $DETECT && det=$(secs "$t_fault" "$(now)")
    sleep 1
  done
  say "$NAME: phục hồi"
  t_rep=$(now); repair >> "$RUN/run.log" 2>&1; now > "$RUN/repaired"
  last=$(awk -v r="$t_rep" '$1 < r && $2 == 200 && $6 != "-" { m = $6; p = $5 } END { print m, p }' "$slog")
  mt=-; sk=-; [ "$SINK" = 1 ] || sk=x
  lim=$(($(date +%s) + LIMIT))
  while [ "$(date +%s)" -lt "$lim" ]; do
    [ "$mt" = - ] && matched && mt=$(secs "$t_rep" "$(now)")
    # shellcheck disable=SC2086
    [ "$sk" = - ] && [ -n "${last% }" ] && resumed $last && sk=$(secs "$t_rep" "$(now)")
    [ "$mt" != - ] && [ "$sk" != - ] && break
    sleep 1
  done
  wait "$spid"; touch "$RUN/stop-dash"; wait "$dpid"
  sale=$(gap "$slog"); view=$(gap "$dlog"); miss=$(lost "$rp" "$slog")
  n_ok=$(awk '$2 == 200' "$slog" | wc -l | tr -d ' '); n=$(wc -l < "$slog" | tr -d ' ')
  n_ho=$(awk '$2 == 200 && $3 == "handoff"' "$slog" | wc -l | tr -d ' ')
  clean >> "$RUN/run.log" 2>&1
  ok=ĐẠT
  [ "$mt" = - ] && ok="KHÔNG ĐẠT (chưa khớp sau $LIMIT giây)"
  [ "$miss" -eq 0 ] || ok="KHÔNG ĐẠT (mất $miss lượt đã báo thành công)"
  [ "$NOSTOP" = 1 ] && [ "$sale" != 0.0 ] && ok="KHÔNG ĐẠT (quầy gián đoạn)"
  [ "$ok" = ĐẠT ] || FAILED=1
  [ "$sk" = x ] && sk="—"
  [ "$n_ho" -gt 0 ] && n_ok="$n_ok (ghi hộ $n_ho)"
  row "$NAME | $DESC | $det | $sale | $view | $mt | $sk | $n_ok/$n | $miss | $ok"
  say "$NAME: $ok (phát hiện $det s, quầy $sale s, dashboard $view s, khớp $mt s, sink $sk s, bán $n_ok/$n, ghi hộ $n_ho, mất $miss)"
}
defaults() { MODE=direct; HOLD=30; DETECT=-; SINK=0; NOSTOP=0; LIMIT=120; pre() { :; }; clean() { :; }; }

run_cut() { defaults; NAME="cut/heal (K3, K4)"; DESC="make cut N=b"; DETECT=cn2_offline; NOSTOP=1
  fault() { sh scripts/net.sh cut b; }; repair() { sh scripts/net.sh heal b; }; scenario; }
run_k7a() { defaults; NAME=K7a; DESC="dừng broker B (1/3)"; NOSTOP=1
  fault() { docker stop minigo-b-redpanda-1; }; repair() { docker start minigo-b-redpanda-1; }; scenario; }
run_k7b() { defaults; NAME=K7b; DESC="dừng broker B, C (mất đa số)"; DETECT=broker_lost; SINK=1; NOSTOP=1; LIMIT=180
  fault() { docker stop minigo-b-redpanda-1 minigo-c-redpanda-1; }
  repair() { docker start minigo-b-redpanda-1 minigo-c-redpanda-1; }; scenario; }
run_k9() { defaults; NAME=K9; DESC="dừng cả 3 broker"; DETECT=broker_lost; SINK=1; NOSTOP=1; LIMIT=180
  fault() { docker stop minigo-a-redpanda-1 minigo-b-redpanda-1 minigo-c-redpanda-1; }
  repair() { docker start minigo-a-redpanda-1 minigo-b-redpanda-1 minigo-c-redpanda-1; }; scenario; }
run_k8() { defaults; NAME=K8; DESC="dừng sink B, bán, seek replica-B --to end"; HOLD=15; NOSTOP=1
  fault() { docker stop minigo-b-sink-1; }
  repair() { docker exec minigo-a-redpanda-1 rpk group seek replica-B --to end; docker start minigo-b-sink-1; }; scenario; }
run_k13() { defaults; NAME=K13; DESC="make kill N=a S=nginx"; MODE=gw; HOLD=20
  fault() { docker kill minigo-a-nginx-1; }; repair() { docker start minigo-a-nginx-1; }; scenario; }
run_k14() { defaults; NAME=K14; DESC="make pause N=b S=branch_api (chậm)"; MODE=gw; DETECT=cn2_offline
  fault() { docker pause minigo-b-branch_api-1; }; repair() { docker unpause minigo-b-branch_api-1; }; scenario; }
run_k15() { defaults; NAME=K15; DESC="giết branch_api và primary CSDL của B"; MODE=gw; DETECT=cn2_offline
  fault() { K15DB=$(sh scripts/db.sh primary b); docker kill minigo-b-branch_api-1 "$K15DB"; }
  repair() { docker start "$K15DB"; wait_healthy "$K15DB" 60; docker start minigo-b-branch_api-1; }; scenario; }
run_k10a() { defaults; NAME=K10a; DESC="đồng bộ, giết primary CSDL CN2, 3 giây sau make promote"; HOLD=3
  pre() { sh scripts/db.sh sync-mode b sync >> "$RUN/run.log" 2>&1; }
  fault() { docker kill "$(sh scripts/db.sh primary b)"; }
  repair() { sh scripts/db.sh promote b; }
  clean() { sh scripts/db.sh rejoin b; sh scripts/db.sh sync-mode b async; }; scenario; }

# ---- chạy ------------------------------------------------------------
list=${*:-$ALL}
for k in $list; do case " $ALL " in *" $k "*) ;; *) echo "Không có kịch bản $k (chọn trong: $ALL)"; exit 1 ;; esac; done
{
  echo "# chaos-check $STAMP (3 node một máy)"
  echo
  echo "| Kịch bản | Lỗi | Phát hiện (s) | Quầy không bán được (s) | Dashboard qua cổng vào không xem được (s) | Khớp lại sau (s) | Sink đọc tiếp (s) | Bán thành công / thử | Mất | Kết quả |"
  echo "|---|---|---|---|---|---|---|---|---|---|"
} > "$REPORT"
say "chaos-check: $list"
for k in $list; do KEY=$k; "run_$k"; done
if ready 180; then say "Hệ về sạch: async, 3 standby streaming, 3 dấu vân tay khớp chi nhánh"
else FAILED=1; fi
total=$(($(date +%s) - START))
{ echo; echo "Tổng thời gian chạy: $((total / 60)) phút $((total % 60)) giây. Log thô: $RUN/"; } >> "$REPORT"
echo; cat "$REPORT"
[ "$FAILED" -eq 0 ] && echo "ĐẠT tất cả" || { echo "CÓ KỊCH BẢN KHÔNG ĐẠT"; exit 1; }
