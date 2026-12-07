#!/usr/bin/env bash
# Demo helper: drop a test file into the stream inbox (atomic: staging -> rename).
#   bash infra/spark/demo_inject.sh duplicate   # re-send the first replay file
#   bash infra/spark/demo_inject.sh invalid     # negative price + malformed line
# Expected: live_metrics.json totals do not change; invalid rows appear in
# outputs/streaming/rejected_events/.
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
cd "$ROOT"

INBOX="${RETAILPULSE_INBOX:-stream_inbox}"
STAGING="$INBOX/.staging"
STAMP="$(date +%H%M%S)"
NAME="demo_${1:-none}_${STAMP}.json"

mkdir -p "$STAGING"

case "${1:-}" in
    duplicate)
        SOURCE="$(ls "$INBOX"/batch_*.json 2>/dev/null | head -n 1 || true)"
        if [ -z "$SOURCE" ]; then
            echo "Belum ada file batch di $INBOX/. Jalankan producer dulu." >&2
            exit 1
        fi
        cp "$SOURCE" "$STAGING/$NAME"
        echo "Duplikat dari: $(basename "$SOURCE") ($(wc -l < "$SOURCE") event)"
        ;;
    invalid)
        cat > "$STAGING/$NAME" <<EOF
{"event_id":"DEMO-BAD-$STAMP:1","order_id":"DEMO-BAD-$STAMP","order_item_id":1,"product_id":"P1","seller_id":"S1","category":"toys","business_segment":"Unknown","customer_state":"SP","purchase_timestamp":"2018-05-26 18:51:09","sales_month":"2018-05","sales_hour":18,"price_cents":-500,"freight_cents":0,"gross_cents":-500,"order_status":"delivered","source_seller_matched":false,"event_time":"$(date -u +%Y-%m-%dT%H:%M:%SZ)"}
ini bukan json
EOF
        echo "Event invalid: harga negatif (DEMO-BAD-$STAMP:1) + 1 baris JSON rusak"
        ;;
    *)
        echo "Pemakaian: bash infra/spark/demo_inject.sh duplicate|invalid" >&2
        exit 1
        ;;
esac

mv "$STAGING/$NAME" "$INBOX/$NAME"
echo "Ditulis ke: $INBOX/$NAME"
