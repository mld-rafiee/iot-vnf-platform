#!/bin/bash
# Runs inside the snort3-base image. Expects:
#   $WORK         the repository's vnfs/dpi directory (default /work)
#   /community    the extracted Snort Community ruleset (optional)
# Fails if Snort rejects the configuration, or if the alerts do not match expected.txt.
set -euo pipefail

WORK=${WORK:-/work}
CONF=/etc/snort
OUT=/tmp/out
mkdir -p "$CONF/rules" "$OUT"
cp "$WORK/config/snort/snort_iot.lua" "$CONF/snort_iot.lua"
SNORT="snort --daq-dir /usr/local/lib/daq -c $CONF/snort_iot.lua"
fail=0

echo "=== $(snort -V | sed -n 2p) ==="

check_alerts() {   # $1 = label, $2 = strict (1: no alerts beyond the expected ones)
    local label=$1 strict=$2
    rm -rf "$OUT"/*
    $SNORT -r "$WORK/tests/out/test.pcap" -l "$OUT" -q
    tr -d ' \t' < "$OUT/alert_json.txt" > /tmp/alerts.norm 2>/dev/null || : > /tmp/alerts.norm
    local ok=1
    for sid in $(sort -u "$WORK/tests/out/expected.txt"); do
        local exp act
        exp=$(grep -c "^$sid\$" "$WORK/tests/out/expected.txt" || true)
        act=$(grep -c "\"sid\":$sid," /tmp/alerts.norm || true)
        if [ "$exp" != "$act" ]; then echo "  MISMATCH sid $sid: expected $exp alerts, got $act"; ok=0; else echo "  sid $sid: $act alerts (expected $exp)"; fi
    done
    local total_exp total_act
    total_exp=$(wc -l < "$WORK/tests/out/expected.txt"); total_act=$(wc -l < /tmp/alerts.norm)
    echo "  total alerts: $total_act (expected from our rules: $total_exp)"
    if [ "$total_act" != "$total_exp" ]; then
        echo "  extra alerts beyond our expected ones:"
        grep -v '"sid":100000[1-9],' /tmp/alerts.norm | sed 's/.*"msg":"\([^"]*\)".*/    \1/' | sort | uniq -c | sort -rn | head -10
        [ "$strict" = 1 ] && ok=0
    fi
    [ $ok = 1 ] && echo "RESULT $label: PASS" || { echo "RESULT $label: FAIL"; fail=1; }
}

echo; echo "=== Test 1: custom IoT rules only ==="
cp "$WORK/config/snort/iot.rules" "$CONF/rules/all.rules"
$SNORT -T 2>&1 | tee /tmp/validate1.txt | tail -12
grep -q "successfully validated" /tmp/validate1.txt || { echo "RESULT config validation: FAIL"; fail=1; }
check_alerts "custom rules" 1

if find /community -name '*.rules' 2>/dev/null | grep -q .; then
    echo; echo "=== Test 2: Snort Community ruleset + custom rules ==="
    find /community -name '*.rules' | sort | tee /tmp/community-files.txt
    cat "$WORK/config/snort/iot.rules" $(cat /tmp/community-files.txt) > "$CONF/rules/all.rules"
    $SNORT -T 2>&1 | tee /tmp/validate2.txt | tail -25
    grep -q "successfully validated" /tmp/validate2.txt || { echo "RESULT community validation: FAIL"; fail=1; }
    echo "--- rule counts ---"; grep -A8 "rule counts" /tmp/validate2.txt || true
    check_alerts "community + custom rules" 0
else
    echo "(no community rules mounted at /community: Test 2 skipped)"
fi

exit $fail
