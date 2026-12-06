#!/bin/bash
# Summarise what Snort wrote to alert_json.txt: one line per rule, with its count.
F=${1:-/var/log/snort/alert_json.txt}
echo "alerts written: $(wc -l < "$F")"
echo "--- by rule: count | gid:sid | message | classification | protocol | destination port ---"
sed -E 's/.*"sid" : ([0-9]+), "gid" : ([0-9]+), "rev" : [0-9]+, "msg" : "([^"]*)", "class" : "([^"]*)", "priority" : [0-9]+, "proto" : "([^"]*)", "src_ap" : "[^"]*", "dst_ap" : "[^"]*:([0-9]+)".*/\2:\1 | \3 | \4 | \5 | dst port \6/' "$F" | sort | uniq -c | sort -rn | head -40
echo "--- first 5 alerts without a classification (full lines) ---"
grep '"class" : "none"' "$F" | head -5
