#!/bin/bash
# Run inside the DPI container when something failed: what is running, and what Snort says.
echo "--- processes (comm / argv0) ---"
for p in /proc/[0-9]*; do
    echo "$(basename "$p") comm=$(cat "$p/comm" 2>/dev/null) argv0=$(tr '\0' ' ' < "$p/cmdline" 2>/dev/null | cut -c1-70)"
done
echo "--- /var/log/snort ---"; ls -l /var/log/snort
echo "--- snort.out (tail) ---"; tail -8 /var/log/snort/snort.out
echo "--- /proc/net/packet ---"; cat /proc/net/packet
for path in /ready /health; do
    echo "--- GET $path on port 8010 ---"
    exec 3<>/dev/tcp/127.0.0.1/8010 && printf 'GET %s HTTP/1.0\r\n\r\n' "$path" >&3 && cat <&3; exec 3>&-
    echo
done
