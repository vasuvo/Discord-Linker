#!/usr/bin/env bash
# Usage: bash tools/conntest/run.sh <scenario> [plugin jar]
# Scenarios: freeze-chat, freeze-idle, reset, freeze-long (see Harness.java). Needs node (npm install here once),
# python and a JDK. Prints the plugin's and the fake bot's lines merged in time order.
set -euo pipefail
here="$(cd "$(dirname "$0")" && pwd)"
scenario="$1"
jar="${2:-$(ls "$here"/../../versions/1.12.2-spigot/build/libs/discordlinker-*-spigot.jar | grep atdisc | tail -1)}"
gson="$(find ~/.gradle/caches/modules-2 -name 'gson-2.10.1.jar' | head -1)"
guava="$(find ~/.gradle/caches/modules-2 -name 'guava-3*-jre.jar' | head -1)"  # Paper provides both at runtime
out="$here/out/$scenario-$(basename "$jar" .jar)"; mkdir -p "$out"
sep=":"; winpath() { printf '%s' "$1"; }
if command -v cygpath >/dev/null; then sep=";"; winpath() { cygpath -w "$1"; }; fi
jar="$(winpath "$jar")"; gson="$(winpath "$gson")$sep$(winpath "$guava")"
javac -nowarn -d "$out" -cp "$jar$sep$gson" "$here/Harness.java" 2>&1 | grep -v '^Note:' || true
botport=$((4800 + RANDOM % 100)); proxyport=$((botport + 100))
node "$here/fakebot.mjs" "$botport" > "$out/bot.log" 2>&1 & bot=$!
python -u "$here/proxy.py" "$proxyport" "$botport" "$out/control" > "$out/proxy.log" 2>&1 & proxy=$!
trap 'kill $bot $proxy 2>/dev/null || true' EXIT
sleep 1.5
java -cp "$jar$sep$gson$sep$(winpath "$out")" Harness "$proxyport" "$(winpath "$out/control")" "$scenario" > "$out/plugin.log" 2>&1 || true
sort -s -k1,1 "$out/plugin.log" "$out/bot.log" | grep -v 'listening on'
