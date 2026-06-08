#!/usr/bin/env bash

set -euo pipefail

port=5555

source $(dirname "$0")/../hosts.sh

for host in "${hosts[@]}"; do
	serial="${host}:${port}"

	if adb devices | awk '$2 == "device" { print $1 }' | grep -Fxq "${serial}"; then
		echo "Skipping ${host}: adb already connected"
	else
		adb connect "${serial}"
	fi

	# Reuse host name in window title so we can detect existing sessions.
	if pgrep -f "scrcpy.*--window-title ${host}" >/dev/null; then
		echo "Skipping ${host}: scrcpy already running"
		continue
	fi

	scrcpy -s "${serial}" --window-title "${host}" &
done
