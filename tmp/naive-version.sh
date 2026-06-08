you proposed:
nohup bash -c '
  while true; do
    echo "--- adb logcat started $(date) ---" >> /Users/michael/git/7-segment-screen-clock-web/tmp/logcat-live.txt
    adb logcat -v time >> /Users/michael/git/7-segment-screen-clock-web/tmp/logcat-live.txt
    sleep 3  # wait before reconnect attempt
  done
' &>/dev/null &
echo "Logcat daemon PID: $!"
