#!/bin/sh
RID="$1"
for role in uc1 uc2; do
  PID=$(cat "/tmp/${RID}_${role}.pid" 2>/dev/null)
  if [ -z "$PID" ] || ! kill -0 "$PID" 2>/dev/null; then
    echo "${role}_STATE=DEAD"
  else
    echo "${role}_STATE=ALIVE"
  fi
done
grep -E 'not found|Traceback|ModuleNotFoundError|ClassNotFoundException|AnalysisException|OutOfMemoryError|Exception in thread|BindException|ERROR StreamExecution' \
  "/tmp/${RID}_uc1.log" "/tmp/${RID}_uc2.log" 2>/dev/null | head -n 5