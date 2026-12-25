#!/bin/sh
# usage: report.sh <task> <ok|warn|fail> <body>
# POST to local connector report endpoint; queueing handled by connector.
curl -s -m 5 -X POST -H 'Content-Type: application/json' \
  -d "{\"task\":\"$1\",\"level\":\"$2\",\"body\":\"$3\"}" \
  "http://127.0.0.1:${REPORT_PORT:-18790}/report"
echo
