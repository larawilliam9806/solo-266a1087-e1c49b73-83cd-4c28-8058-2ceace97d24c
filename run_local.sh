#!/usr/bin/env bash
# 不用 docker 时的本地等价启动：两个实例 + 一个编排器。
# 用法： ./run_local.sh
set -euo pipefail
cd "$(dirname "$0")"

PYTHON="${PYTHON:-python3}"
export PYTHONPATH="$PWD${PYTHONPATH:+:$PYTHONPATH}"

cleanup() {
  kill "${PIDS[@]}" 2>/dev/null || true
}
trap cleanup EXIT

INSTANCE_NAME=instance-a INSTANCE_GENERATION=1 \
  "$PYTHON" -m uvicorn app.instance:app --host 127.0.0.1 --port 8101 &
PIDS+=($!)
INSTANCE_NAME=instance-b INSTANCE_GENERATION=1 \
  "$PYTHON" -m uvicorn app.instance:app --host 127.0.0.1 --port 8102 &
PIDS+=($!)
INSTANCE_BASE_URLS="http://127.0.0.1:8101,http://127.0.0.1:8102" \
SAMPLE_INTERVAL=2 DRAIN_POLL_INTERVAL=0.1 \
  "$PYTHON" -m uvicorn app.coordinator:app --host 127.0.0.1 --port 8000 &
PIDS+=($!)

cat <<'EOF'
服务已启动：
  演练页       http://127.0.0.1:8000/
  编排器指标   http://127.0.0.1:8000/metrics
  实例 A       http://127.0.0.1:8101/metrics
  实例 B       http://127.0.0.1:8102/metrics
按 Ctrl+C 停止全部进程。
EOF
wait
