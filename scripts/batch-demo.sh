#!/usr/bin/env bash
# 批量取组端到端演示：共享目标去重、按字节上限分页、超限重试、换卷冲突。
#
# 用法：
#   ./scripts/batch-demo.sh                 # 自建模拟卷并起 uvicorn，跑完收尾
#   BASE_URL=http://localhost:8000 ./scripts/batch-demo.sh   # 复用已运行服务
#
# 依赖：curl、python3；服务端代码在 app/（FastAPI）。
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
VOLUME_ROOT="${CONFIG_VOLUME_ROOT:-/tmp/inspection-batch-demo}"
BASE_URL="${BASE_URL:-http://127.0.0.1:8000}"
PYTHON="${PYTHON:-python3}"

section() { printf '\n========== %s ==========\n' "$*"; }
post() { curl -sS -X POST "${BASE_URL}/groups/batch" -H 'Content-Type: application/json' -d "$1"; }

SERVER_PID=""
cleanup() {
  if [[ -n "${SERVER_PID}" ]]; then
    kill "${SERVER_PID}" 2>/dev/null || true
  fi
}
trap cleanup EXIT

if ! curl -sS -m 2 "${BASE_URL}/health" >/dev/null 2>&1; then
  section "0. 初始化模拟投射卷并启动服务"
  rm -rf "${VOLUME_ROOT}"
  "${PYTHON}" -I "${ROOT_DIR}/scripts/kube_sim.py" --root "${VOLUME_ROOT}" init >/dev/null
  CONFIG_VOLUME_ROOT="${VOLUME_ROOT}" \
    "${PYTHON}" -m uvicorn app.main:app --host 127.0.0.1 --port 8000 \
    >/tmp/inspection-batch-demo.log 2>&1 &
  SERVER_PID=$!
  until curl -sS -m 1 "${BASE_URL}/health" >/dev/null 2>&1; do sleep 0.3; done
  echo "服务已启动，pid=${SERVER_PID}"
else
  echo "检测到服务已在运行，直接复用: ${BASE_URL}"
fi

section "1. 共享目标去重：两组一起取，每个目标 ID 只出一份地址/超时"
post '{"groups":["db-inspection","network-inspection"],"max_bytes":10000}' \
  | "${PYTHON}" -m json.tool

section "2. 超限重试：上限小到连第一组都装不下 -> 413 报组名，附 retry_cursor"
OVERSIZE=$(post '{"groups":["db-inspection","network-inspection"],"max_bytes":100}')
echo "${OVERSIZE}" | "${PYTHON}" -m json.tool
RETRY_CURSOR=$(echo "${OVERSIZE}" | "${PYTHON}" -c 'import sys,json;print(json.load(sys.stdin)["detail"]["retry_cursor"])')

section "3. 调高上限，用 retry_cursor 从原处续取成功"
post "{\"cursor\":\"${RETRY_CURSOR}\",\"max_bytes\":10000}" \
  | "${PYTHON}" -c 'import sys,json;b=json.load(sys.stdin);print("groups:",[g["group"] for g in b["groups"]]);print("targets:",list(b["targets"]));print("done:",b["done"])'

section "4. 分页续取：小上限逐批取，游标沿用首批名单"
FIRST=$(post '{"groups":["db-inspection","network-inspection"],"max_bytes":400}')
echo "首批: $(echo "${FIRST}" | "${PYTHON}" -c 'import sys,json;b=json.load(sys.stdin);print([g["group"] for g in b["groups"]],"payload_bytes=",b["payload_bytes"])')"
CURSOR=$(echo "${FIRST}" | "${PYTHON}" -c 'import sys,json;print(json.load(sys.stdin)["next_cursor"])')
echo "续取: $(post "{\"cursor\":\"${CURSOR}\",\"max_bytes\":10000}" \
  | "${PYTHON}" -c 'import sys,json;b=json.load(sys.stdin);print([g["group"] for g in b["groups"]],"done=",b["done"])')"

section "5. 换卷后续取：先发一批留游标，再原子换版并重读"
PAGED=$(post '{"groups":["db-inspection","network-inspection"],"max_bytes":400}')
OLD_CURSOR=$(echo "${PAGED}" | "${PYTHON}" -c 'import sys,json;print(json.load(sys.stdin)["next_cursor"])')
"${PYTHON}" -I "${ROOT_DIR}/scripts/kube_sim.py" --root "${VOLUME_ROOT}" publish v2 >/dev/null
curl -sS -X POST "${BASE_URL}/admin/reload" \
  | "${PYTHON}" -c 'import sys,json;print("重读生效版本:",json.load(sys.stdin)["version"])'

section "6. 旧游标续取 -> 409 snapshot_changed，提示从头取"
post "{\"cursor\":\"${OLD_CURSOR}\",\"max_bytes\":10000}" \
  -w '\n(HTTP %{http_code})\n' | "${PYTHON}" -c 'import sys; d=sys.stdin.read(); print(d.strip())' || true

section "7. 重读失败不影响续取：换入坏投射，生效快照不变，游标仍可用"
"${PYTHON}" -I "${ROOT_DIR}/scripts/kube_sim.py" --root "${VOLUME_ROOT}" bad-swap >/dev/null
curl -sS -o /dev/null -w '坏投载重读 HTTP %{http_code}（422 = 已拒绝，旧配置保留）\n' \
  -X POST "${BASE_URL}/admin/reload"
NEW_PAGED=$(post '{"groups":["db-inspection","network-inspection","cache-inspection"],"max_bytes":400}')
NEW_CURSOR=$(echo "${NEW_PAGED}" | "${PYTHON}" -c 'import sys,json;print(json.load(sys.stdin)["next_cursor"])')
post "{\"cursor\":\"${NEW_CURSOR}\",\"max_bytes\":10000}" \
  | "${PYTHON}" -c 'import sys,json;b=json.load(sys.stdin);print("续取 groups:",[g["group"] for g in b["groups"]],"done=",b["done"])'

section "演示完成"
