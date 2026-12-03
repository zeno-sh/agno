#!/usr/bin/env bash
# 公司私有 Skill 平台 /v1 员工网关无中断逐副本滚动更新脚本
#
# 流程（逐副本串行执行，默认 gateway-1 -> gateway-2）：
#   1. 预检 Compose/配置/鉴权令牌，并预先完成镜像构建（避免摘流后构建失败）；
#   2. 对目标副本触发 POST /internal/drain（携带 X-Internal-Token），使其 /readyz 返回 503 让 Nginx 摘流；
#   3. 轮询 GET /internal/status 直到 active_turns == 0（或达到最大等待秒数）；
#   4. 执行 docker compose -f docker-compose.prod.yml up -d --no-deps --build <service> 重建目标副本；
#   5. 轮询目标副本 /readyz 返回 200 并平滑重载 Nginx 上游解析，确认就绪后再切换下一个副本。

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROD_DIR="$(cd "${SCRIPT_DIR}/.." && pwd)"

COMPOSE_FILE="${COMPOSE_FILE:-${PROD_DIR}/docker-compose.prod.yml}"
CONFIG_FILE="${CONFIG_FILE:-${PROD_DIR}/config/prod.json}"
DRAIN_TIMEOUT="${DRAIN_TIMEOUT:-100}"
READY_TIMEOUT="${READY_TIMEOUT:-60}"
SETTLE_WAIT_SEC="${SETTLE_WAIT_SEC:-5}"
POLL_INTERVAL_SEC="${POLL_INTERVAL_SEC:-2}"
STRICT_DRAIN="${STRICT_DRAIN:-0}"
BUILD_IMAGES="${BUILD_IMAGES:-1}"
SKIP_PREBUILD="${SKIP_PREBUILD:-0}"

SERVICES=()

usage() {
  cat <<'EOF'
用法：rolling-deploy.sh [选项] [service ...]

无中断逐副本滚动升级 /v1 员工网关（默认依次更新 gateway-1 gateway-2）。

选项：
  --compose-file <path>   指定 docker-compose.prod.yml 路径（默认 production/docker-compose.prod.yml）
  --config <path>         指定生产配置文件路径（默认 production/config/prod.json，用于读取 internal_admin_token）
  --drain-timeout <sec>   等待 active_turns 归零的最大秒数（默认 100）
  --ready-timeout <sec>   重建后等待 /readyz 返回 200 的最大秒数（默认 60）
  --strict-drain          若等待超时后仍有活跃轮次，则中止发布（默认打印告警后由 stop_grace_period 兜底）
  --no-build              跳过镜像构建，直接使用现有镜像标签重建容器
  --skip-prebuild         跳过前置镜像预构建阶段（仍按需在单副本重建时执行 --build）
  -h, --help              显示此帮助信息

环境变量：
  INTERNAL_ADMIN_TOKEN    可选；若未设置则自动从 --config JSON 中的 internal_admin_token 读取
EOF
}

log() {
  printf '[rolling-deploy %s] %s\n' "$(date '+%H:%M:%S')" "$*"
}

die() {
  printf '[rolling-deploy %s] ERROR: %s\n' "$(date '+%H:%M:%S')" "$*" >&2
  exit 1
}

while [ $# -gt 0 ]; do
  case "$1" in
    --compose-file)
      [ $# -ge 2 ] || die "--compose-file 需要参数"
      COMPOSE_FILE="$2"
      shift 2
      ;;
    --config)
      [ $# -ge 2 ] || die "--config 需要参数"
      CONFIG_FILE="$2"
      shift 2
      ;;
    --drain-timeout)
      [ $# -ge 2 ] || die "--drain-timeout 需要参数"
      DRAIN_TIMEOUT="$2"
      shift 2
      ;;
    --ready-timeout)
      [ $# -ge 2 ] || die "--ready-timeout 需要参数"
      READY_TIMEOUT="$2"
      shift 2
      ;;
    --strict-drain)
      STRICT_DRAIN=1
      shift
      ;;
    --no-build)
      BUILD_IMAGES=0
      SKIP_PREBUILD=1
      shift
      ;;
    --skip-prebuild)
      SKIP_PREBUILD=1
      shift
      ;;
    -h|--help)
      usage
      exit 0
      ;;
    -*)
      die "未知参数：$1（使用 --help 查看用法）"
      ;;
    *)
      SERVICES+=("$1")
      shift
      ;;
  esac
done

if [ ${#SERVICES[@]} -eq 0 ]; then
  SERVICES=("gateway-1" "gateway-2")
fi

compose() {
  docker compose -f "$COMPOSE_FILE" "$@"
}

read_internal_token() {
  if [ -n "${INTERNAL_ADMIN_TOKEN:-}" ]; then
    printf '%s' "$INTERNAL_ADMIN_TOKEN"
    return 0
  fi
  if command -v python3 >/dev/null 2>&1; then
    python3 - "$CONFIG_FILE" <<'PY'
import json
import sys

with open(sys.argv[1], encoding="utf-8") as fh:
    data = json.load(fh)
if not isinstance(data, dict):
    raise SystemExit("配置文件根节点必须为 JSON 对象")
token = str(data.get("internal_admin_token") or "").strip()
print(token, end="")
PY
  elif command -v jq >/dev/null 2>&1; then
    jq -er '(.internal_admin_token // "")' "$CONFIG_FILE"
  else
    die "宿主机缺少 python3 或 jq，无法解析 ${CONFIG_FILE}"
  fi
}

is_service_running() {
  local svc="$1"
  compose ps --status running --services 2>/dev/null | grep -qx "$svc"
}

check_container_readyz() {
  local svc="$1"
  compose exec -T "$svc" curl -fsS -m 3 "http://127.0.0.1:7778/readyz" >/dev/null 2>&1
}

get_container_readyz_code() {
  local svc="$1"
  compose exec -T "$svc" curl -s -o /dev/null -w '%{http_code}' -m 3 "http://127.0.0.1:7778/readyz" 2>/dev/null || printf '000'
}

trigger_drain() {
  local svc="$1"
  local token="$2"
  local http_code
  if [ -n "$token" ]; then
    http_code="$(compose exec -T -e "INTERNAL_TOKEN=${token}" "$svc" \
      sh -c 'curl -s -o /dev/null -w "%{http_code}" -m 5 -X POST -H "X-Internal-Token: ${INTERNAL_TOKEN}" http://127.0.0.1:7778/internal/drain' 2>/dev/null || printf '000')"
  else
    http_code="$(compose exec -T "$svc" \
      curl -s -o /dev/null -w "%{http_code}" -m 5 -X POST "http://127.0.0.1:7778/internal/drain" 2>/dev/null || printf '000')"
  fi
  case "$http_code" in
    200|202|204)
      return 0
      ;;
    *)
      die "对 ${svc} 触发 POST /internal/drain 失败（HTTP ${http_code}），已中止滚动升级"
      ;;
  esac
}

query_active_turns() {
  local svc="$1"
  local token="$2"
  if [ -n "$token" ]; then
    compose exec -T -e "INTERNAL_TOKEN=${token}" "$svc" python3 - <<'PY'
import json
import os
import urllib.request

req = urllib.request.Request(
    "http://127.0.0.1:7778/internal/status",
    headers={"X-Internal-Token": os.environ["INTERNAL_TOKEN"]},
)
with urllib.request.urlopen(req, timeout=5) as resp:
    data = json.loads(resp.read().decode("utf-8"))
print(int(data.get("active_turns", 0)))
PY
  else
    compose exec -T "$svc" python3 - <<'PY'
import json
import urllib.request

with urllib.request.urlopen("http://127.0.0.1:7778/internal/status", timeout=5) as resp:
    data = json.loads(resp.read().decode("utf-8"))
print(int(data.get("active_turns", 0)))
PY
  fi
}

verify_peer_healthy_before_drain() {
  local target="$1"
  if [ ${#SERVICES[@]} -lt 2 ]; then
    return 0
  fi
  local peer
  for peer in "${SERVICES[@]}"; do
    if [ "$peer" = "$target" ]; then
      continue
    fi
    if is_service_running "$peer" && check_container_readyz "$peer"; then
      log "确认对端副本 ${peer} 处于就绪状态（/readyz 200），可安全摘流 ${target}"
      return 0
    fi
  done
  die "未检测到任何可用的健康对端副本，拒绝摘流 ${target} 以防服务中断"
}

reload_nginx_if_running() {
  if is_service_running "nginx"; then
    log "平滑重载 Nginx 上游解析（nginx -s reload，不中断活跃 SSE 连接）..."
    compose exec -T nginx nginx -s reload
  fi
}

# --- 步骤 1：校验镜像与配置就绪 ---
log "[1/5] 校验 Docker Compose 编排与生产配置..."
command -v docker >/dev/null 2>&1 || die "未找到 docker 命令"
docker compose version >/dev/null 2>&1 || die "未找到 docker compose 插件"
[ -f "$COMPOSE_FILE" ] || die "Compose 文件不存在：${COMPOSE_FILE}"
[ -f "$CONFIG_FILE" ] || die "生产配置文件不存在：${CONFIG_FILE}（请先从 config/prod.example.json 复制并填入凭据）"

compose config --quiet || die "Compose 编排校验失败：${COMPOSE_FILE}"
INTERNAL_TOKEN="$(read_internal_token)" || die "解析生产配置失败：${CONFIG_FILE}"
if [ -z "$INTERNAL_TOKEN" ]; then
  log "告警：${CONFIG_FILE} 未配置 internal_admin_token，将以无令牌模式请求容器内 /internal/*"
fi

if [ "$BUILD_IMAGES" = "1" ] && [ "$SKIP_PREBUILD" = "0" ]; then
  log "预构建网关镜像（确保构建失败时零影响在线副本）..."
  compose build "${SERVICES[@]}"
fi

# --- 逐副本无中断滚动更新 ---
for svc in "${SERVICES[@]}"; do
  log "================ 开始滚动更新副本：${svc} ================"

  if is_service_running "$svc"; then
    verify_peer_healthy_before_drain "$svc"

    # --- 步骤 2：触发优雅摘流 ---
    log "[2/5] 对 ${svc} 触发 POST /internal/drain，通知负载均衡摘流..."
    trigger_drain "$svc" "$INTERNAL_TOKEN"

    readyz_code="$(get_container_readyz_code "$svc")"
    log "      ${svc} 当前 /readyz HTTP 状态码：${readyz_code}（预期 503），等待 ${SETTLE_WAIT_SEC}s 让 Nginx 完成摘流..."
    sleep "$SETTLE_WAIT_SEC"

    # --- 步骤 3：等待在途轮次归零 ---
    log "[3/5] 轮询 ${svc} GET /internal/status 等待 active_turns 归零（上限 ${DRAIN_TIMEOUT}s）..."
    elapsed=0
    drained=0
    while [ "$elapsed" -le "$DRAIN_TIMEOUT" ]; do
      active_turns="$(query_active_turns "$svc" "$INTERNAL_TOKEN" 2>/dev/null || echo "-1")"
      if [ "$active_turns" = "0" ]; then
        log "      ${svc} 在途轮次已归零（active_turns=0，耗时 ${elapsed}s）"
        drained=1
        break
      fi
      log "      ${svc} 排空中：active_turns=${active_turns}（${elapsed}s/${DRAIN_TIMEOUT}s）"
      sleep "$POLL_INTERVAL_SEC"
      elapsed=$((elapsed + POLL_INTERVAL_SEC))
    done

    if [ "$drained" != "1" ]; then
      if [ "$STRICT_DRAIN" = "1" ]; then
        die "${svc} 在 ${DRAIN_TIMEOUT}s 内仍有在途轮次且已启用 --strict-drain，中止滚动更新"
      fi
      log "告警：${svc} 在 ${DRAIN_TIMEOUT}s 后仍有在途轮次，继续重建（容器 stop_grace_period=120s 兜底收尾）"
    fi
  else
    log "[2-3/5] 副本 ${svc} 当前未运行，跳过排空直接拉起新版本..."
  fi

  # --- 步骤 4：单副本无依赖重建（--force-recreate 确保仅改配置或 --no-build 时也真正重启容器并刷新文件挂载 inode） ---
  if [ "$BUILD_IMAGES" = "1" ]; then
    log "[4/5] 重建副本 ${svc}（docker compose up -d --no-deps --force-recreate --build ${svc}）..."
    compose up -d --no-deps --force-recreate --build "$svc"
  else
    log "[4/5] 重建副本 ${svc}（docker compose up -d --no-deps --force-recreate ${svc}）..."
    compose up -d --no-deps --force-recreate "$svc"
  fi

  # --- 步骤 5：等待目标副本 /readyz 返回 200 ---
  log "[5/5] 轮询 ${svc} GET /readyz 等待返回 200（上限 ${READY_TIMEOUT}s）..."
  ready_elapsed=0
  is_ready=0
  while [ "$ready_elapsed" -le "$READY_TIMEOUT" ]; do
    if check_container_readyz "$svc"; then
      log "      ${svc} 已就绪（/readyz 200，耗时 ${ready_elapsed}s）"
      is_ready=1
      break
    fi
    sleep "$POLL_INTERVAL_SEC"
    ready_elapsed=$((ready_elapsed + POLL_INTERVAL_SEC))
  done

  if [ "$is_ready" != "1" ]; then
    log "副本 ${svc} 未能在 ${READY_TIMEOUT}s 内通过 /readyz 检查，已中止后续副本更新。"
    log "请执行排障：docker compose -f ${COMPOSE_FILE} logs --tail=100 ${svc}"
    exit 1
  fi

  reload_nginx_if_running
  log "================ 副本 ${svc} 更新完成 ================"
done

log "全部副本滚动更新完成（${SERVICES[*]}），集群运行正常。"
