#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
render() {
  env -i PATH="$PATH" HOME="$HOME" TRADE_GATEWAY_TOKEN=configuration-check-only "$@" \
    docker compose -p check -f "$file" --env-file /dev/null config --format json
}
for file in docker-compose.yml docker-compose.byoa.yml; do
  if render TRADE_GATEWAY_TOKEN= >/dev/null 2>&1; then
    echo "Accepted empty gateway token in $file" >&2
    exit 1
  fi
  config=$(render)
  if [[ -n "${EXPECTED_QUANT_AGENT_IMAGE:-}" ]]; then
    jq -e --arg expected "$EXPECTED_QUANT_AGENT_IMAGE" '.services["quant-agent"].image == $expected' <<<"$config"
  fi
  jq -e '.services["quant-agent"] as $a | .services["quantvibe-trade-gateway"] as $g |
    $a.build == null and $g.build == null and
    $a.environment.TRADE_GATEWAY_TOKEN == "configuration-check-only" and
    $a.environment.TRADE_GATEWAY_TOKEN == $g.environment.TRADE_GATEWAY_AUTH_TOKEN and
    $g.environment.QUANT_GATEWAY_ENVIRONMENT == "paper" and
    any($g.volumes[]; .source == "quant_gateway_state" and .target == "/var/lib/quantvibe-gateway")' <<<"$config"
  for name in quant-agent quantvibe-trade-gateway; do
    image=$(jq -r --arg name "$name" '.services[$name].image' <<<"$config")
    [[ $image =~ ^docker\.io/quantvibe/$name:sha-[0-9a-f]{7,40}@sha256:[0-9a-f]{64}$ ]]
    grep -Fq "${image%@*}" README.md
    grep -Fq "$image" docs/synology-nas-setup.md
  done
  render QUANT_AGENT_IMAGE=local/agent:approved TRADE_GATEWAY_IMAGE=local/gateway:approved |
    jq -e '.services["quant-agent"].image == "local/agent:approved" and
           .services["quantvibe-trade-gateway"].image == "local/gateway:approved"'
done

render_overlay() {
  env -i PATH="$PATH" HOME="$HOME" TRADE_GATEWAY_TOKEN=configuration-check-only \
    QUANTVIBE_SWARM_TOKEN=swarm-configuration-check "$@" docker compose -p check \
    -f docker-compose.byoa.yml -f docker-compose.swarm-acp.yml --env-file /dev/null config --format json
}
if render_overlay >/dev/null 2>&1; then
  echo "Accepted missing operator image" >&2
  exit 1
fi
render_overlay AGENT_ACP_IMAGE=local/agent-swarm-acp:operator |
  jq -e '.services["agent-acp"].image == "local/agent-swarm-acp:operator" and
         .services["quant-agent"].environment.QUANTVIBE_STRICT_SWARM_ONLY == "1"'
