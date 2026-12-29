#!/usr/bin/env bash
# Compare software behavior only. This does not issue financial study receipts.
set -euo pipefail
umask 077
cd -- "$(dirname -- "$0")/.."
case "${1:-}" in
  --help) echo "Usage: $0 [--history]  (offline locked dependencies, git, jq, GNU sed)" ; exit 0 ;;
  ""|--history) ;;
  *) exit 2 ;;
esac
[[ $# -le 1 ]] || exit 2
export CARGO_TARGET_DIR="${CARGO_TARGET_DIR:-$HOME/.cache/quant/cargo-target}"
[[ "$CARGO_TARGET_DIR" == /* ]] || { echo 'Use an absolute target directory' >&2; exit 2; }
mkdir -p "$CARGO_TARGET_DIR"
export QUANTVIBE_TRADE_GATEWAY_BIN="${QUANTVIBE_TRADE_GATEWAY_BIN:-$CARGO_TARGET_DIR/debug/quantvibe-trade-gateway}"
[[ "$QUANTVIBE_TRADE_GATEWAY_BIN" == /* && -x "$QUANTVIBE_TRADE_GATEWAY_BIN" ]] || { echo "Set QUANTVIBE_TRADE_GATEWAY_BIN to the compiled gateway absolute path" >&2; exit 2; }
scratch="${XDG_CACHE_HOME:-$HOME/.cache}/quant/tmp"
mkdir -p "$scratch"
work=$(mktemp -d "$scratch/runtime.XXXXXXXX")
trap 'rm -rf -- "$work"' EXIT
export TMPDIR="$work"
export LC_ALL=C
live=5477f00de44ee4e2b22a67d1f125cff976c7ffc3
paper=41b250276e2b6362f7d3e86d8a38d5d1069e2fb0
reference=fbe943b77b9dcbc1fd9772d1dbd322dc1065447a
jq -r '.[] | select(.id|test("^(tactical|ownership)-(01[0-5]|prefix-001)$")) | [.id,.regression]|@tsv' \
  docs/studies/ledger.json > "$work/cases"
mapfile -t common < <(cut -f2 "$work/cases")
[[ ${#common[@]} == 14 ]]
journeys=(
  approvals_sha_ttl_408_pending_webhook_and_execution_guards
  alpaca_replace_order_dual_type_fields_after_validation_and_ownership
  gateway_kill_switch_orders_quotes_fills_and_submit_guards
  broker::alpaca::tests::canceled_order_requires_explicit_cumulative_fill
  broker::gateway::tests::canceled_order_requires_explicit_fill_on_both_wire_formats
  engine::recovery_tests::active_exit_capacity_retains_plans_until_verified_zero_fill_cancellation_e2e
  engine::recovery_tests::full_journal_keeps_oldest_ticket_and_rejects_racing_submission_e2e
  engine::recovery_tests::durable_intent_write_reports_io_failure_and_round_trips
  engine::recovery_tests::journal_and_gateway_failure_e2e_preserves_prior_order_and_releases_only_unsent
  engine::recovery_tests::unacknowledged_plan_is_ineligible_until_gateway_callback_e2e
  engine::recovery_tests::option_entries_require_fresh_chain_and_contract_at_receipt
  engine::submission_recovery::tests::orphaned_submission_rebinds_exact_order_and_exit_together
  exit_manager::coverage::tests::foreign_lot_cannot_resize_or_cover_a_new_entry
  approvals::tests::approval_freshness_includes_lock_and_broker_delay
  quantvibe_client::tests::local_uploads_never_use_ambient_proxies
  real_two_binary_e2e_gateway_and_agent_callbacks_replace_cross_guard_and_wash_sale
  p1_4_p1_5_approve_rechecks_real_side_sector_velocity_locks_and_shared_ledger
  multi_partial_fill_no_telemetry_idempotency_and_stage_b_approval_rationale_e2e
  approval_queue_hydrates_option_iv_delta_regime_and_ground_truth
  option_iv_ceiling_boundaries_missing_metadata_and_closing_exemption
  e2e_options_prehydration_prompt_adapters_dexter_grounding_and_graceful_404
  trade_gateway_protobuf_end_to_end_and_brk_b_formatting
  trade_gateway_multi_cycle_delayed_fill_preserves_ai_rationale_e2e
  gateway_account_fails_closed_on_unspecified_env_empty_status_and_preserves_zero_bp
  gateway_rejects_oversized_and_truncated_response_bodies
  exit_manager_upsize_adds_filled_qty_and_skips_gateway_or_manual_exits_and_short_sell
  exit_oco_upgrade_precheck_skips_cancel_on_bad_geometry_gateway_prefix_and_partial_fill
  scenario_2_and_3_signed_http_callback_hmac_auth_non_bracket_exit_and_gateway_armed_dedup
)

# Check the exact set. Cargo's successful exit on zero matching tests is insufficient.
run_suite() {
  local label=$1 dir=$2 status=0 expected=0
  local -a targets=(--lib) cases=("${common[@]}")
  local log="$work/$label.log"
  if [[ "$label" == candidate ]]; then
    targets+=(--test regime_policy_and_guardrails --test lever1_options_and_stale_entry_e2e
              --test web_ui_gateway_and_regressions --test broker_state_audit_regressions
              --test audit_policy_regressions --test auto_exit_and_resilience --test wash_sale_and_two_binary_e2e --test hardening_regressions)
    cases+=("${journeys[@]}")
  fi
  (cd "$dir" && touch src/lib.rs && cargo test --message-format=json-render-diagnostics --locked --offline --no-fail-fast "${targets[@]}" -- \
    --test-threads=1 --exact "${cases[@]}") > "$log" 2>&1 || status=$?
  # Archive timestamps may predate the cache. Verify the exact local build.
  if ! jq -Re --arg src "$(realpath "$dir/src/lib.rs")" '
      fromjson? | select(.reason == "compiler-artifact" and .target.src_path == $src
        and .profile.test == true and .fresh == false) | true' "$log" >/dev/null; then
    grep -v '^{' "$log" >&2 || true
    echo "Cannot verify a fresh build for $label" >&2
    return 1
  fi
  awk '$1=="test" && $3=="..." {print $2,$4}' "$log" | sort > "$work/results"
  if [[ "$label" == "$paper" || "$label" == "$live" ]]; then
    expected=101
    while read -r id name; do
      case "$label:$id" in
        "$live":tactical-010) echo "Incompatible on ${label:0:7}: $name" >&2 ;;
        *:*-013|"$paper":*-01[012]) echo "$name ok" ;;
        *) echo "$name FAILED" ;;
      esac
    done < "$work/cases" | sort > "$work/expected"
  else
    printf '%s ok\n' "${cases[@]}" | sort > "$work/expected"
  fi
  if [[ $status != "$expected" ]] || ! diff -u "$work/expected" "$work/results"; then
    grep -v '^{' "$log" >&2
    return 1
  fi
  if [[ "$label" == candidate ]]; then
    echo "candidate: ${#common[@]}/${#common[@]} shared probes, ${#journeys[@]}/${#journeys[@]} additional checks"
  else
    awk -v label="$label" '$2=="ok"{n++} END{print label,n "/" NR,"shared probes passed"}' "$work/results"
  fi
  cat "$work/results"
}

# Port only the frozen Rust test bodies. The two old revisions need test-only
# imports and one shared constant. Do not adapt their production implementations.
prepare_history() {
  local rev=$1 dest="$work/$1" source_dir="$work/$reference"
  local id test fn file f line
  mkdir "$dest"
  git archive "$rev" | tar -x -C "$dest"
  while read -r id test; do
    [[ "$rev:$id" == "$live:tactical-010" ]] && continue
    fn=${test##*::}
    case "$id" in
     tactical-010|tactical-014) file=engine;;
     ownership-010) file=mandate;;
     *-011|ownership-014|ownership-015) file=adapters/deterministic;;
     *-012) file=config;;
     tactical-013) file=quantvibe_client;;
     ownership-013) file=crowdsource_report_guard;;
     tactical-015) file=adapters/mod;;
     tactical-prefix-001) mkdir -p "$dest/src/adapters/tests"; cp "$source_dir/src/adapters/tests/prompt_order.rs" "$dest/src/adapters/tests/"; sed -i '/^mod tests {$/a\    mod prompt_order;' "$dest/src/adapters/mod.rs"; continue;;
     ownership-prefix-001) continue;;
     *)return 2;;
    esac
    f="$dest/src/$file.rs"
    if grep -q "fn $fn(" "$f";then continue;fi
    line=$(grep -n "fn $fn(" "$source_dir/src/$file.rs"|cut -d: -f1)
    sed -n "$((line-1)),/^    }$/p" "$source_dir/src/$file.rs" > "$dest/body"
    case "$file" in
    mandate) echo '#[cfg(test)] mod audit_tests { use super::*;' >> "$f";cat "$dest/body" >> "$f";echo '}' >> "$f";;
    crowdsource_report_guard) sed -i "/^mod guard_cuj_tests {/r $dest/body" "$f";;
    quantvibe_client) sed -i 's/^mod tests {/pub(crate) mod tests {/' "$f"; sed -i '1i\    pub(crate) static HTTPS_PROXY_ENV_TEST_LOCK: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());' "$dest/body"; sed -i "/mod tests {/r $dest/body" "$f";;
    *) sed -i "/^mod tests {/r $dest/body" "$f";;
    esac
  done < "$work/cases"
  sed -i '/^mod tests {/a\    const MAX_MULTI_SYMBOL_DETERMINISTIC_CITED_SYMBOLS: usize = 5;' "$dest/src/adapters/deterministic.rs"
  if [[ "$rev" == "$live" ]]; then
    sed -i '/^mod guard_cuj_tests {/a\    use super::build_http_client; use std::time::Duration;' "$dest/src/crowdsource_report_guard.rs"
  fi
}

if [[ "${1:-}" == --history ]]; then
  mkdir "$work/$reference"
  git archive "$reference" | tar -x -C "$work/$reference"
  cmp "$work/cases" <(jq -r '.[] | select(.id|test("^(tactical|ownership)-(01[0-5]|prefix-001)$")) | [.id,.regression]|@tsv' "$work/$reference/docs/studies/ledger.json")
  for rev in "$live" "$paper"; do
    prepare_history "$rev"
    run_suite "$rev" "$work/$rev"
  done
  run_suite "$reference" "$work/$reference"
fi
mkdir "$work/candidate"
git ls-files -z | tar --null -T - -cf - | tar -x -C "$work/candidate"
run_suite candidate "$work/candidate"
