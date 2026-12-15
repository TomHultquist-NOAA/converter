#!/usr/bin/env bash
# Shared case/cron gates.  The historical-case coordinator keeps the exclusive
# admission gate throughout a case, even during cooperative priority yields.
# Only explicitly configured urgent forecast/observation polls bypass that
# admission gate; all jobs still acquire the execution gate before writing.
# No lock files are removed or bypassed while an active writer is running.
_evu_priority_name() {
  case "${EVU_CRON_PRIORITY_KIND:-}" in regional|gfs|ai|obs) printf '%s' "$EVU_CRON_PRIORITY_KIND" ;; *) return 1 ;; esac
}
evu_priority_request() {
  local base="$1" kind="$2" path tmp
  case "$kind" in regional|gfs|ai|obs) ;; *) return 2 ;; esac
  path="$base/.priority_request_$kind"
  tmp="$path.$$.tmp"
  if printf '%s\n' "$(date +%s)" > "$tmp"; then mv -f -- "$tmp" "$path"; else rm -f -- "$tmp"; return 1; fi
}
# Clear a pending request only once this family actually owns its writer lock.
# This prevents a stale skipped-poll marker from triggering redundant fast work.
evu_priority_ack() {
  local base="$1" kind="$2"
  case "$kind" in regional|gfs|ai|obs) ;; *) return 2 ;; esac
  rm -f -- "$base/.priority_request_$kind"
}
evu_priority_requested() {
  local base="$1" kind="$2" stamp now ttl
  case "$kind" in regional|gfs|ai|obs) ;; *) return 1 ;; esac
  stamp=$(cat "$base/.priority_request_$kind" 2>/dev/null) || return 1
  [[ "$stamp" =~ ^[0-9]{9,12}$ ]] || return 1
  now=$(date +%s)
  ttl="${EVU_PRIORITY_REQUEST_TTL_SECONDS:-1800}"
  [[ "$ttl" =~ ^[0-9]+$ ]] || ttl=1800
  (( stamp <= now && now - stamp <= ttl ))
}
acquire_cron_case_gate() {
  local directory="$1" kind="" fast=0
  CRON_SKIP_REASON=""
  if [[ "${EVU_CASE_YIELD_ENABLED:-0}" == 1 && "${EVU_CRON_PRIORITY_FAST:-0}" == 1 ]]; then
    kind=$(_evu_priority_name) || { echo 'ERROR: invalid urgent cron kind' >&2; return 2; }
    fast=1
  fi
  if (( fast == 0 )); then
    exec 6>>"$directory/.case_startup.lock"
    if ! flock -n -s 6; then
      CRON_SKIP_REASON=case_startup_priority_lock_busy
      echo 'Cron skipped: historical case is waiting or running.'
      exec 6>&-
      return 1
    fi
  fi
  exec 7>>"$directory/.case_cron_gate.lock"
  if ! flock -n -s 7; then
    CRON_SKIP_REASON=case_execution_gate_busy
    echo 'Cron skipped: active case holds the execution gate.'
    if (( fast == 1 )); then evu_priority_request "$directory" "$kind" || true; fi
    exec 7>&-
    if (( fast == 0 )); then exec 6>&-; fi
    return 1
  fi
  if (( fast == 0 )); then flock -u 6; exec 6>&-; fi
  # The case owns the exclusive admission gate while yielding; the gate
  # opened here is shared and remains held until this cron shell exits.
  return 0
}
