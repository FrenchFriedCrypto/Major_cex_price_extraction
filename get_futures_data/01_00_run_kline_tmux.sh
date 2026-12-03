#!/usr/bin/env bash

# Launch the active futures collectors in separate detached tmux sessions.
# Run from any directory; paths are resolved relative to this script.

set -Eeuo pipefail


# =============================================================================
# Operator configuration
# These values can also be overridden through environment variables.
# =============================================================================

SESSION_PREFIX="${SESSION_PREFIX:-futures-klines}"

EXCHANGES=(
    "bybit"
    "mexc"
    "bitget"
)

SCRIPTS=(
    "01_futures_bybit.py"
    "01_futures_mexc.py"
    "01_futures_bitget.py"
)


# =============================================================================
# Resolved paths
# =============================================================================

SCRIPT_DIR="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_ROOT="$(cd -- "${SCRIPT_DIR}/.." && pwd)"
PYTHON_BIN="${PYTHON_BIN:-${PROJECT_ROOT}/.venv/bin/python}"
LOG_DIR="${LOG_DIR:-${PROJECT_ROOT}/logs/futures_klines}"


# =============================================================================
# Helpers
# =============================================================================

usage() {
    cat <<'EOF'
Usage:
  01_00_run_kline_tmux.sh start [all|bybit|mexc|bitget]
  01_00_run_kline_tmux.sh status [all|bybit|mexc|bitget]
  01_00_run_kline_tmux.sh attach <bybit|mexc|bitget>
  01_00_run_kline_tmux.sh logs <bybit|mexc|bitget>
  01_00_run_kline_tmux.sh stop [all|bybit|mexc|bitget]

Defaults:
  action: start
  target: all

Environment overrides:
  PYTHON_BIN=/path/to/python
  LOG_DIR=/path/to/logs
  SESSION_PREFIX=futures-klines
EOF
}


require_command() {
    local command_name="$1"
    if ! command -v "${command_name}" >/dev/null 2>&1; then
        echo "[ERROR] Required command not found: ${command_name}" >&2
        return 1
    fi
}


validate_python() {
    if [[ ! -x "${PYTHON_BIN}" ]]; then
        echo "[ERROR] Python executable not found: ${PYTHON_BIN}" >&2
        echo "Create the repository virtual environment or set PYTHON_BIN." >&2
        return 1
    fi
}


exchange_index() {
    local requested_exchange="$1"
    local index
    for index in "${!EXCHANGES[@]}"; do
        if [[ "${EXCHANGES[index]}" == "${requested_exchange}" ]]; then
            printf '%s\n' "${index}"
            return 0
        fi
    done
    echo "[ERROR] Unknown exchange: ${requested_exchange}" >&2
    return 1
}


session_name_for() {
    local exchange="$1"
    printf '%s-%s\n' "${SESSION_PREFIX}" "${exchange}"
}


session_exists() {
    local session_name="$1"
    tmux has-session -t "${session_name}" 2>/dev/null
}


pane_current_command() {
    local session_name="$1"
    tmux display-message -p -t "${session_name}:0.0" '#{pane_current_command}'
}


collector_is_running() {
    local session_name="$1"
    local pane_command
    local python_command

    pane_command="$(pane_current_command "${session_name}")"
    python_command="$(basename -- "${PYTHON_BIN}")"
    [[ "${pane_command}" == "${python_command}" || "${pane_command}" == python* ]]
}


run_for_target() {
    local target="$1"
    local callback="$2"
    local index

    if [[ "${target}" == "all" ]]; then
        for index in "${!EXCHANGES[@]}"; do
            "${callback}" "${index}"
        done
        return
    fi

    index="$(exchange_index "${target}")"
    "${callback}" "${index}"
}


# =============================================================================
# Session actions
# =============================================================================

start_one() {
    local index="$1"
    local exchange="${EXCHANGES[index]}"
    local script_path="${SCRIPT_DIR}/${SCRIPTS[index]}"
    local session_name
    local log_file="${LOG_DIR}/${exchange}.log"
    local log_command
    local launch_command

    session_name="$(session_name_for "${exchange}")"
    if [[ ! -f "${script_path}" ]]; then
        echo "[ERROR] Collector not found: ${script_path}" >&2
        return 1
    fi
    if session_exists "${session_name}" && collector_is_running "${session_name}"; then
        echo "[SKIP] ${exchange}: collector is already running (${session_name})."
        return
    fi

    mkdir -p "${LOG_DIR}"
    printf '\n[%s] Starting %s in %s\n' \
        "$(date --iso-8601=seconds)" "${exchange}" "${session_name}" >>"${log_file}"

    if session_exists "${session_name}"; then
        echo "[RESTARTING] ${exchange}: reusing idle session ${session_name}."
    else
        tmux new-session -d -s "${session_name}" -c "${PROJECT_ROOT}"
    fi

    # Keep pane output visible while also appending it to a persistent log.
    printf -v log_command 'cat >> %q' "${log_file}"
    tmux pipe-pane -o -t "${session_name}:0.0" "${log_command}"

    printf -v launch_command '%q -u %q' "${PYTHON_BIN}" "${script_path}"
    tmux send-keys -t "${session_name}:0.0" "${launch_command}" Enter

    echo "[STARTED] ${exchange}: ${session_name}"
    echo "          log: ${log_file}"
}


status_one() {
    local index="$1"
    local exchange="${EXCHANGES[index]}"
    local session_name
    local pane_command

    session_name="$(session_name_for "${exchange}")"
    if session_exists "${session_name}"; then
        pane_command="$(pane_current_command "${session_name}")"
        if collector_is_running "${session_name}"; then
            echo "[RUNNING] ${exchange}: ${session_name} (pane: ${pane_command})"
        else
            echo "[IDLE] ${exchange}: ${session_name} (pane: ${pane_command})"
        fi
    else
        echo "[STOPPED] ${exchange}: ${session_name}"
    fi
}


stop_one() {
    local index="$1"
    local exchange="${EXCHANGES[index]}"
    local session_name

    session_name="$(session_name_for "${exchange}")"
    if session_exists "${session_name}"; then
        tmux kill-session -t "${session_name}"
        echo "[STOPPED] ${exchange}: ${session_name}"
    else
        echo "[SKIP] ${exchange}: no tmux session named ${session_name}."
    fi
}


attach_one() {
    local index="$1"
    local exchange="${EXCHANGES[index]}"
    local session_name

    session_name="$(session_name_for "${exchange}")"
    if ! session_exists "${session_name}"; then
        echo "[ERROR] Session is not running: ${session_name}" >&2
        return 1
    fi
    exec tmux attach-session -t "${session_name}"
}


logs_one() {
    local index="$1"
    local exchange="${EXCHANGES[index]}"
    local log_file="${LOG_DIR}/${exchange}.log"

    if [[ ! -f "${log_file}" ]]; then
        echo "[ERROR] Log does not exist yet: ${log_file}" >&2
        return 1
    fi
    exec tail -n 100 -F "${log_file}"
}


# =============================================================================
# Command dispatch
# =============================================================================

main() {
    local action="${1:-start}"
    local target="${2:-all}"

    case "${action}" in
        start)
            require_command tmux
            validate_python
            run_for_target "${target}" start_one
            echo
            run_for_target "${target}" status_one
            ;;
        status)
            require_command tmux
            run_for_target "${target}" status_one
            ;;
        stop)
            require_command tmux
            run_for_target "${target}" stop_one
            ;;
        attach)
            require_command tmux
            if [[ "${target}" == "all" ]]; then
                echo "[ERROR] attach requires one exchange name." >&2
                usage
                return 2
            fi
            run_for_target "${target}" attach_one
            ;;
        logs)
            if [[ "${target}" == "all" ]]; then
                echo "[ERROR] logs requires one exchange name." >&2
                usage
                return 2
            fi
            run_for_target "${target}" logs_one
            ;;
        help|-h|--help)
            usage
            ;;
        *)
            echo "[ERROR] Unknown action: ${action}" >&2
            usage
            return 2
            ;;
    esac
}


main "$@"
