#!/usr/bin/env bash
# Install the collector code and systemd definition, without starting/enabling it.
set -euo pipefail

if [[ $# != 1 || ! "$1" =~ ^[a-zA-Z_][a-zA-Z0-9_.-]*$ ]]; then
    echo "Usage: sudo bash $0 <existing-non-root-SSH-user>" >&2
    exit 2
fi
if [[ $(id -u) != 0 ]]; then
    echo "Installation needs elevated Linux filesystem permissions; use sudo." >&2
    exit 2
fi
collector_user=$1
if ! id "$collector_user" >/dev/null 2>&1 || [[ $(id -u "$collector_user") == 0 ]]; then
    echo "Choose the existing non-root VM SSH account used by the Windows downloader." >&2
    exit 2
fi
collector_group=$(id -gn "$collector_user")
repo=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd -P)
python=${PYTHON_BIN:-python3}
"$python" -c 'import sys; assert sys.version_info >= (3, 11), "Python >= 3.11 required"'
command -v systemctl >/dev/null
command -v systemd-analyze >/dev/null

prefix=/opt/futures-collector
etc=/etc/futures-collector
state=/var/lib/futures-collector
unit=/etc/systemd/system/futures-collector.service
if [[ -e "$prefix" || -L "$prefix" || -e "$unit" || -L "$unit" ]]; then
    echo "An installation already exists; refusing to overwrite code or systemd unit. Use the documented upgrade procedure." >&2
    exit 1
fi
if [[ -e "$etc" || -L "$etc" ]]; then
    echo "Configuration directory already exists; refusing to overwrite it." >&2
    exit 1
fi
if [[ -L "$state" || ( -e "$state" && ! -d "$state" ) ]]; then
    echo "State path is not a real directory." >&2
    exit 1
fi
if [[ -d "$state" && $(stat -c '%u' "$state") != $(id -u "$collector_user") ]]; then
    echo "Existing state directory has a different owner; refusing to recursively change it." >&2
    exit 1
fi

# Only copy source and requirements, never local prices, credentials, cached
# data, the old launchers' runtime state, or the Windows staging archive.
install -d -m 0755 "$prefix/app/get_futures_data" "$prefix/app/futures_reconcile" "$etc"
install -m 0644 "$repo"/get_futures_data/*.py "$prefix/app/get_futures_data/"
install -m 0644 "$repo"/futures_reconcile/*.py "$prefix/app/futures_reconcile/"
install -m 0644 "$repo/get_futures_data/requirements-collector.txt" "$prefix/app/get_futures_data/"
install -m 0644 "$repo/get_futures_data/collector.toml" "$etc/collector.toml"
"$python" -m venv "$prefix/venv"
"$prefix/venv/bin/python" -m pip install -r "$prefix/app/get_futures_data/requirements-collector.txt"
"$prefix/venv/bin/python" -B "$prefix/app/get_futures_data/futures_collector.py" --config "$etc/collector.toml" check-config
if [[ ! -d "$state" ]]; then
    install -d -m 0700 -o "$collector_user" -g "$collector_group" "$state"
fi
install -d -m 0700 -o "$collector_user" -g "$collector_group" "$state/rate-limits"
sed "s/@COLLECTOR_USER@/$collector_user/g" "$repo/deploy/futures-collector.service.in" > "$unit"
chmod 0644 "$unit"
systemd-analyze verify "$unit"
systemctl daemon-reload
echo "Installed only; service is NOT started or enabled. Verify and activate the complete migration, transfer it, run preflight --verify-snapshot, and follow deploy/README.md for cutover."
