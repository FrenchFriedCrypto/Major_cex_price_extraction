#!/usr/bin/env bash
# Install the systemd definition against this checkout, without starting/enabling it.
set -euo pipefail

if [[ $# != 1 || ! "$1" =~ ^[a-zA-Z_][a-zA-Z0-9_.-]*$ ]]; then
    echo "Usage: sudo bash $0 <existing-non-root-SSH-user>" >&2
    exit 2
fi
if [[ $(id -u) != 0 ]]; then
    echo "Installation needs sudo for the systemd unit." >&2
    exit 2
fi
collector_user=$1
if ! id "$collector_user" >/dev/null 2>&1 || [[ $(id -u "$collector_user") == 0 ]]; then
    echo "Choose the existing non-root VM SSH account used by the Windows downloader." >&2
    exit 2
fi
collector_group=$(id -gn "$collector_user")
repo=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd -P)
# Restrict substitution to literal systemd paths; quoted unit paths allow spaces.
if [[ ! "$repo" =~ ^/[a-zA-Z0-9._/\ -]+$ ]]; then
    echo "Use a checkout path containing only letters, numbers, spaces, dots, underscores, slashes and hyphens." >&2
    exit 2
fi
python=${PYTHON_BIN:-python3}
command -v systemctl >/dev/null
command -v systemd-analyze >/dev/null
command -v runuser >/dev/null
runuser -u "$collector_user" -- "$python" -c 'import sys; assert sys.version_info >= (3, 11), "Python >= 3.11 required"'

unit=/etc/systemd/system/futures-collector.service
venv="$repo/.venv"
state="$repo/data"
rate="$repo/.futures_rate_limits"
if [[ -e "$unit" || -L "$unit" ]]; then
    echo "An installation already exists; refusing to replace its systemd unit. Follow the documented upgrade procedure." >&2
    exit 1
fi
if [[ $(stat -c '%u' "$repo") != $(id -u "$collector_user") ]]; then
    echo "The checkout must belong to the existing SSH/collector user; refusing to change ownership." >&2
    exit 1
fi
for directory in "$state" "$rate" "$venv" "$state/collector"; do
    if [[ -L "$directory" || ( -e "$directory" && ! -d "$directory" ) ]]; then
        echo "Not a real directory: $directory" >&2
        exit 1
    fi
    if [[ -d "$directory" && $(stat -c '%u' "$directory") != $(id -u "$collector_user") ]]; then
        echo "Directory belongs to another user: $directory" >&2
        exit 1
    fi
done

# No root-owned data/venv, no source copying, no download or migration.
for directory in "$state" "$rate"; do
    if [[ ! -d "$directory" ]]; then
        install -d -m 0700 -o "$collector_user" -g "$collector_group" "$directory"
    fi
done
if [[ ! -e "$venv" ]]; then
    runuser -u "$collector_user" -- "$python" -m venv "$venv"
fi
if [[ ! -x "$venv/bin/python" ]]; then
    echo "$venv is not a usable Linux virtual environment; create a fresh one without overwriting existing files." >&2
    exit 1
fi
runuser -u "$collector_user" -- "$venv/bin/python" -m pip install --no-cache-dir -r "$repo/get_futures_data/requirements-collector.txt"
runuser -u "$collector_user" -- "$venv/bin/python" -B "$repo/get_futures_data/futures_collector.py" --config "$repo/get_futures_data/collector.toml" check-config

sed -e "s|@COLLECTOR_USER@|$collector_user|g" -e "s|@REPO@|$repo|g" "$repo/deploy/futures-collector.service.in" > "$unit"
chmod 0644 "$unit"
systemd-analyze verify "$unit"
systemctl daemon-reload
echo "Installed only; service is NOT started or enabled. Data and rate state stay in $repo. Verify/activate/transfer the baseline into $repo/data/collector and follow deploy/README.md."
