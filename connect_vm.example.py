"""Open an interactive VM SSH session in a new Windows CMD window."""

import os
from contextlib import contextmanager
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile

# SSH connection details: replace these placeholders.
username = "YOUR_USERNAME"
hostname = "YOUR_VM_IP_ADDRESS"
password = "YOUR_PASSWORD"
port = 22

# Set this to enable automatic password entry; leave blank for normal SSH login.


@contextmanager
def password_environment():
    """Provide a temporary askpass helper without putting the password in it."""
    if not password or password == "YOUR_PASSWORD":
        yield None
        return

    with tempfile.TemporaryDirectory(prefix="alphacube-ssh-") as directory:
        helper = Path(directory) / "askpass.cmd"
        helper.write_text(
            '@echo off\n"%ALPHACUBE_SSH_PYTHON%" "%ALPHACUBE_SSH_SCRIPT%" --askpass\n',
            encoding="ascii",
        )
        environment = os.environ.copy()
        environment.update({
            "SSH_ASKPASS": str(helper),
            "SSH_ASKPASS_REQUIRE": "force",
            "ALPHACUBE_SSH_PYTHON": sys.executable,
            "ALPHACUBE_SSH_SCRIPT": str(Path(__file__).resolve()),
            "ALPHACUBE_SSH_PASSWORD": password,
        })
        yield environment


def connect():
    if not hostname or not username or hostname == "YOUR_VM_IP_ADDRESS" or username == "YOUR_USERNAME":
        print("Edit hostname and username in connect_vm.py, then run it again.")
        return 1

    client = shutil.which("ssh.exe")
    if not client:
        print("Windows SSH client was not found. Enable the OpenSSH Client Windows feature.")
        return 1

    print(f"Connecting to {username}@{hostname} on port {port}...", flush=True)
    try:
        with password_environment() as environment:
            command = [client, "-t", "-p", str(port), "-l", username]
            if environment is not None:
                print("Using the configured password automatically.", flush=True)
                print("If the host key is unknown, connect manually once to verify it first.", flush=True)
                # Only password prompts use the helper; keep host verification enabled.
                command.extend([
                    "-o", "PreferredAuthentications=password",
                    "-o", "StrictHostKeyChecking=yes",
                    "-o", "NumberOfPasswordPrompts=1",
                ])
            else:
                print("Enter your SSH password when prompted; typed characters will not be shown.", flush=True)
            command.append(hostname)
            result = subprocess.call(command, env=environment)
    except OSError as error:
        print(f"Could not start Windows SSH: {error}")
        return 1
    print(f"\nSSH session ended with exit code {result}.")
    return result


def main():
    if "--askpass" in sys.argv[1:]:
        secret = os.environ.get("ALPHACUBE_SSH_PASSWORD")
        if secret is None:
            return 1
        sys.stdout.write(secret + "\n")
        return 0
    if os.name != "nt":
        print("This launcher is intended for Windows.")
        return 1
    if "--connect" in sys.argv[1:]:
        return connect()

    # Reopen this script inside CMD; /k keeps the window open after disconnecting.
    cmd = os.environ.get("ComSpec", r"C:\Windows\System32\cmd.exe")
    script = Path(__file__).resolve()
    command = f'"{cmd}" /d /v:off /k ""{sys.executable}" "{script}" --connect"'
    subprocess.Popen(command, creationflags=subprocess.CREATE_NEW_CONSOLE)
    return 0


if __name__ == "__main__":
    sys.exit(main())