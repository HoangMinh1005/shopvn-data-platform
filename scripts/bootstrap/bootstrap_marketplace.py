"""Pin the restored local SFTP public key via trusted Docker access; never reset credentials."""

import os
import subprocess
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
PLACEHOLDER_PREFIX = "replace-with-"
PIN_KEY = "SHOPVN_SFTP_HOST_KEY_SHA256"


def choose_sftp_container(names, override=None):
    """Pick the single running container of the Compose service `sftp`.

    Compose names containers `<project>-sftp-<n>`, and the project name depends on .env,
    so the name is resolved by the service label instead of a hard-coded name.
    """
    if override:
        return override
    names = [name for name in names if name]
    if len(names) != 1:
        raise ValueError(
            f"Expected exactly one running 'sftp' service container, found {len(names)}; "
            "set SHOPVN_SFTP_CONTAINER to choose one explicitly"
        )
    return names[0]


def find_sftp_container():
    listed = subprocess.check_output(
        [
            "docker",
            "ps",
            "--filter",
            "label=com.docker.compose.service=sftp",
            "--format",
            "{{.Names}}",
        ],
        text=True,
    )
    return choose_sftp_container(listed.splitlines(), os.environ.get("SHOPVN_SFTP_CONTAINER"))


def pin_decision(previous, fingerprint):
    """Return (action, value): 'keep' if already pinned, 'replace' for placeholders, 'append' if absent."""
    if previous and previous.startswith(PLACEHOLDER_PREFIX):
        return "replace", fingerprint
    if previous and previous != fingerprint:
        raise ValueError("Existing pin differs; review source replacement before explicit rotation")
    if previous:
        return "keep", previous
    return "append", fingerprint


def main():
    container = find_sftp_container()
    fingerprint = subprocess.check_output(
        [
            "docker",
            "exec",
            container,
            "ssh-keygen",
            "-lf",
            "/etc/ssh/ssh_host_ed25519_key.pub",
            "-E",
            "sha256",
        ],
        text=True,
    ).split()[1]
    path = ROOT / ".env"
    lines = path.read_text(encoding="utf-8").splitlines()
    existing = {
        key: value
        for key, value in (
            line.split("=", 1)
            for line in lines
            if "=" in line and not line.lstrip().startswith("#")
        )
    }
    action, value = pin_decision(existing.get(PIN_KEY), fingerprint)
    if action == "replace":
        lines = [
            f"{PIN_KEY}={value}" if line.startswith(f"{PIN_KEY}=") else line for line in lines
        ]
        path.write_text("\n".join(lines) + "\n", encoding="utf-8")
    elif action == "append":
        with path.open("a", encoding="utf-8") as stream:
            stream.write(f"\n{PIN_KEY}={value}\n")
    print("Local SFTP public key pinned; source/credentials unchanged")


if __name__ == "__main__":
    main()
