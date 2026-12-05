#!/usr/bin/env python3
"""Create a new private Kbr SCRAM verifier file. Passwords are prompted on the terminal."""
import argparse
import base64
import getpass
import hashlib
import hmac
import json
import os
import secrets
from pathlib import Path


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("output", type=Path)
    parser.add_argument("usernames", nargs="+")
    args = parser.parse_args()
    if not all(args.usernames) or len(set(args.usernames)) != len(args.usernames):
        parser.error("usernames must be nonempty and unique")
    if any("," in name or "=" in name for name in args.usernames):
        parser.error("usernames cannot contain a comma or equals sign")
    entries = []
    for name in args.usernames:
        password = getpass.getpass(f"Password for {name}: ")
        if not password or password != getpass.getpass("Confirm password: "):
            parser.error("passwords must be nonempty and match")
        salt = secrets.token_bytes(32)
        iterations = 16384
        salted = hashlib.pbkdf2_hmac("sha256", password.encode("utf-8"), salt, iterations)
        client_key = hmac.digest(salted, b"Client Key", "sha256")
        server_key = hmac.digest(salted, b"Server Key", "sha256")
        entries.append({
            "username": name, "iterations": iterations,
            "salt": base64.b64encode(salt).decode("ascii"),
            "stored_key": base64.b64encode(hashlib.sha256(client_key).digest()).decode("ascii"),
            "server_key": base64.b64encode(server_key).decode("ascii"),
        })
    with os.fdopen(os.open(args.output, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600), "w") as out:
        json.dump(entries, out)
        out.write("\n")


if __name__ == "__main__":
    main()
