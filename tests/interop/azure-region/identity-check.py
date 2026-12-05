#!/usr/bin/env python3
"""Wait for two container-scoped grants, then prove that each identity is denied the other."""
import argparse
import time

from azure.core.exceptions import HttpResponseError
from azure.identity import ManagedIdentityCredential
from azure.storage.blob import BlobServiceClient


def container(account, name, credential):
    return BlobServiceClient(
        account_url=f"https://{account}.blob.core.windows.net", credential=credential
    ).get_container_client(name)


def allowed(account, name, credential):
    target = container(account, name, credential)
    for attempt in range(30):
        try:
            target.get_container_properties()
            return
        except HttpResponseError as error:
            if error.status_code != 403 or attempt == 29:
                raise
            time.sleep(30)


def denied(account, name, credential):
    try:
        container(account, name, credential).get_container_properties()
    except HttpResponseError as error:
        if error.status_code == 403:
            return
        raise
    raise RuntimeError(f"Identity unexpectedly has access to container {name}")


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("account")
    parser.add_argument("system_container")
    parser.add_argument("user_container")
    parser.add_argument("user_client_id")
    args = parser.parse_args()
    system = ManagedIdentityCredential()
    user = ManagedIdentityCredential(client_id=args.user_client_id)
    allowed(args.account, args.system_container, system)
    allowed(args.account, args.user_container, user)
    denied(args.account, args.user_container, system)
    denied(args.account, args.system_container, user)
    print("IDENTITY_GATE system=own-only user=own-only")


if __name__ == "__main__":
    main()
