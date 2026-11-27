"""List drift policies and fetch their drifts one policy at a time."""

from __future__ import annotations

import argparse
import getpass
import os
import sys
from typing import Any
from urllib.parse import urlsplit

import requests
import urllib3

from pc_api_auth import COOKIE_REFRESH_SEC, get_cookie

POLICIES_PATH = "/securitycentral/v2/drift/policy"
DRIFTS_PATH = "/securitycentral/v2/drift/drifts"
PAGE_SIZE = 10
REQUEST_TIMEOUT = 60


def _request_with_cookie(
    session: requests.Session,
    method: str,
    url: str,
    *,
    base_url: str,
    username: str,
    password: str,
    **kwargs: Any,
) -> requests.Response:
    get_cookie(
        session,
        base_url,
        username,
        password,
        refresh_sec=COOKIE_REFRESH_SEC,
    )
    response = session.request(
        method,
        url,
        timeout=REQUEST_TIMEOUT,
        **kwargs,
    )
    response.raise_for_status()
    return response


def fetch_policies(
    session: requests.Session,
    base_url: str,
    username: str,
    password: str,
    project_id: str,
) -> list[dict[str, Any]]:
    response = _request_with_cookie(
        session,
        "POST",
        f"{base_url}{POLICIES_PATH}",
        base_url=base_url,
        username=username,
        password=password,
        params={"ncmProjectIds": project_id},
    )
    payload = response.json()
    if not isinstance(payload, dict) or not isinstance(payload.get("items"), list):
        raise ValueError("Policy response must contain an 'items' list")

    policies = payload["items"]
    if any(not isinstance(policy, dict) or not policy.get("id") for policy in policies):
        raise ValueError("Policy response contains an item without an id")
    return policies


def fetch_drifts_for_policy(
    session: requests.Session,
    base_url: str,
    username: str,
    password: str,
    policy_id: str,
    project_id: str,
    resource_group_ids: list[str],
) -> list[dict[str, Any]]:
    drifts: list[dict[str, Any]] = []
    offset = 0

    while True:
        response = _request_with_cookie(
            session,
            "POST",
            f"{base_url}{DRIFTS_PATH}",
            base_url=base_url,
            username=username,
            password=password,
            params={"limit": PAGE_SIZE, "offset": offset},
            json={
                "resourceGroupIds": resource_group_ids,
                "ncmProjectIds": [project_id],
                "filter": {"policyIds": [policy_id]},
                "sortBy": [{"key": "detectedAt", "order": "desc"}],
            },
        )
        payload = response.json()
        if not isinstance(payload, dict) or not isinstance(payload.get("items"), list):
            raise ValueError(
                f"Drift response for policy {policy_id} must contain an 'items' list"
            )

        page = payload["items"]
        if any(not isinstance(drift, dict) for drift in page):
            raise ValueError(f"Drift response for policy {policy_id} has an invalid item")

        total = payload.get("total")
        if isinstance(total, int) and total < 0:
            raise ValueError(f"Drift response for policy {policy_id} has invalid total")
        if not page:
            if isinstance(total, int) and offset < total:
                raise ValueError(
                    f"Drift response for policy {policy_id} ended before total {total}"
                )
            break

        drifts.extend(page)
        offset += len(page)
        if isinstance(total, int):
            if offset >= total:
                break
        elif len(page) < PAGE_SIZE:
            break

    return drifts


def _print_policy_drifts(
    policy: dict[str, Any],
    drifts: list[dict[str, Any]],
) -> None:
    policy_id = str(policy["id"])
    print(f"\nPolicy: {policy.get('name', '(unnamed)')} ({policy_id})")
    print(f"Drifts: {len(drifts)}")
    for drift in drifts:
        print(
            "  "
            f"id={drift.get('id', '')} "
            f"entity={drift.get('entityName', '')!r} "
            f"rule={drift.get('ruleName', '')!r} "
            f"severity={drift.get('severity', '')} "
            f"status={drift.get('status', '')}"
        )


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="List drift policies, then list drifts for each policy UUID."
    )
    parser.add_argument(
        "--base-url",
        default=os.environ.get("PC_BASE_URL"),
        help="HTTPS API origin (or set PC_BASE_URL)",
    )
    parser.add_argument(
        "--username",
        default=os.environ.get("PC_USERNAME"),
        help="API username (or set PC_USERNAME)",
    )
    parser.add_argument(
        "--project-id",
        default=os.environ.get("NCM_PROJECT_ID"),
        help="NCM project UUID (or set NCM_PROJECT_ID)",
    )
    parser.add_argument(
        "--resource-group-id",
        action="append",
        default=None,
        help="Resource-group UUID; repeat for multiple groups, or set "
        "NCM_RESOURCE_GROUP_IDS as a comma-separated list",
    )
    return parser.parse_args()


def main() -> int:
    args = parse_args()
    if not args.base_url:
        print("Error: provide --base-url or set PC_BASE_URL", file=sys.stderr)
        return 2
    if urlsplit(args.base_url).scheme != "https" or not urlsplit(args.base_url).netloc:
        print("Error: --base-url must be an HTTPS URL", file=sys.stderr)
        return 2
    if not args.project_id:
        print("Error: provide --project-id or set NCM_PROJECT_ID", file=sys.stderr)
        return 2

    resource_group_ids = args.resource_group_id
    if resource_group_ids is None:
        resource_group_ids = [
            value.strip()
            for value in os.environ.get("NCM_RESOURCE_GROUP_IDS", "").split(",")
            if value.strip()
        ]
    if not resource_group_ids:
        print(
            "Error: provide at least one --resource-group-id or set "
            "NCM_RESOURCE_GROUP_IDS",
            file=sys.stderr,
        )
        return 2

    username = args.username or input("API username: ").strip()
    password = os.environ.get("PC_PASSWORD") or getpass.getpass("API password: ")
    if not username or not password:
        print("Error: username and password are required", file=sys.stderr)
        return 2

    base_url = args.base_url.rstrip("/")
    urllib3.disable_warnings(urllib3.exceptions.InsecureRequestWarning)
    with requests.Session() as session:
        session.verify = False
        try:
            policies = fetch_policies(
                session,
                base_url,
                username,
                password,
                args.project_id,
            )
            print(f"Found {len(policies)} drift policy/policies:")
            for policy in policies:
                print(f"  {policy.get('name', '(unnamed)')} ({policy['id']})")

            for policy in policies:
                drifts = fetch_drifts_for_policy(
                    session,
                    base_url,
                    username,
                    password,
                    str(policy["id"]),
                    args.project_id,
                    resource_group_ids,
                )
                _print_policy_drifts(policy, drifts)
        except (requests.RequestException, ValueError) as error:
            print(f"Error: {error}", file=sys.stderr)
            return 1

    return 0


if __name__ == "__main__":
    raise SystemExit(main())
