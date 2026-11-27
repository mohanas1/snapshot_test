"""List custom drift rules and delete them sequentially after confirmation."""

from __future__ import annotations

import argparse
import getpass
import os
import sys
from typing import Any
from urllib.parse import quote, urlsplit

import requests
import urllib3

BASE = "https://ncm.services.nconprem-10-122-27-240.nxncm.com/securitycentral"
DRIFT_LIST_PATH = "/securitycentral/v2/drift/rule/filtered"
DRIFT_DELETE_PATH = "/securitycentral/v2/drift/rule"
USERNAME = "admin"
PASSWORD = "Ncqa@ntnx.248"
PAGE_SIZE = 10
REQUEST_TIMEOUT = 60


def fetch_drift_rules(
    session: requests.Session,
    base_url: str,
    username: str,
    password: str,
) -> list[dict[str, Any]]:
    """Fetch every page of custom drift rules before any deletion begins."""
    rules: list[dict[str, Any]] = []
    offset = 0

    while True:
        get_cookie(
            session,
            base_url,
            username,
            password,
            refresh_sec=COOKIE_REFRESH_SEC,
        )
        response = session.post(
            f"{base_url}{DRIFT_LIST_PATH}",
            params={"limit": PAGE_SIZE, "offset": offset},
            json={"searchExpression": "", "ruleTypes": ["CUSTOM"]},
            timeout=REQUEST_TIMEOUT,
        )
        response.raise_for_status()
        payload = response.json()
        if not isinstance(payload, dict) or not isinstance(payload.get("items"), list):
            raise ValueError("Drift list response must contain an 'items' list")

        page = payload["items"]
        if not page:
            break
        if any(not isinstance(rule, dict) or not rule.get("id") for rule in page):
            raise ValueError("Drift list response contains an item without an id")

        rules.extend(page)
        offset += len(page)
        count = payload.get("count")
        if isinstance(count, int) and offset >= count:
            break

    return rules


def delete_drift_rule(
    session: requests.Session,
    base_url: str,
    username: str,
    password: str,
    rule_id: str,
) -> int:
    """Delete one drift rule and return the HTTP status code."""
    get_cookie(
        session,
        base_url,
        username,
        password,
        refresh_sec=COOKIE_REFRESH_SEC,
    )
    response = session.delete(
        f"{base_url}{DRIFT_DELETE_PATH}/{quote(rule_id, safe='')}",
        timeout=REQUEST_TIMEOUT,
    )
    response.raise_for_status()
    return response.status_code


def main() -> int:


    base_url = args.base_url.rstrip("/")
    urllib3.disable_warnings(urllib3.exceptions.InsecureRequestWarning)

    with requests.Session() as session:
        session.verify = False
        try:
            rules = fetch_drift_rules(session, base_url, USERNAME, PASSWORD)
            if not rules:
                print("No custom drift rules found.")
                return 0

            print(f"Found {len(rules)} custom drift rule(s):")
            for rule in rules:
                name = str(rule.get("name", ""))
                severity = str(rule.get("severity", ""))
                print(f"  {rule['id']}  {name!r}  severity={severity}")

            confirmation = input(
                f"Type DELETE to delete these {len(rules)} rules one by one: "
            )
            if confirmation != "DELETE":
                print("No rules were deleted.")
                return 0

            for index, rule in enumerate(rules, start=1):
                rule_id = str(rule["id"])
                status = delete_drift_rule(
                    session, base_url, username, password, rule_id
                )
                print(
                    f"[{index}/{len(rules)}] Deleted {rule_id} "
                    f"(HTTP {status})"
                )
        except (requests.RequestException, ValueError) as error:
            print(f"Error: {error}", file=sys.stderr)
            return 1

    return 0


if __name__ == "__main__":
    raise SystemExit(main())
