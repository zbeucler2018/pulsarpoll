#!/usr/bin/env python3
from __future__ import annotations
import argparse
import logging
from dataclasses import dataclass
from typing import Optional, List
import requests


def configure_logging(level: str) -> None:
    level_obj = getattr(logging, level.upper(), None)
    if not isinstance(level_obj, int):
        raise ValueError(f"Invalid log level: {level}")
    logging.basicConfig(level=level_obj, format="%(message)s")


log = logging.getLogger("pulsarls")


@dataclass
class PulsarLsConfig:
    admin_url: str
    subcommand: str
    tenant: Optional[str]
    namespace: Optional[str]
    token: Optional[str]
    token_file: Optional[str]
    log_level: str

    @property
    def base_url(self) -> str:
        return self.admin_url.rstrip("/")


def load_token(cfg: PulsarLsConfig) -> Optional[str]:
    if cfg.token:
        return cfg.token
    if cfg.token_file:
        with open(cfg.token_file, "r") as f:
            return f.read().strip()
    return None


def make_session(token: Optional[str]) -> requests.Session:
    sess = requests.Session()
    if token:
        sess.headers["Authorization"] = f"Bearer {token}"
    return sess


def api_get(sess: requests.Session, url: str) -> List[str]:
    log.debug(f"GET {url}")
    resp = sess.get(url, timeout=10)
    resp.raise_for_status()
    data = resp.json()
    if isinstance(data, list):
        return data
    raise ValueError(f"Unexpected response type: {type(data).__name__}")


def list_tenants(cfg: PulsarLsConfig, sess: requests.Session) -> None:
    url = f"{cfg.base_url}/admin/v2/tenants"
    tenants = api_get(sess, url)
    for t in tenants:
        print(t)


def list_namespaces(cfg: PulsarLsConfig, sess: requests.Session) -> None:
    if not cfg.tenant:
        raise SystemExit("namespaces subcommand requires -tnt TENANT")
    url = f"{cfg.base_url}/admin/v2/namespaces/{cfg.tenant}"
    namespaces = api_get(sess, url)
    for ns in namespaces:
        print(ns)


def list_topics(cfg: PulsarLsConfig, sess: requests.Session) -> None:
    if not cfg.tenant or not cfg.namespace:
        raise SystemExit("topics subcommand requires -tnt TENANT and -n NAMESPACE")
    url = f"{cfg.base_url}/admin/v2/persistent/{cfg.tenant}/{cfg.namespace}"
    topics = api_get(sess, url)
    for t in topics:
        print(t)


def parse_args() -> PulsarLsConfig:
    parser = argparse.ArgumentParser(
        description="pulsarls: minimal Pulsar discovery tool (tenants/namespaces/topics)."
    )

    parser.add_argument(
        "--host-admin",
        "-H",
        dest="admin_url",
        required=True,
        help="Pulsar Admin base URL (e.g. http://localhost:8080, https://pulsar.example.com:8443)",
    )

    subparsers = parser.add_subparsers(dest="subcommand", required=True)

    p_tenants = subparsers.add_parser("tenants", help="List tenants")
    # no extra args for tenants

    p_namespaces = subparsers.add_parser(
        "namespaces",
        help="List namespaces for a tenant",
    )
    p_namespaces.add_argument(
        "-tnt",
        dest="tenant",
        required=True,
        help="Tenant name",
    )

    p_topics = subparsers.add_parser(
        "topics",
        help="List topics in a tenant/namespace",
    )
    p_topics.add_argument(
        "-tnt",
        dest="tenant",
        required=True,
        help="Tenant name",
    )
    p_topics.add_argument(
        "-n",
        dest="namespace",
        required=True,
        help="Namespace name",
    )

    parser.add_argument("--token", help="Authentication token for Admin API")
    parser.add_argument("--token-file", help="File containing Admin API token")
    parser.add_argument(
        "--log-level",
        default="INFO",
        help="Logging level: DEBUG, INFO, WARNING, ERROR, CRITICAL",
    )

    args = parser.parse_args()

    return PulsarLsConfig(
        admin_url=args.admin_url,
        subcommand=args.subcommand,
        tenant=getattr(args, "tenant", None),
        namespace=getattr(args, "namespace", None),
        token=args.token,
        token_file=args.token_file,
        log_level=args.log_level,
    )


def main() -> None:
    cfg = parse_args()
    configure_logging(cfg.log_level)

    log.debug(f"Configuration: {cfg}")

    token = load_token(cfg)
    sess = make_session(token)

    try:
        if cfg.subcommand == "tenants":
            list_tenants(cfg, sess)
        elif cfg.subcommand == "namespaces":
            list_namespaces(cfg, sess)
        elif cfg.subcommand == "topics":
            list_topics(cfg, sess)
        else:
            raise SystemExit(f"Unknown subcommand: {cfg.subcommand}")
    finally:
        sess.close()


if __name__ == "__main__":
    main()
