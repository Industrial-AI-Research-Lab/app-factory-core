"""Render a test copy; never replace selectors, ports, or policy types."""

import copy
import ipaddress

import yaml

from .versions import BACKEND_NAMESPACE, MCP_NAMESPACE, PLACEHOLDERS


def render(source: str, addresses: dict[str, str]) -> list[dict]:
    documents = list(yaml.safe_load_all(source))
    seen = set()
    for document in documents:
        if not isinstance(document, dict) or document.get("kind") != "NetworkPolicy":
            raise ValueError("source must contain only NetworkPolicy documents")
        document["metadata"]["namespace"] = MCP_NAMESPACE
        spec = document["spec"]
        for rule in spec.get("ingress", []):
            for peer in rule.get("from", []):
                labels = peer.get("namespaceSelector", {}).get("matchLabels", {})
                if labels.get("kubernetes.io/metadata.name") == "AppFactory-backend":
                    labels["kubernetes.io/metadata.name"] = BACKEND_NAMESPACE
        for rule in spec.get("egress", []):
            for peer in rule.get("to", []):
                block = peer.get("ipBlock")
                if block is None:
                    continue
                cidr = block["cidr"]
                if cidr not in PLACEHOLDERS:
                    raise ValueError(f"unmapped source CIDR: {cidr}")
                address = ipaddress.IPv4Address(addresses[PLACEHOLDERS[cidr]])
                block["cidr"] = f"{address}/32"
                seen.add(cidr)
    if seen != set(PLACEHOLDERS):
        raise ValueError(
            "source no longer contains the expected dependency placeholders"
        )
    return documents


def without_dns(documents: list[dict]) -> list[dict]:
    """Negative control: leave app egress isolation, remove only the DNS exception."""
    return [
        copy.deepcopy(doc)
        for doc in documents
        if doc["metadata"]["name"] != "oil-gas-mcp-egress-dns"
    ]
