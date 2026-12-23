"""Check the standalone Kustomize base before an overlay can rewrite namespaces."""
import subprocess
from pathlib import Path

import yaml


def test_webhooks_reference_rendered_service():
    operator = Path(__file__).resolve().parents[1] / "ray-operator"
    rendered = subprocess.check_output(
        [operator / "bin/kustomize", "build", operator / "config/webhook"]
    )
    resources = list(yaml.safe_load_all(rendered))
    service, = [obj["metadata"] for obj in resources if obj["kind"] == "Service"]
    expected = (service["namespace"], service["name"])

    for kind in ("ValidatingWebhookConfiguration", "MutatingWebhookConfiguration"):
        webhooks = [
            webhook
            for obj in resources if obj["kind"] == kind
            for webhook in obj["webhooks"]
        ]
        assert webhooks, f"No webhooks rendered for {kind}"
        for webhook in webhooks:
            target = webhook["clientConfig"]["service"]
            assert (target["namespace"], target["name"]) == expected, webhook["name"]
