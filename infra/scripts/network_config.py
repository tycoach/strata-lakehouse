"""Give every pipeline its own network. Run before the stack starts. Safe to rerun.

Writes generated/networks.yaml, which attaches the three services a job may use
(storage gateway, catalog, broker) to each pipeline's network. The networks are
internal: a job has no route to the internet, the database or another pipeline.
Rerun, then "docker compose up -d --wait s3 polaris redpanda", after adding a pipeline.
"""
import json

import polaris as p

SHARED_SERVICES = ("s3", "polaris", "redpanda")
OUT = p.ROOT_DIR / "generated" / "networks.yaml"


def build(names: list[str]) -> dict:
    keys = {name: f"pipe_{name}" for name in names}
    return {
        "services": {service: {"networks": list(keys.values())} for service in SHARED_SERVICES},
        "networks": {key: {"name": f"lakehouse_pipe_{name}", "internal": True}
                     for name, key in keys.items()},
    }


def main() -> None:
    names = p.pipelines()
    if not names:
        raise SystemExit("No pipelines found under pipelines/.")
    OUT.parent.mkdir(exist_ok=True)
    # JSON is valid YAML, and needs no extra library.
    OUT.write_text(json.dumps(build(names), indent=2) + "\n")
    print(f"networks written for: {', '.join(names)}")


if __name__ == "__main__":
    main()
