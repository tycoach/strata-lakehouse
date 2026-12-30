"""Generate the storage gateway's accounts and permissions. Run before the stack starts.

Output goes to secrets/storage/ (never committed). Safe to rerun: existing keys are kept.
Rerun and restart the gateway after adding a pipeline.

Each pipeline has its own bucket. Who can touch what:
  admin           everything (operator tasks only)
  polaris         nothing directly; may only assume the per-pipeline Iceberg roles
  pipeline_<name> delta/ in its own bucket
  role iceberg-<name>  iceberg/ in that pipeline's bucket
"""
import base64
import json
import secrets

import polaris as p

ACCOUNT = "arn:aws:iam::000000000000"
OUT = p.ROOT_DIR / "secrets" / "storage"


def folder_policy(bucket: str, folder: str) -> dict:
    """Read and write inside one folder of one bucket, and list only that folder."""
    arn = f"arn:aws:s3:::{bucket}"
    return {"Version": "2012-10-17", "Statement": [
        {"Effect": "Allow",
         "Action": ["s3:GetObject", "s3:PutObject", "s3:DeleteObject",
                    "s3:AbortMultipartUpload", "s3:ListMultipartUploadParts"],
         # The exact name is included so Spark can check whether the folder exists.
         "Resource": [f"{arn}/{folder}", f"{arn}/{folder}/*"]},
        {"Effect": "Allow", "Action": "s3:ListBucket", "Resource": arn,
         "Condition": {"StringLike": {"s3:prefix": [folder, f"{folder}/*"]}}},
    ]}


def ensure_keys(names: list[str]) -> dict[str, str]:
    env = p.load_env()
    wanted = {"POLARIS_S3_ACCESS_KEY": "polaris",
              "POLARIS_S3_SECRET_KEY": secrets.token_hex(24),
              "STS_SIGNING_KEY": base64.b64encode(secrets.token_bytes(32)).decode()}
    for name in names:
        wanted[f"PIPELINE_{name.upper()}_S3_ACCESS_KEY"] = f"pipeline_{name}"
        wanted[f"PIPELINE_{name.upper()}_S3_SECRET_KEY"] = secrets.token_hex(24)
    missing = {k: v for k, v in wanted.items() if not env.get(k)}
    if missing:
        p.save_env(missing)
    return p.load_env()


def identity(name: str, access: str, secret: str, **extra) -> dict:
    return {"name": name, "credentials": [{"accessKey": access, "secretKey": secret}], **extra}


def build(env: dict[str, str], names: list[str]) -> tuple[dict, dict]:
    identities = [
        identity("admin", env["S3_ACCESS_KEY"], env["S3_SECRET_KEY"],
                 actions=["Admin", "Read", "Write", "List", "Tagging"]),
        identity("polaris", env["POLARIS_S3_ACCESS_KEY"], env["POLARIS_S3_SECRET_KEY"],
                 actions=[]),
    ]
    policies, roles = [], []
    for name in names:
        prefix = f"PIPELINE_{name.upper()}_S3"
        identities.append(identity(
            f"pipeline_{name}", env[f"{prefix}_ACCESS_KEY"], env[f"{prefix}_SECRET_KEY"],
            policyNames=[f"delta-{name}"]))
        policies.append({"name": f"delta-{name}",
                         "content": json.dumps(folder_policy(p.bucket(name), "delta"))})
        roles.append({
            "roleName": f"iceberg-{name}", "roleArn": f"{ACCOUNT}:role/iceberg-{name}",
            "trustPolicy": {"Version": "2012-10-17", "Statement": [{
                "Effect": "Allow", "Action": ["sts:AssumeRole"],
                "Principal": {"AWS": f"{ACCOUNT}:user/polaris"}}]},
            "attachedPolicies": [f"IcebergOnly-{name}"]})

    iam = {
        "sts": {"tokenDuration": "1h", "maxSessionLength": "12h", "issuer": "strata",
                "signingKey": env["STS_SIGNING_KEY"]},
        "policy": {"defaultEffect": "Deny", "storeType": "memory"},
        "policies": [{"name": f"IcebergOnly-{name}",
                      "document": folder_policy(p.bucket(name), "iceberg")} for name in names],
        "roles": roles,
    }
    return {"identities": identities, "policies": policies}, iam


def main() -> None:
    names = p.pipelines()
    identities, iam = build(ensure_keys(names), names)
    OUT.mkdir(parents=True, exist_ok=True)
    # Only this user can enter secrets/ on the host. The mounted folder itself must be
    # readable by the unprivileged user inside the gateway container.
    OUT.parent.chmod(0o700)
    OUT.chmod(0o755)
    for filename, content in (("identities.json", identities), ("iam.json", iam)):
        path = OUT / filename
        path.write_text(json.dumps(content, indent=2) + "\n")
        path.chmod(0o644)
    print(f"storage accounts written for: admin, polaris, {', '.join(names)}")


if __name__ == "__main__":
    main()
