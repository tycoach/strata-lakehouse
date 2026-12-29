"""Give every pipeline its own identity, limited to its own namespace. Safe to rerun.

This is the only routine script that uses the Polaris root account.
"""
import polaris as p

# No DROP and no grant management: add a privilege only when a job proves it needs it.
PRIVILEGES = [
    "NAMESPACE_LIST", "NAMESPACE_READ_PROPERTIES",
    "TABLE_LIST", "TABLE_CREATE",
    "TABLE_READ_PROPERTIES", "TABLE_WRITE_PROPERTIES",
    "TABLE_READ_DATA", "TABLE_WRITE_DATA",
]


def ensure(method: str, url: str, token: str, body: dict) -> None:
    status, detail = p.call(method, url, token, body)
    if status not in (200, 201, 409):  # 409 = already exists
        raise SystemExit(f"{method} {url} failed: {status} {detail}")


def ensure_principal(name: str, token: str) -> None:
    id_key, secret_key = p.env_keys(name)
    env = p.load_env()
    if id_key in env and p.get_token(env[id_key], env.get(secret_key, "")):
        return  # stored credentials still work
    # A secret is only shown at creation, so recreate the principal if we lack a working one.
    principal = f"pipeline_{name}"
    status, detail = p.call("DELETE", f"{p.MANAGEMENT}/principals/{principal}", token)
    if status not in (204, 404):
        raise SystemExit(f"delete principal failed: {status} {detail}")
    status, detail = p.call(
        "POST", f"{p.MANAGEMENT}/principals", token, {"principal": {"name": principal}}
    )
    if status != 201:
        raise SystemExit(f"create principal failed: {status} {detail}")
    credentials = detail["credentials"]
    p.save_env({id_key: credentials["clientId"], secret_key: credentials["clientSecret"]})


def onboard(name: str, token: str) -> None:
    principal_role = f"{name}_principal_role"
    catalog_role = f"{name}_catalog_role"
    roles = f"{p.MANAGEMENT}/catalogs/{p.CATALOG}/catalog-roles"

    ensure("POST", f"{p.CATALOG_API}/namespaces", token, {"namespace": [name]})
    # A table for the access test to aim at.
    ensure("POST", f"{p.CATALOG_API}/namespaces/{name}/tables", token, p.table_spec("access_probe"))

    ensure_principal(name, token)
    ensure("POST", f"{p.MANAGEMENT}/principal-roles", token,
           {"principalRole": {"name": principal_role}})
    ensure("PUT", f"{p.MANAGEMENT}/principals/pipeline_{name}/principal-roles", token,
           {"principalRole": {"name": principal_role}})
    ensure("POST", roles, token, {"catalogRole": {"name": catalog_role}})
    ensure("PUT", f"{p.MANAGEMENT}/principal-roles/{principal_role}/catalog-roles/{p.CATALOG}",
           token, {"catalogRole": {"name": catalog_role}})
    for privilege in PRIVILEGES:
        ensure("PUT", f"{roles}/{catalog_role}/grants", token,
               {"grant": {"type": "namespace", "namespace": [name], "privilege": privilege}})
    print(f"onboarded: {name}")


def main() -> None:
    token = p.get_token("root", p.load_env()["POLARIS_SECRET"])
    if not token:
        raise SystemExit("Root login failed. Is Polaris running?")
    for name in p.pipelines():
        onboard(name, token)
        write_job_env(name)


def write_job_env(name: str) -> None:
    """The only secrets a pipeline's Spark job receives."""
    env = p.load_env()
    id_key, secret_key = p.env_keys(name)
    prefix = f"PIPELINE_{name.upper()}_S3"
    folder = p.ROOT_DIR / "secrets" / "pipelines"
    folder.mkdir(parents=True, exist_ok=True)
    folder.parent.chmod(0o700)
    path = folder / f"{name}.env"
    path.touch(mode=0o600)
    path.write_text(
        f"PIPELINE={name}\n"
        f"AWS_ACCESS_KEY_ID={env[f'{prefix}_ACCESS_KEY']}\n"
        f"AWS_SECRET_ACCESS_KEY={env[f'{prefix}_SECRET_KEY']}\n"
        f"POLARIS_CLIENT_ID={env[id_key]}\n"
        f"POLARIS_CLIENT_SECRET={env[secret_key]}\n"
    )


if __name__ == "__main__":
    main()
