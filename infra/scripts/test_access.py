"""Control C-02 (catalog half): each pipeline reaches its own catalog and no other."""
import sys

import polaris as p

failures = 0


def expect(label: str, actual: int, wanted: int) -> None:
    global failures
    ok = actual == wanted
    failures += not ok
    print(f"{'PASS' if ok else 'FAIL'}  {label}: got {actual}, expected {wanted}")


def main() -> None:
    env = p.load_env()
    names = p.pipelines()
    if len(names) < 2:
        raise SystemExit("Need at least two pipelines to test isolation.")

    for name in names:
        id_key, secret_key = p.env_keys(name)
        token = p.get_token(env.get(id_key, ""), env.get(secret_key, ""))
        if not token:
            raise SystemExit(f"{name}: login failed. Run setup_access.py first.")

        own = f"{p.catalog_api(name)}/namespaces/{name}/tables"
        # Positive control: without it, a broken login would look like good security.
        expect(f"{name} reads its own table", p.call("GET", f"{own}/access_probe", token)[0], 200)

        for other in (n for n in names if n != name):
            theirs = f"{p.catalog_api(other)}/namespaces/{other}/tables"
            expect(f"{name} reads {other}'s table",
                   p.call("GET", f"{theirs}/access_probe", token)[0], 403)
            expect(f"{name} lists {other}'s tables", p.call("GET", theirs, token)[0], 403)
            expect(f"{name} creates a table in {other}",
                   p.call("POST", theirs, token, p.table_spec("intruder"))[0], 403)

        expect(f"{name} lists platform identities",
               p.call("GET", f"{p.MANAGEMENT}/principals", token)[0], 403)

    expect("request with no token",
           p.call("GET", f"{p.catalog_api(names[0])}/namespaces")[0], 401)
    sys.exit(1 if failures else 0)


if __name__ == "__main__":
    main()
