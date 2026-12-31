"""Control C-11: the platform and the pipelines stay separate. Needs no running services."""
import re
import sys

import polaris as p

failures = 0


def report(ok: bool, label: str) -> None:
    global failures
    failures += not ok
    print(f"{'PASS' if ok else 'FAIL'}  {label}")


def main() -> None:
    names = p.pipelines()
    shared = [f for folder in ("infra", "core") for f in (p.ROOT_DIR / folder).rglob("*")
              if f.is_file() and "__pycache__" not in f.parts]

    named = sorted({str(f.relative_to(p.ROOT_DIR)) for f in shared for name in names
                    if re.search(rf"\b{name}\b", f.read_text(errors="ignore"))})
    report(not named, "platform and core name no pipeline" + (f": {named}" if named else ""))

    platform = (p.ROOT_DIR / "infra" / "compose.yaml").read_text()
    report("pipelines" not in re.sub(r"#.*", "", platform), "platform mounts no pipeline code")

    for name in names:
        compose = p.ROOT_DIR / "pipelines" / name / "compose.yaml"
        if not compose.exists():
            report(False, f"{name} has its own compose.yaml")
            continue
        used = set(re.findall(r"secrets/[\w./-]+", compose.read_text()))
        job = f"secrets/pipelines/{name}.env"
        own = {job, f"secrets/pipelines/{name}.producer.env",
               f"secrets/pipelines/{name}.kafka.env"}
        report(job in used and used <= own, f"{name} reads only its own secrets")

    sys.exit(1 if failures else 0)


if __name__ == "__main__":
    main()
