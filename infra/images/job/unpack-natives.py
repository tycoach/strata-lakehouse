"""Unpack Spark's native compression libraries at build time.

By default they are unpacked into /tmp at run time and executed from there, which fails
because /tmp is mounted noexec. Unpacked here, they are read-only and owned by root.
"""
import glob
import platform
import sys
import zipfile
from pathlib import Path

# CPU name -> (folder name inside snappy-java, folder name inside zstd-jni)
ARCH = {"x86_64": ("x86_64", "amd64"), "aarch64": ("aarch64", "aarch64")}


def unpack(jars: Path, target: Path, jar: str, prefix: str, name: str) -> None:
    [path] = glob.glob(str(jars / f"{jar}-*.jar"))  # exactly one, or the build fails
    with zipfile.ZipFile(path) as archive:
        [member] = [m for m in archive.namelist() if m.startswith(prefix) and m.endswith(".so")]
        (target / name).write_bytes(archive.read(member))


def main() -> None:
    jars, target = Path(sys.argv[1]), Path(sys.argv[2])
    snappy_arch, zstd_arch = ARCH[platform.machine()]
    target.mkdir(parents=True, exist_ok=True)
    unpack(jars, target, "snappy-java", f"org/xerial/snappy/native/Linux/{snappy_arch}/", "libsnappyjava.so")
    unpack(jars, target, "zstd-jni", f"linux/{zstd_arch}/", "libzstd-jni.so")


if __name__ == "__main__":
    main()
