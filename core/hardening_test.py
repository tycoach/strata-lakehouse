"""Control C-06: check, from inside a running job, that its container is locked down."""
import ipaddress
import os
import struct
import sys
from pathlib import Path

from session import build_session

failures = 0


def report(ok: bool, label: str, detail: str = "") -> None:
    global failures
    failures += not ok
    print(f"{'PASS' if ok else 'FAIL'}  {label}" + (f" ({detail})" if detail and not ok else ""),
          flush=True)


def can_write(folder: str) -> bool:
    probe = Path(folder) / "probe"
    try:
        probe.write_text("x")
        probe.unlink()
        return True
    except OSError:
        return False


def exposed_ports() -> list[str]:
    """Listening TCP sockets reachable from other containers (anything not on loopback)."""
    found = []
    # tcp6 is absent when IPv6 is switched off; tcp always exists.
    tables = ["/proc/net/tcp"] + [t for t in ["/proc/net/tcp6"] if Path(t).exists()]
    for table in tables:
        for line in Path(table).read_text().splitlines()[1:]:
            fields = line.split()
            if fields[3] != "0A":  # not listening
                continue
            raw, port = fields[1].split(":")
            # The kernel prints each 32-bit word in the machine's byte order.
            packed = b"".join(struct.pack("=I", int(raw[i:i + 8], 16))
                              for i in range(0, len(raw), 8))
            address = ipaddress.ip_address(packed)
            address = getattr(address, "ipv4_mapped", None) or address
            if not address.is_loopback:
                found.append(f"{address}:{int(port, 16)}")
    return found


def mount_options(folder: str) -> set[str]:
    for line in Path("/proc/mounts").read_text().splitlines():
        fields = line.split()
        if fields[1] == folder:
            return set(fields[3].split(","))
    return set()


def can_compress(spark, codec: str) -> bool:
    """Write and read Parquet, which loads the codec's native library."""
    path = f"file:///tmp/hardening-{codec}"
    try:
        spark.range(100).write.mode("overwrite").option("compression", codec).parquet(path)
        return spark.read.parquet(path).count() == 100
    except Exception:  # the Spark log above has the cause
        return False


def main() -> None:
    spark = build_session("hardening-test")
    spark.range(100).repartition(4).count()  # make Spark open whatever it is going to open

    status = dict(line.split(":\t", 1) for line in Path("/proc/self/status").read_text().splitlines()
                  if ":\t" in line)
    report(os.getuid() != 0, "job does not run as root", f"uid {os.getuid()}")
    report(int(status["CapEff"], 16) == 0, "job has no Linux capabilities", status["CapEff"])
    report(status["NoNewPrivs"].strip() == "1", "job cannot gain privileges")
    # Positive control: without it, a broken check would report everything as read-only.
    report(can_write("/tmp"), "scratch space /tmp is writable")
    report("noexec" in mount_options("/tmp"), "nothing in /tmp can be executed")
    # A locked-down job that cannot write data is no use: check it still works.
    for codec in ("snappy", "zstd"):
        report(can_compress(spark, codec), f"{codec} compression works")
    for folder in ("/opt/strata/jars", "/opt/strata/native", "/opt/spark/conf", "/opt/spark/work-dir", "/opt/work/core"):
        report(Path(folder).is_dir() and not can_write(folder), f"cannot write to {folder}")
    copied = sum(jar.stat().st_size for jar in Path("/tmp").rglob("*.jar"))
    report(copied < 100 * 1024 * 1024, "libraries are not copied into /tmp",
           f"{copied // 1024 // 1024} MB of jars there")
    ports = exposed_ports()
    report(not ports, "no port is open to the network", ", ".join(ports))
    report(not spark.sparkContext.getConf().get("spark.jars.packages", ""),
           "no libraries are downloaded at run time")

    spark.stop()
    sys.exit(1 if failures else 0)


if __name__ == "__main__":
    main()
