# Controls matrix

Status: `planned` until its test passes, then `verified`.

| ID | Stage | Threat | Control | Test | Status |
|---|---|---|---|---|---|
| C-01 | S0 | Secret committed to Git | Pre-commit and CI secret scan | `infra/scripts/test-secret-scan.sh` | Verified |
| C-02 | S1 | Pipeline reaches other data | Separate principals and roles | `infra/scripts/test_access.py`, `core/isolation_test.py` | Verified |
| C-03 | S1 | Long-lived storage key leaks | Temporary credentials from a per-pipeline role | `core/isolation_test.py` | partial: Iceberg uses temporary keys; Delta keys still long-lived |
| C-04 | S2 | Lateral movement | One internal network per pipeline; private database network | `infra/scripts/test-segmentation.sh` | Verified |
| C-05 | S2 | Traffic read or altered | TLS with a private CA | Plaintext request is refused | planned |
| C-06 | S3 | Container escape or abuse | Non-root, dropped capabilities | `core/hardening_test.py` (job containers only so far) | partial: job containers verified; service containers pending |
| C-07 | S3 | Vulnerable or swapped image | Digest pinning and scanning | CI fails on critical findings | planned |
| C-08 | S4 | Misuse goes unnoticed | Audit logs and key rotation | Old key fails; use is logged | planned |
| C-09 | S2 | Storage auth bypassed via internal ports | Private storage network, signed internal calls | `infra/scripts/test-network.sh` | Verified |
| C-10 | S1 | Pipeline reads or poisons another's events | Broker login and topic ACLs per pipeline | `infra/scripts/test_streaming.py`, `infra/scripts/test-network.sh` | Verified |
| C-11 | S1 | Pipeline code or secrets leak into the platform | Separate folders and Compose projects | `infra/scripts/test_boundary.py` | Verified|
| C-12 | S1 | One pipeline fills the disk | Own bucket per pipeline with a soft quota | `infra/scripts/test-quota.sh` | Verified |
| C-13 | S2 | A compromised producer sends data out or reaches inside | Own networks; proxy allows HTTPS to declared hosts only; write-only broker login | `infra/scripts/test-egress.sh`, `infra/scripts/test_producer.py` | Verified|

Framework mapping (CIS Docker Benchmark, OWASP API Security Top 10) is added per
control when it is implemented and checked against the current text.
