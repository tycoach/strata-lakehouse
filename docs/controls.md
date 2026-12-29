# Controls matrix

Status: `planned` until its test passes, then `verified`.

| ID | Stage | Threat | Control | Test | Status |
|---|---|---|---|---|---|
| C-01 | S0 | Secret committed to Git | Pre-commit and CI secret scan | `scripts/test-secret-scan.sh` | Verified |
| C-02 | S1 | Pipeline reaches other data | Separate principals and roles | `scripts/test_access.py`, `jobs/isolation_test.py` | partial: catalog verified, storage pending |
| C-03 | S1 | Long-lived storage key leaks | Temporary, table-scoped credentials | `jobs/isolation_test.py` | planned |
| C-04 | S2 | Lateral movement | Network segmentation | Blocked connection fails | planned |
| C-05 | S2 | Traffic read or altered | TLS with a private CA | Plaintext request is refused | planned |
| C-06 | S3 | Container escape or abuse | Non-root, dropped capabilities | Runtime inspection check | planned |
| C-07 | S3 | Vulnerable or swapped image | Digest pinning and scanning | CI fails on critical findings | planned |
| C-08 | S4 | Misuse goes unnoticed | Audit logs and key rotation | Old key fails; use is logged | planned |
| C-09 | S2 | Storage auth bypassed via internal ports | Private storage network, signed internal calls | `scripts/test-network.sh` | Verified |

Framework mapping (CIS Docker Benchmark, OWASP API Security Top 10) is added per
control when it is implemented and checked against the current text.
