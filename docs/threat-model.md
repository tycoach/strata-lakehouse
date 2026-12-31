# Threat model (v0.1)

## Assets
| Asset | Why it matters |
|---|---|
| Storage, catalog and database credentials | Full read, write and delete of all data |
| Table data and catalog metadata | Integrity of everything served |
| API  | The only part meant for outside callers |
| Source repository and CI | A poisoned change runs with platform access |

## Actors
| Actor | Example |
|---|---|
| Anyone reading the repository | Finds a committed secret |
| A faulty or malicious pipeline | Reads or overwrites another pipeline's tables |
| A compromised container or library | Moves to other services |
| An API client  | Scraping, abuse, injection |
| Untrusted source data | Malformed or hostile events |

## Out of scope
A compromised Windows host or an attacker with Docker access on this machine
(that is equivalent to full control). Physical theft. High availability.

## Assumptions
Single developer. Ports are bound to 127.0.0.1 only. No real personal or customer data
is loaded. Public source data can still contain usernames or IP addresses.

## Open gaps
- The S3 admin key is static and held by the operator tools.
- Delta storage keys are static, one per pipeline, and not rotated.
- Service containers (storage, catalog, database, broker) are not hardened yet.
- Broker traffic is unencrypted (SASL protects passwords, not messages).
- No TLS.
- Every job network reaches the storage gateway, catalog and broker on all their ports,
  including the catalog's management port (8182). Networks do not filter by port.
- Gateway, catalog and broker are shared, so one of them being taken over spans pipelines.
- Secrets are environment variables, visible through `docker inspect`.
- Storage quotas are soft: checked about once a minute, so a fast writer overshoots
  (211 MB into a 5 MB bucket in a local measurement).
- Images are pinned by tag, not digest. Library checksums are trusted from the first build.
- Secret scanning is pattern-based. Random passwords with no recognisable format can slip through.
- The egress proxy checks the requested host name, not what travels inside the TLS tunnel.
  A compromised producer could abuse an allowed host, or another site on the same servers.
- Spark jobs hold the pipeline's read-only broker login as environment variables.
- The producer can reach the broker's ports, including the admin API, which requires a login.
