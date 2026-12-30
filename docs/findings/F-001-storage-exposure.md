# F-001: storage authentication could be bypassed from inside the network

**Severity:** high inside the Docker network. Not reachable from outside the host,
because only port 8333 was published, on 127.0.0.1.

## What was found
With all services in one SeaweedFS `mini` container on one network:

1. The filer (port 8888) returned files with no credentials, including files that
   scoped temporary credentials had been refused.
2. With the storage services split but no signing key, an unauthenticated call to
   the gateway's control port (18333) created an admin identity that could read data.

Both were reproduced against SeaweedFS 4.59.

## Fix
- Master, volume and filer moved to `s3-store`, on an internal network.
- Only the S3 gateway joins both networks.
- A signing key on both makes the control port require authentication.
- Unused catalog services on the gateway are switched off.

## Proof
`infra/scripts/test-network.sh` (control C-09).

## Lesson
Catalog permissions mean nothing if storage can be reached another way. Test the
path around the control, not only through it.

## Still open
Traffic is unencrypted, one static S3 key is shared, and the storage signing key is
visible through `docker inspect`.
