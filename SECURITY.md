# Security

## Scope
A local development platform (one laptop, Docker on WSL2). It demonstrates security
controls and tests them. It is **not** production-ready and holds no certification.

## Principles
1. Every control has a test that shows the forbidden action failing.
2. Least privilege: each service gets only what it needs.
3. No secret in Git, images or command lines. (Target; see open gaps.)

## Documents
- [Threat model](docs/threat-model.md)
- [Controls matrix](docs/controls.md)

## If a secret leaks
1. Rotate it first. Deleting it from Git does not make it safe.
2. Restart the services that use it.
3. Check logs for use of the old value.
4. Record what happened and which control should have caught it.

## Reporting
Use GitHub's private vulnerability reporting on this repository.
