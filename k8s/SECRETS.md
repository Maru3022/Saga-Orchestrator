# Saga Orchestrator Kubernetes secrets

The Deployment references two Kubernetes Secrets. Secret values must be provisioned out of band; this repository intentionally does not contain a Secret manifest with credentials or placeholder passwords.

## Required secret keys

- `saga-orchestrator-secrets` in namespace `saga-orchestrator`: `POSTGRES_USER`, `POSTGRES_PASSWORD`.
- `fitflow-internal-secrets` in namespace `saga-orchestrator`: `INTERNAL_GATEWAY_SECRET`.

## Bootstrap

Create the namespace first:

```sh
kubectl create namespace saga-orchestrator --dry-run=client -o yaml | kubectl apply -f -
```

Create two environment files outside the repository, with restrictive filesystem permissions. Do not commit them, print them in CI logs, or place them in a shared workspace:

`saga-db.secrets.env`:
```dotenv
POSTGRES_USER=<dedicated-database-user>
POSTGRES_PASSWORD=<unique-long-random-password>
```

`fitflow-internal.secrets.env`:
```dotenv
INTERNAL_GATEWAY_SECRET=<independent-long-random-secret>
```

On Linux, restrict access before provisioning:

```sh
chmod 600 /secure/path/saga-db.secrets.env /secure/path/fitflow-internal.secrets.env
kubectl create secret generic saga-orchestrator-secrets -n saga-orchestrator \
  --from-env-file=/secure/path/saga-db.secrets.env --dry-run=client -o yaml | kubectl apply -f -
kubectl create secret generic fitflow-internal-secrets -n saga-orchestrator \
  --from-env-file=/secure/path/fitflow-internal.secrets.env --dry-run=client -o yaml | kubectl apply -f -
```

Only after both Secrets exist, apply the application manifests:

```sh
kubectl apply -f k8s/deployment.yaml
```

## Production requirements

Kubernetes Secret objects are base64-encoded, not automatically encrypted at rest. For production, enable API-server encryption at rest, restrict Secret read permissions with least-privilege RBAC, audit Secret access, and prefer an approved external secret manager / External Secrets integration. Use a dedicated database identity with only the privileges required by this service. Rotate both credentials through the secret-management process and restart workloads safely after rotation.

Never reuse the local Compose password, CI credentials, or the internal gateway secret as a database password.
