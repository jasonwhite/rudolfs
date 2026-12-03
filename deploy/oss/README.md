# Rudolfs with Alibaba Cloud OSS

This example includes the local OSS compatibility fixes: configurable bucket addressing, a prefix-scoped access check when HeadBucket is denied, and downloads without an unsupported Content-Type response override.

## Start locally

From the repository root:

```sh
cp deploy/oss/.env.example deploy/oss/.env
mkdir -p deploy/oss/.secrets
chmod 700 deploy/oss/.secrets
cp deploy/oss/aws-credentials.example deploy/oss/.secrets/aws-credentials
# Edit the credential file and .env with your own test bucket and credentials.
# The host-private directory protects this file; UID 10001 reads it in the container.
chmod 444 deploy/oss/.secrets/aws-credentials
docker compose -f deploy/oss/compose.yaml up -d --build
docker compose -f deploy/oss/compose.yaml logs --tail=30 lfs
```

Use a separate test prefix. Credentials are mounted read-only through Compose secrets and are not included in the image or container environment. `.env` and `.secrets` are ignored by Git. When replacing the credential file, recreate the container to remount it.

The default listener is host loopback port 18087. Open `http://127.0.0.1:18087/` for the status page. The Git LFS URL is `http://127.0.0.1:18087/api/my-org/my-project`; opening that API base path in a browser returns 404, while the Git LFS client calls its batch and object endpoints.

```sh
git lfs install --local
git config -f .lfsconfig lfs.url http://127.0.0.1:18087/api/my-org/my-project
git lfs track '*.bin'
git add .lfsconfig .gitattributes
```

Git origin and the LFS endpoint are independent. Commit the LFS configuration alongside code; commit content contains pointers, and Rudolfs stores payloads in OSS. Rudolfs provides no client authentication or repository authorization. Configure authentication and TLS before exposing it outside a trusted network.

## Build and cache

The multi-stage Dockerfile uses official Rust and Debian images by default. `BUILD_IMAGE` and `RUNTIME_IMAGE` may select trusted local equivalents. If an ignored `vendor/` directory exists in the build context, Cargo uses it; otherwise dependencies are downloaded according to Cargo.lock. Build for the target server architecture.

The cache is a named Docker volume with a default cap of 128 MiB. OSS is permanent storage. Each replica must have a separate cache directory/volume.

```sh
# Stop without removing the cache volume.
docker compose -f deploy/oss/compose.yaml down
# Recreate the service, retaining its cache.
docker compose -f deploy/oss/compose.yaml up -d --no-build --force-recreate
```

## Validation completed before migration

The same application changes passed four local mock regression tests and local Docker/OSS checks: 1 MiB and 8 MiB uploads, fresh Git clones with full SHA-256 verification, cache-preserving container recreation, empty-cache recovery from OSS, and historical Git LFS version checkout. The Git remote used for those checks was a local bare repository, not GitHub. This is functional validation, not a load benchmark. Credentials and generated test objects/reports are not included in this repository.

## Development destination

Push feature branches to `origin` and open pull requests against `evolvent-ai/rudolfs:master`. `upstream` is retained for syncing the original project.
