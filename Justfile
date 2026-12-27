# Local test infrastructure for `cargo test` (the conformance suite needs a
# real Postgres + S3-compatible endpoint, not mocks). Uses podman; swap for
# `docker` if that's what you have.
#
# S3-compatible endpoint is LocalStack's community edition (free, no auth
# token needed) rather than MinIO — MinIO's `minio/minio` and
# `quay.io/minio/minio` images both now deny anonymous pulls entirely.

test-infra-up:
    podman run -d --name lore-store-pg-test-postgres \
        -e POSTGRES_PASSWORD=postgres \
        -e POSTGRES_DB=lore_store_pg_test \
        -p 55433:5432 \
        postgres:16
    podman run -d --name lore-store-pg-test-s3 \
        -p 9000:4566 \
        docker.io/localstack/localstack:3.0
    curl -s --retry 30 --retry-delay 1 --retry-all-errors -X PUT http://127.0.0.1:9000/lore-store-pg-test -o /dev/null

test-infra-down:
    -podman rm -f lore-store-pg-test-postgres
    -podman rm -f lore-store-pg-test-s3

test-infra-start:
    podman start lore-store-pg-test-postgres lore-store-pg-test-s3

test-infra-stop:
    podman stop lore-store-pg-test-postgres lore-store-pg-test-s3

test:
    cargo test
