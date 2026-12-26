# minio/minio was removed from Docker Hub. This installs the same pinned release from
# MinIO's official GitHub release page and verifies its SHA-256.
FROM alpine:3.20
ARG RELEASE=RELEASE.2025-04-08T15-41-24Z
RUN set -eu; \
    case "$(uname -m)" in \
      x86_64)  arch=amd64; sum=aa479bd2456d0722a6737f82a1cf193aa60f934269573a6a7e024aebe1069243 ;; \
      aarch64) arch=arm64; sum=efce312e379102256112e5ec0c310348239725f20baa245631c9a110ec6d974c ;; \
      *) echo "unsupported arch"; exit 1 ;; \
    esac; \
    wget -q -O /usr/local/bin/minio "https://github.com/minio/minio/releases/download/$RELEASE/minio.linux-$arch.$RELEASE"; \
    echo "$sum  /usr/local/bin/minio" | sha256sum -c -; \
    chmod +x /usr/local/bin/minio
ENTRYPOINT ["minio"]
