FROM debian:12-slim

RUN apt-get update && apt-get install -y ca-certificates && rm -rf /var/lib/apt/lists/*

# uid/gid 10001 is the user the public chart runs as (podSecurityContext.runAsUser)
RUN groupadd --system --gid 10001 dolos \
    && useradd --system --uid 10001 --gid 10001 --home-dir /var/data --no-create-home --shell /usr/sbin/nologin dolos \
    && install -d -o 10001 -g 10001 -m 0775 /var/data

COPY genesis /etc/genesis

ARG TARGETARCH
COPY bin/dolos-Linux-${TARGETARCH} /bin/dolos
RUN chmod +x /bin/dolos
RUN ln -s /bin/dolos /dolos

ENTRYPOINT [ "dolos" ]
