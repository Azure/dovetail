FROM scratch

ARG TARGETPLATFORM

# Copy CA certificates for TLS connections
COPY packaging/docker/ca-certificates.crt /etc/ssl/certs/ca-certificates.crt

# Copy binaries
COPY ${TARGETPLATFORM}/dovetail /dovetail
COPY ${TARGETPLATFORM}/dovetail-ctl /dovetail-ctl

# Default etcd-compatible port
EXPOSE 3379

ENTRYPOINT ["/dovetail"]
