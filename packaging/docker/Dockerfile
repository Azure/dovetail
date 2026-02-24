FROM scratch

# Copy CA certificates for TLS connections
COPY ca-certificates.crt /etc/ssl/certs/ca-certificates.crt

# Copy binaries
COPY dovetail /dovetail
COPY dovetail-ctl /dovetail-ctl

# Default etcd-compatible port
EXPOSE 3379

ENTRYPOINT ["/dovetail"]
