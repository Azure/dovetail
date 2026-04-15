# Copyright (c) Microsoft Corporation.
# Licensed under the MIT License.

FROM scratch

# NOTE: This image is built FROM scratch and therefore has no shell or system libraries.
# Ensure that /dovetail and /dovetail-ctl are built as statically linked binaries
# with no runtime dependency on system libraries, so they can run in this base image.
ARG TARGETPLATFORM

# Copy CA certificates for TLS connections
COPY packaging/docker/ca-certificates.crt /etc/ssl/certs/ca-certificates.crt

# Copy statically linked binaries
# Expected build context layout:
#   - ${TARGETPLATFORM}/dovetail
#   - ${TARGETPLATFORM}/dovetail-ctl
# These binaries must be built for the given TARGETPLATFORM before running `docker build`.
COPY ${TARGETPLATFORM}/dovetail /dovetail
COPY ${TARGETPLATFORM}/dovetail-ctl /dovetail-ctl

# Default etcd-compatible port
EXPOSE 3379

ENTRYPOINT ["/dovetail"]
