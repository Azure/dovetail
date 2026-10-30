# Copyright (c) Microsoft Corporation.
# Licensed under the MIT License.

# Build stage
FROM golang:1.27.3-alpine@sha256:d200d2dd76b03a99b52651fd1325aff7dcd35422c35c01bac56571b0507f3deb AS builder

# Install git and ca-certificates (needed for go mod download)
RUN apk add --no-cache git ca-certificates

# Set the working directory
WORKDIR /app

# Copy go mod and sum files
COPY go.mod go.sum ./

# Download dependencies
RUN go mod download

# Copy the source code
COPY . .

# Build the application
RUN CGO_ENABLED=0 GOOS=linux go build -a -installsuffix cgo -o dovetail ./cmd/dovetail
RUN CGO_ENABLED=0 GOOS=linux go build -a -installsuffix cgo -o dovetail-ctl ./cmd/dovetail-ctl

# Runtime stage
FROM scratch

# Copy ca-certificates from builder stage (needed for TLS connections)
COPY --from=builder /etc/ssl/certs/ca-certificates.crt /etc/ssl/certs/

# Copy the binary from builder stage
COPY --from=builder /app/dovetail /dovetail
COPY --from=builder /app/dovetail-ctl /dovetail-ctl

# Expose the etcd client API port and the internal gRPC port
EXPOSE 3379 50051

# Run the application
ENTRYPOINT ["/dovetail"]
