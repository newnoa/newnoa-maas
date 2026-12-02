# NEWNOA Go Core

Go Core is the local runtime used by NEWNOA clients. It provides the local request boundary, browser surface, model process management and transport adapters.

## Build

This directory is a standalone Go module. Build it with Go 1.26 or later.

```sh
go build ./...
go test ./...
```

Runtime control and gateway addresses are supplied through environment variables. The public source contains no deployment credentials or private infrastructure configuration.

## Local model proxy

The model proxy uses HTTP on port 18222. With LAN access disabled, use
`http://127.0.0.1:18222/v1`. With LAN access enabled, use the host's reported
private IPv4 address. Each request still requires an authorized API key.
Public gRPC connections continue to validate TLS certificates.
