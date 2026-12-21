# ADR 012: Raise the Go security baseline

- Status: accepted
- Date: 2026-08-23

## Context

The original Go 1.23 compatibility contract held the OpenTelemetry, gRPC, and
`golang.org/x/*` modules below releases containing fixes for published HIGH and
CRITICAL vulnerabilities. Container binaries also embed the Go standard
library, so updating only the runtime image cannot repair those findings.

## Decision

Streamweld requires Go 1.26 because both OpenTelemetry 1.47.0 and
`golang.org/x/net` 0.64.0 require that minimum version. The `toolchain`
directive in `go.mod` selects the patched compiler for CI and releases. Keep
the production and test Docker builders on the same patch release. The affected
OpenTelemetry, gRPC, `x/net`, `x/sys`, and `x/text` module families are updated
together to their patched, compatible release lines.

## Consequences

- Contributors need Go 1.26 or newer. Standard Go toolchain selection installs
  the requested compiler when permitted.
- CI and release images compile with the patched standard library.
- Older Go installations no longer build the repository.
- Security updates may raise the minimum again when a safe dependency release
  no longer supports the current baseline.
