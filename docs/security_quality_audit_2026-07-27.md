# Security and Quality Audit — 2026-07-27

## Executive result

The active WinUI desktop product and its packaged Java, Python, and Rust
runtimes were reviewed for security, correctness, dependency risk, build
quality, contract drift, packaging integrity, and recovery behavior.

All confirmed defects found during this audit were remediated and regression
tested. The default CI profile passes 540 tests. Static analysis, dependency
vulnerability checks, secret scanning, documentation link validation, OpenAPI
validation, package verification, isolated installation, fault recovery, crash
recovery, and uninstall verification also pass.

The audited working tree is ready for code review. One non-exploitable
maintenance warning remains: Parquet 59.1 transitively depends on the
unmaintained `paste` crate. No known RustSec vulnerability is associated with
that dependency in the audited lockfile.

## Scope

- `apps/native-winui`: desktop application, unit tests, and packaged runtime
  orchestration
- `apps/accel-rust`: HTTP service, workflow operators, plug-in runtime, task
  storage, and native data processing
- `apps/base-java`: Spring service, configuration, controllers, contracts, and
  tests
- `apps/glue-python`: document enrichment and evidence preprocessing
- `contracts`: generated and source API contracts
- `ops/scripts`: CI, dependency audit, packaging, installation, recovery, and
  product-runtime verification
- `.github/workflows`: pull-request and full-integration automation

The active product is Windows/WinUI, so the end-to-end package and recovery
tests were performed on Windows.

## Findings and remediation

| ID | Severity | Finding | Remediation |
| --- | --- | --- | --- |
| A-01 | High | Rust and Java services could bind to all interfaces by default, exposing local product APIs to the LAN. | Both services now default to `127.0.0.1`; external binding requires an explicit environment override. Regression tests cover the defaults. |
| A-02 | High | Local-endpoint authorization used substring matching, so crafted remote hosts containing `localhost` or `127.0.0.1` could be misclassified. | Endpoints are now parsed as URLs and accepted only when the actual HTTP(S) host is loopback. Adversarial host, query-string, scheme, and malformed-input cases are tested. |
| A-03 | High | Plug-in request signatures used an ad hoc keyed SHA-256 construction and ordinary string comparison. | Signing now uses HMAC-SHA-256, fixed-length hex decoding, and constant-time MAC verification. Missing secrets, malformed signatures, tampering, and valid signatures are covered by tests. |
| A-04 | High | Python enrichment parsed externally derived XML with the standard library parser. | XML parsing now uses `defusedxml`, and the dependency is pinned in both runtime requirement files. |
| A-05 | Medium | Generated Python and SQL command files used predictable process/time-based temporary paths, allowing collisions and avoidable race conditions. | Temporary artifacts now use securely created unique files with automatic cleanup and explicit flush-before-execute behavior. |
| A-06 | Medium | `strip_thousands_sep` relied on lookbehind/lookahead unsupported by Rust's regex engine. Regex construction failed silently, so the operation returned no value. | The operation now uses a deterministic character scanner and has positive and negative regression cases for valid and invalid grouping. |
| A-07 | High | Locked dependencies contained known vulnerable or obsolete versions across Python, Rust, and Java. | Python packages were refreshed and split into runtime/test locks; Arrow/Parquet moved to 59.1, `statrs` to 0.19, Spring Boot to 3.5.14, and springdoc to 2.8.17. OSV/pip, RustSec, Maven, and NuGet checks pass. |
| A-08 | Medium | The default CI path did not execute the full component test suite, and Python security linting was not enforced. | CI now installs the dedicated test requirements, runs all component tests, records them in the verification manifest, and enforces Bandit medium/high findings. |
| A-09 | Medium | Generated Java OpenAPI output and runtime configuration tests did not fully guard the shipped defaults. | The OpenAPI artifact was regenerated, contract validation is part of verification, and a configuration regression test asserts loopback binding. |
| A-10 | Low | Rust formatting and warning debt prevented strict formatter/linter gates from being used reliably. | The Rust tree was formatted, warning fixes were applied, and `clippy` passes with warnings denied. |

## Validation evidence

### Component and integration tests

| Component | Result |
| --- | ---: |
| Python | 111 passed, 1 skipped |
| Rust | 108 passed, 1 ignored |
| Java | 93 passed |
| WinUI/.NET | 228 passed |
| Total | 540 passed |

The repository's default CI profile completed successfully after the
remediation.

### Static and supply-chain checks

- Rust formatting and `clippy` with warnings denied: passed
- Python Bandit medium/high scan: passed
- Python OSV/pip dependency audit: passed
- RustSec dependency audit: passed with only the `paste` maintenance warning
  documented above
- Maven dependency audit: passed
- NuGet dependency audit: passed
- Secret scan: passed
- Documentation link validation: passed
- OpenAPI validation and drift checks: passed
- Patch whitespace validation: passed

### Packaged-product acceptance

A release-candidate ZIP was built and verified as an isolated artifact:

- archive size: approximately 447 MiB
- archive entries: 13,833
- checksum verification: passed
- isolated installation: passed
- product-runtime and business-flow acceptance: passed
- injected fault recovery: passed
- crash recovery: passed
- uninstall cleanup: passed
- residual product processes or listening ports after cleanup: none

The temporary acceptance bundle and isolated test environment were removed
after verification.

## Residual risk

1. Parquet 59.1 still brings in `paste`, which RustSec classifies as
   unmaintained. This is a maintenance signal, not a known vulnerability.
   Continue monitoring upstream Parquet releases and remove the exception when
   its dependency graph changes.
2. The packaged runtime is intentionally large because it contains the native
   desktop application and its Java, Python, and Rust runtimes. The verified
   size should be monitored in release CI to detect unexpected growth.
3. End-to-end installation and recovery coverage is Windows-specific, matching
   the active WinUI product. If another desktop platform is introduced, it
   needs an equivalent acceptance matrix before support is claimed.

## Release recommendation

Proceed to normal code review and commit preparation. Do not waive the
dependency, component-test, package-integrity, recovery, or loopback-binding
gates added by this remediation.
