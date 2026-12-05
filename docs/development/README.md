# Developer Documentation

Maintainer- and contributor-only documents for Longbow. User-facing guides remain in [`docs/`](../README.md).

## Guides

- [Development Guide](development.md) — environment setup, contribution workflow, benchmarking, and regression test plan.
- [Code & Quality Gates](gates.md) — the verification gates enforced by local tooling and CI.
- [Roadmap](../roadmap.md) — canonical, prioritized remaining work. This
  directory's [roadmap index](roadmap.md) is a stable link target for older docs.

## Performance & Validation

- [Performance Benchmarks](performance.md) — empirical CPU/AVX2/AVX-512/GPU baselines and validation matrices.
- [Benchmark & Validation Test Plan](testplan.md) — single-node benchmark matrix and A/B gating methodology.
- [24-Hour Agent-Memory Soak Test Plan](soaktestplan.md) — long-running multi-agent read/write/delete stability test.
- [Global GraphRAG & Clustering Test Plan](globaltestplan.md) — multi-node GCP topology, fault injection, and distributed validation.

## Internals

- [Encryption & Post-Quantum Cryptography](../encryption.md) — `LBE2` streaming AEAD, FIPS 203 `ML-KEM`/HPKE, FIPS 204 `ML-DSA`, PQ TLS 1.3, and CNSA 2.0 integrity.
- [SIMD Architecture & Dispatch](simd-architecture.md) — runtime dispatch, kernel families, and fallback layers.
