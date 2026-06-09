# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

### Added
- Initial release of Prober as independent module
- Three probe algorithms: TCP, HTTP, ICMP with auto-detection
- Heap-based priority queue scheduler (O(log N) complexity)
- Priority slot reservation to prevent starvation
- Three scale profiles: small (100s), medium (1000s), large (10000s)
- Helm chart with configurable deployment options
- Multi-language README (English, 简体中文, 繁體中文)
- Comprehensive test suite with race detection
- Apache 2.0 license

### Architecture
- **Scheduler**: v2 heap-based design replacing O(N) round-robin scan
- **Worker Pool**: Dual-channel model with priority-reserved slots
- **Queue**: RingHPQueue with overflow handling and adaptive backoff
- **CRD**: NetWorkProber with probe configuration and status tracking

### Performance
- 274k enqueues/s demonstrated with 10k tasks
- Zero-wait priority execution even under full load
- Scales to 100k+ tasks without degradation

[Unreleased]: https://github.com/tcherry/prober/compare/v0.0.0...HEAD
