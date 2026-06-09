# Contributing to Prober

Thank you for your interest in contributing to Prober! This document provides guidelines and information for contributors.

## Code of Conduct

This project adheres to a Code of Conduct that all contributors are expected to follow. Please read [CODE_OF_CONDUCT.md](CODE_OF_CONDUCT.md) before contributing.

## How to Contribute

### Reporting Bugs

1. Check existing issues to avoid duplicates
2. Use the bug report template
3. Include:
   - Prober version
   - Kubernetes version
   - Steps to reproduce
   - Expected vs actual behavior
   - Relevant logs

### Suggesting Features

1. Open an issue with the "enhancement" label
2. Describe the use case and problem it solves
3. Propose a solution if you have one

### Submitting Pull Requests

1. Fork the repository
2. Create a feature branch (`git checkout -b feature/amazing-feature`)
3. Make your changes
4. Add/update tests as needed
5. Ensure all tests pass (`make test`)
6. Update documentation if needed
7. Commit with a clear message (`git commit -m 'Add amazing feature'`)
8. Push to your branch (`git push origin feature/amazing-feature`)
9. Open a Pull Request

## Development Setup

### Prerequisites

- Go 1.21+
- Kubernetes cluster (minikube, kind, or remote)
- kubectl
- Helm 3.x (for chart testing)

### Building

```bash
# Clone the repository
git clone https://github.com/tcherry/prober.git
cd prober

# Build
make build

# Run tests
make test

# Run with race detector
make test-race
```

### Testing

```bash
# Unit tests
make test

# With coverage
make test-coverage

# Integration tests (requires cluster)
make test-integration
```

### Running Locally

```bash
# Run with default config
go run cmd/main.go

# Run with specific scale profile
go run cmd/main.go --scale-profile=large
```

## Code Style

### Go Code

- Follow [Effective Go](https://golang.org/doc/effective_go)
- Use `go fmt` before committing
- Use `go vet` to check for issues
- Run `golangci-lint` for comprehensive linting

### Commit Messages

Follow [Conventional Commits](https://www.conventionalcommits.org/):

```
<type>(<scope>): <description>

[optional body]

[optional footer(s)]
```

Types: `feat`, `fix`, `docs`, `style`, `refactor`, `test`, `chore`

Examples:
- `feat(probe): add ICMP probe support`
- `fix(scheduler): resolve race condition in heap operations`
- `docs(readme): update installation instructions`

### Pull Request Process

1. Update README.md with details of changes if applicable
2. Update CHANGELOG.md following [Keep a Changelog](https://keepachangelog.com/)
3. Ensure CI passes
4. Request review from maintainers
5. Address review comments
6. Maintainer will merge when approved

## Testing Guidelines

### Unit Tests

- Test all exported functions
- Use table-driven tests where appropriate
- Aim for >80% coverage
- Mock external dependencies

### Integration Tests

- Test against real Kubernetes API
- Use test namespaces to avoid conflicts
- Clean up resources after tests

## Documentation

- Update code comments for public APIs
- Update README.md for user-facing changes
- Add examples for new features
- Keep documentation in sync across languages (English, 简体中文, 繁體中文)

## Questions?

- Open an issue with the "question" label
- Check existing documentation
- Review closed issues for similar questions

## License

By contributing, you agree that your contributions will be licensed under the Apache License 2.0.
