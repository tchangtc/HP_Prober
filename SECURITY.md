# Security Policy

## Supported Versions

We release patches for security vulnerabilities. Which versions are eligible for receiving such patches depends on the CVSS v3.0 Rating:

| Version | Supported          |
| ------- | ------------------ |
| 1.x.x   | :white_check_mark: |
| < 1.0   | :x:                |

## Reporting a Vulnerability

**Please do NOT report security vulnerabilities through public GitHub issues.**

Instead, please report them via email to: security@prober.io (replace with actual security contact)

You should receive a response within 48 hours. If for some reason you do not, please follow up via email to ensure we received your original message.

Please include the following information:

- Type of issue (e.g., buffer overflow, SQL injection, cross-site scripting, etc.)
- Full paths of source file(s) related to the manifestation of the issue
- The location of the affected source code (tag/branch/commit or direct URL)
- Any special configuration required to reproduce the issue
- Step-by-step instructions to reproduce the issue
- Proof-of-concept or exploit code (if possible)
- Impact of the issue, including how an attacker might exploit it

## Disclosure Policy

When we receive a security bug report, we will:

1. Confirm the problem and determine affected versions
2. Audit code for similar problems
3. Prepare fixes for all supported versions
4. Release patches as soon as possible
5. Announce the vulnerability publicly after patches are available

## Comments on this Policy

If you have suggestions on how this process could be improved, please submit a pull request.

## Security Best Practices for Users

### RBAC Configuration

Prober requires the following permissions:

```yaml
# Minimum required RBAC
apiVersion: rbac.authorization.k8s.io/v1
kind: ClusterRole
metadata:
  name: prober
rules:
  - apiGroups: ["workstation.workspacer.io"]
    resources: ["networkprobers"]
    verbs: ["get", "list", "watch", "update", "patch"]
  - apiGroups: [""]
    resources: ["events"]
    verbs: ["create", "patch"]
```

### Network Policies

Restrict prober's network access:

```yaml
apiVersion: networking.k8s.io/v1
kind: NetworkPolicy
metadata:
  name: prober-network-policy
spec:
  podSelector:
    matchLabels:
      app.kubernetes.io/name: prober
  policyTypes:
    - Egress
  egress:
    # Allow DNS resolution
    - to: []
      ports:
        - protocol: UDP
          port: 53
    # Allow Kubernetes API
    - to: []
      ports:
        - protocol: TCP
          port: 443
    # Allow probe targets (customize as needed)
    - to:
        - ipBlock:
            cidr: 10.0.0.0/8
      ports:
        - protocol: TCP
          port: 80
        - protocol: TCP
          port: 443
```

### ICMP Probe Security

ICMP probes require `CAP_NET_RAW` capability:

```yaml
securityContext:
  capabilities:
    add:
      - CAP_NET_RAW
    drop:
      - ALL
```

**Warning**: Only enable `CAP_NET_RAW` if ICMP probes are required. Prefer TCP/HTTP probes when possible.

### Secrets Management

Never store kubeconfig files in ConfigMaps. Always use Secrets:

```bash
# Create secret from kubeconfig
kubectl create secret generic cluster-prod-kubeconfig \
  --from-file=kubeconfig=/path/to/prod.kubeconfig
```

Reference in values.yaml:

```yaml
prober:
  clusters:
    - name: prod
      kubeconfigPath: /etc/prober/prod.kubeconfig
```

### Resource Limits

Always set resource limits to prevent resource exhaustion:

```yaml
resources:
  limits:
    cpu: "2"
    memory: 2Gi
  requests:
    cpu: 500m
    memory: 512Mi
```

### Monitoring

Enable Prometheus metrics and set up alerts:

```yaml
prober:
  metricsPort: 8082
  serviceMonitor:
    enabled: true
```

Monitor for:
- Probe failure rate spikes
- High latency
- Queue depth anomalies
- Worker pool saturation

## Security Updates

Security updates will be announced via:

- GitHub Security Advisories
- Release notes
- CHANGELOG.md

Subscribe to GitHub releases to stay informed about security updates.
