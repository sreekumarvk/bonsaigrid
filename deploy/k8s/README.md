# BonsaiGrid on Kubernetes

This directory contains manifests for deploying a 3-node BonsaiGrid `StatefulSet` using headless-service DNS peer discovery (`BONSAI_DISCOVER_DNS`), persistent WAL/snapshot storage (`PersistentVolumeClaim`), and HTTP readiness/liveness probes.

## Manifests

- `service-headless.yaml` — Headless `Service` (`bonsaigrid-headless`) with `publishNotReadyAddresses: true` so pods resolve peer DNS entries (`$(POD_NAME).bonsaigrid-headless.$(POD_NAMESPACE).svc.cluster.local`) during initial cluster formation.
- `service-client.yaml` — `ClusterIP` `Service` (`bonsaigrid`) exposing client port `5701` for cluster-internal clients.
- `configmap.yaml` — `ConfigMap` (`bonsaigrid-config`) providing `/etc/bonsaigrid/bonsaigrid.toml` (`peers = []` so it never conflicts with `BONSAI_DISCOVER_DNS`).
- `statefulset.yaml` — 3-replica `StatefulSet` (`bonsaigrid`) with `terminationGracePeriodSeconds: 30`, `readinessProbe` (`/hazelcast/health/ready`), `livenessProbe` (`/hazelcast/health/node-state`), and a `10Gi` `data` PVC mounted at `/var/lib/bonsaigrid`.

## Quick Deploy

1. Build or load the BonsaiGrid container image into your cluster (for kind/k3d/minikube, load the image built from the repository root `Dockerfile` as `bonsaigrid:latest`, or update `image:` in `statefulset.yaml` to your registry image):

   ```bash
   docker build -t bonsaigrid:latest .
   ```

2. Apply the manifests:

   ```bash
   kubectl apply -f deploy/k8s/
   ```

3. Watch pods become ready and verify cluster health via `bonsai-cli`:

   ```bash
   kubectl rollout status statefulset/bonsaigrid
   kubectl exec bonsaigrid-0 -- bonsai-cli status --addr 127.0.0.1:5701
   kubectl exec bonsaigrid-0 -- bonsai-cli members --addr 127.0.0.1:5701
   ```

## `io_uring` and Seccomp Requirements

BonsaiGrid uses Linux `io_uring` for both client reactors and member-to-member replication transport. Kubernetes clusters running the default `RuntimeDefault` seccomp profile typically block `io_uring_setup`, `io_uring_enter`, and `io_uring_register`.

`statefulset.yaml` sets:

```yaml
securityContext:
  seccompProfile:
    type: Unconfined
```

If your cluster policy forbids `Unconfined`, install a `Localhost` seccomp profile on worker nodes that extends `RuntimeDefault` to allow `io_uring_setup`, `io_uring_enter`, and `io_uring_register`, and reference it via:

```yaml
securityContext:
  seccompProfile:
    type: Localhost
    localhostProfile: profiles/bonsaigrid-io-uring.json
```

Also ensure the container runtime/kernel allows `io_uring` (`kernel.io_uring_disabled = 0`).

## Enabling TLS and Member mTLS

To enable TLS 1.3 for clients and mutual TLS (mTLS) between cluster members:

1. Create a Kubernetes `Secret` containing `tls.crt`, `tls.key`, and `ca.crt` (for example via cert-manager with SANs covering `*.bonsaigrid-headless.<namespace>.svc.cluster.local` and `bonsaigrid.<namespace>.svc.cluster.local`):

   ```bash
   kubectl create secret generic bonsaigrid-tls \
     --from-file=tls.crt=server.crt \
     --from-file=tls.key=server.key \
     --from-file=ca.crt=ca.crt
   ```

2. Mount the secret into the container and set the TLS environment variables in `statefulset.yaml`:

   ```yaml
   env:
     # ... existing POD_NAME, POD_NAMESPACE, BONSAI_BIND_HOST, BONSAI_ADVERTISE_HOST, BONSAI_DISCOVER_DNS ...
     - name: BONSAI_TLS_MODE
       value: "required"
     - name: BONSAI_TLS_CERT
       value: "/etc/bonsaigrid/tls/tls.crt"
     - name: BONSAI_TLS_KEY
       value: "/etc/bonsaigrid/tls/tls.key"
     - name: BONSAI_TLS_CA
       value: "/etc/bonsaigrid/tls/ca.crt"
   volumeMounts:
     - name: tls
       mountPath: /etc/bonsaigrid/tls
       readOnly: true
   volumes:
     - name: tls
       secret:
         secretName: bonsaigrid-tls
   ```

   When TLS is `required`, switch `readinessProbe` / `livenessProbe` `httpGet.scheme` to `HTTPS` (or use `exec` probes with `bonsai-cli health --tls --tls-ca /etc/bonsaigrid/tls/ca.crt --addr 127.0.0.1:5701`).

## Scaling and Graceful Shutdown

- **Scaling:** Update `spec.replicas` in `statefulset.yaml` and keep `[cluster].quorum` in `configmap.yaml` aligned with `floor(replicas / 2) + 1` (for example, `replicas: 5` -> `quorum = 3`). Note that smart clients connect directly to pod DNS names and TPC ports (`12000..12000 + cores - 1`).
- **Graceful Shutdown:** On pod termination (`kubectl delete pod`, rolling restart, or scale-down), Kubernetes sends `SIGTERM`. BonsaiGrid immediately flips `/hazelcast/health/ready` to `503 NOT READY`, drains active client requests, broadcasts a clean `Msg::Leave` to peers (avoiding the 3s heartbeat-timeout delay), flushes its WAL and writes a final snapshot to `/var/lib/bonsaigrid`, and exits `0` well within `terminationGracePeriodSeconds: 30`.

## Observability

`statefulset.yaml` includes standard Prometheus pod scrape annotations (`prometheus.io/scrape: "true"`, `prometheus.io/port: "5701"`, `prometheus.io/path: "/metrics"`). Any Prometheus instance scraping annotated pods or targeting `bonsaigrid-headless:5701` `/metrics` will collect per-node metrics automatically.
