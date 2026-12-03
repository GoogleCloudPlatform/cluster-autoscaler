# Shared fakes over per-test mocks

go/big-unit-tests

Date: 2026-12-03

## Decision

1. **Tests covering external APIs rely on shared fakes rather than per-test mocks or stubs.**
   - External API dependencies are faked via the shared fake packages listed in
     `architecture-decisions/api_client_isolation.md` (along with standard Kubernetes fakes in
     `k8s.io/client-go/kubernetes/fake`, `sigs.k8s.io/controller-runtime/pkg/client/fake`, and
     `vendor/sigs.k8s.io/cluster-autoscaler/pkg/utils/fake/`), rather than per-test
     `testify/mock` mocks or local fakes/wrappers in `*_test.go` files.
   - New external API clients that need test doubles have a shared fake alongside their client
     package (`*/fake/`).
   - Big Unit Tests (`pkg/test/integration/...`) run real internal Cluster Autoscaler
     components (processors, cloud provider, expanders, managers, caches, and listers) rather
     than mocking them.
   - Transport-layer unit tests of the live client implementations themselves (e.g. `httptest`
     servers or wire-level stubs in `pkg/internalclients/.../*_test.go`,
     `pkg/cloudprovider/gke/gceclient/.../*_test.go`, and
     `pkg/cloudprovider/gke/gkeclient/.../*_test.go`) are outside this requirement.

2. **Missing cloud behavior belongs in shared fakes, not per-test wrappers.**
   - Generic real-world GCE, GKE, or other GCP API behavior (e.g. capacity errors, stockouts,
     resource state transitions, or opt-in latency) lives in the shared fake package rather
     than in per-test wrappers or patches inside individual `*_test.go` files.
   - Because upstream `client-go` fakes omit Kubernetes API server admission logic and
     controllers, tests use post-admission objects or reusable reactors under
     `pkg/test/integration/reactors/`.

3. **Fakes should be stateful, thread-safe, and zero-delay by default.**

## Context

Consolidating on shared stateful fakes avoids duplicating cloud API semantics across tests and
keeps suites coupled to external API contracts rather than internal call sequences.

External APIs are the primary shared-fake boundary today because Cluster Autoscaler does not
yet have a modular internal structure with well-defined inter-module contracts. Once larger
internal modules emerge, the same shared-fake methodology should be adopted at those module
boundaries as well.
