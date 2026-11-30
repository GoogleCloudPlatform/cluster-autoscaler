# External API client and fake isolation

go/big-unit-tests

Date: 2026-12-03

## Decision

1. **Keep external API client packages free of business logic.**
   - External client packages (e.g. `pkg/cloudprovider/gke/gceclient/`,
     `pkg/cloudprovider/gke/gkeclient/`, `pkg/internalclients/`,
     `pkg/cloudprovider/gke/resourcemanager/`, `pkg/computeclass/client/`, and generated CRD
     `client/` packages) are thin transport and API translation layers only.
   - Do not add autoscaling or domain business logic (policies, reconciliation or caching
     decisions, experiment-gated feature behavior, or node/resource calculations) to external
     client packages.
   - Keep client interfaces cleanly separable from concrete live implementations and from
     fakes (`*/fake/`), so domain packages depend only on interfaces.

2. **Restrict live client construction and wiring to the composition layer.**
   - Keep `main.go` limited to binary lifecycle concerns (leader election, HTTP/metrics
     endpoints, signal handling, and the run loop). Keep reusable assembly and configuration
     modularized so production and in-memory tests share the same wiring:
     - `builder.go` and `builder_internal.go` (`package main`): binary composition root that
       constructs live (or stub) clients and passes them into `autoscaler.Builder`.
     - `pkg/autoscaler/builder.go`: assembles `core.StaticAutoscaler` (including expanders,
       estimators, and orchestrators) from injected dependencies (`With*` methods).
     - `pkg/autoscaler/processors.go`: wires the autoscaling processor pipeline
       (`setUpProcessors`).
     - `pkg/autoscaler/clients.go`: production client, informer, cache, and lister factories.
     - `pkg/config/options/` (`autoscaling_options.go`, `cli/`, `tracking/`): isolates CLI
       flag definitions and parsing in `cli/` and exposes injectable `AutoscalingOptions` /
       `OptionsTracker`.
   - Only the binary composition root (`main.go`, `builder.go`, `builder_internal.go`) and
     dedicated client factory helpers (`pkg/autoscaler/clients.go`, `pkg/internalclients/...`)
     may instantiate live external clients (calling constructors defined in external client
     packages). Build-tag gating for Google-internal clients (`no_internal_clients`) is allowed
     only at the composition root (`builder.go`, `builder_internal.go`) and in
     `pkg/internalclients/...`.
   - Domain packages under `pkg/...` (processors, cloud providers, expanders, managers,
     controllers) must accept external clients, options, and experiment evaluators via
     constructors or `autoscaler.Builder`. Do not instantiate live external clients, import
     `pkg/internalclients/...`, introduce mutable package-level factory pointers or `init()`
     service-locator overrides, or add new global CLI flag definitions or reads in production
     packages outside `pkg/config/options/cli/` (excluding Google-internal client wiring flags
     in `pkg/internalclients/`).

3. **Restrict external API fake packages to tests and other fakes.**
   - External API fakes (e.g. `pkg/cloudprovider/gke/gceclient/fake/`,
     `pkg/cloudprovider/gke/gkeclient/fake/`, `pkg/cloudprovider/gke/gceclient/resizerequest/fake/`,
     `pkg/cloudprovider/gke/gceclient/resizablevms/fake/`, `pkg/flexadvisor/fake/`,
     `pkg/ekvms/nodesizerecommender/fake/`, `pkg/visibility/fake/`, `pkg/experiments/fake/`, and
     generated CRD `clientset/versioned/fake/` packages) may be imported only by tests
     (`*_test.go`), test-only helper packages (e.g. `pkg/test/integration/...`,
     `pkg/testutils/...`, `*/testing/`), and other fake packages.
   - Production CA packages must not depend on external API fakes. Node-prediction dependencies
     shared with fakes are governed separately by
     `architecture-decisions/node_prediction_decoupling.md`.

## Context

Keeping business logic out of `main.go` and external API client packages lets production and
in-memory [Big Unit Tests](go/big-unit-tests) share the same `autoscaler.Builder` wiring while
swapping external I/O at the composition root. Any business logic in `main.go` or client
packages is bypassed by in-memory tests and cannot be tested cleanly in isolation.

Two notes on scope:

- **Existing logic in `main.go` or client packages:** If `main.go` or client packages (such as
  `gceclient` or `gkeclient`) contain business logic, experiment checks, or legacy flags, treat
  that as a mistake rather than a conscious design choice, and do not add new business logic
  there.
- **Boundary granularity:** This isolation is drawn at the external API boundary rather than
  around internal CA modules because Cluster Autoscaler does not yet have a modular internal
  structure. When clear internal modules emerge, we should adopt the same
  interface-and-composition isolation at those module boundaries.

Longer term, these dependency boundaries should be enforced with architectural tests
(go/ca-cdd); this ADR documents the contract in the meantime.
