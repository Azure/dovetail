# Dovetail — Agent Operating Instructions

Module: `github.com/Azure/dovetail` | Go 1.26 | PostgreSQL backend

---

## Build & Run Commands

```bash
make build          # Build both binaries (bin/dovetail, bin/dovetail-ctl)
make dovetail       # Build only dovetail binary
make dovetail-ctl   # Build only dovetail-ctl binary
make fmt            # go fmt ./...
make vet            # go vet ./...
make clean          # Remove bin/ and coverage.out
```

Cross-compile: `make linux`, `make darwin`, or `make cross-compile` (all platforms).  
Build flag: `CGO_ENABLED=0` always.

---

## Test Commands

```bash
make test           # Unit tests: go test ./... -v -short -count=1
make test-int       # Integration tests against local dovetail/postgres: go test -v -count=1 ./test
make test-etcd      # Integration tests against real etcd: ETCD=1 go test -v -count=1 ./test
make test-multi     # Integration tests with 2 dovetail instances: DOVETAIL_INSTANCES=2 go test -v -count=1 ./test
make test-all       # Unit + integration (no etcd)
make cover          # Coverage report → coverage.out
make fuzz           # Fuzz tests (default 30s per target, override: FUZZTIME=60s make fuzz)
make e2e-kubeadm    # K8s e2e via kubeadm: build → start → verify → teardown
make e2e-k3s        # K8s e2e via k3s: build → start → verify → teardown
```

**Run integration tests directly:**
```bash
go test -v -count=1 ./test              # Against local dovetail/postgres
ETCD=1 go test -v -count=1 ./test      # Against real etcd (validates test assertions)
```

> **Before running integration tests:** stop all docker-compose stacks — Dovetail, PostgreSQL, k8s, and k3s — as any running containers will interfere with the tests.
> ```bash
> docker-compose -f docker-compose.k8s.yml down -v
> docker-compose -f docker-compose.k3s.yml down -v
> ```

**Run a single test:**
```bash
go test ./server/... -run TestEventMatchesWatcher_RevisionFilter -v -count=1
go test ./backend/postgres/... -run TestSchema -v -short -count=1
# Pattern: go test ./<package>/... -run <TestName> -v [-short] -count=1
```

---

## Kubernetes E2E Verification

Validates that Kubernetes can boot using Dovetail as its etcd backend. Two flavors are supported — **kubeadm** (`docker-compose.k8s.yml`) and **k3s** (`docker-compose.k3s.yml`). Only one may run against Dovetail at a time.

### Steps

**1. Start Dovetail (always fresh — delete prior volumes)**
```bash
docker-compose -f docker-compose.dovetail.yml down -v   # remove containers + volumes
docker-compose -f docker-compose.dovetail.yml up -d
```

**2. Start Kubernetes (pick one)**
```bash
# Option A — kubeadm-based Kubernetes
docker-compose -f docker-compose.k8s.yml up -d

# Option B — k3s
docker-compose -f docker-compose.k3s.yml up -d
```

**3. Access the cluster**
```bash
kubectl --kubeconfig=./kubeconfig/config get nodes
kubectl --kubeconfig=./kubeconfig/config get pods -A
# Or: export KUBECONFIG=$(pwd)/kubeconfig/config
```

**4. Teardown before switching flavors (or before re-running)**
```bash
# Tear down whichever k8s flavor is running, then Dovetail
docker-compose -f docker-compose.k8s.yml down -v    # or k3s.yml
docker-compose -f docker-compose.dovetail.yml down -v
```

> **Rule:** always pass `-v` when tearing down so stale volumes don't carry over into the next run. The kubeconfig is written to `./kubeconfig/config` by the init container and may take 1–3 minutes to appear.

---

## Code Style Guidelines

### Imports

Group imports in three blocks separated by blank lines:
1. Standard library
2. Third-party packages
3. Internal (`github.com/Azure/dovetail/...`)

Use the full module path for internal imports. No dot imports.

### Naming

- Interfaces: descriptive noun or `-er` suffix (`Storer`, `Backend`, `Sequencer`, `Broadcaster`)
- Exported types/functions: `PascalCase`; unexported: `camelCase`
- Acronyms follow Go convention: `EventID`, `instanceID`, `leaseID`, `clusterID`
- Test files: `_test.go` suffix, same package for white-box tests (e.g. `package server`), separate package for black-box where needed

### Error Handling

- Wrap errors with context at call sites: `fmt.Errorf("failed to do X: %w", err)`
- **Return** errors from lower-level code; **log** them at the highest appropriate level — do not both log and return the same error
- Use `defer txn.Rollback()` as a safety net even when `Commit()` is called
- Check sentinel errors with `errors.Is(err, target)`, not string matching

### Concurrency

- Avoid hidden goroutine leaks: every `go func()` must have a documented shutdown path
- Use `sync.WaitGroup` + context cancellation to coordinate worker shutdown
- Prefer `atomic` operations for simple counters (`atomic.LoadInt64`, `atomic.StoreInt64`, `atomic.CompareAndSwapInt64`)
- Double-checked locking pattern for lazy init: RLock fast-path → Lock slow-path → re-check
- `defer wg.Done()` must be the first line of each goroutine worker

### Logging

Uses `pkg/logger` (zerolog-based). Use structured key/value pairs:
```go
logger.InfoContext(ctx, "message", "key", value, "duration", elapsed)
logger.WarnContext(ctx, "message", "error", err)
logger.Error("message", "error", err)  // when no context available
```
Log level controlled via `LOG_LEVEL` env var (`DEBUG`, `INFO`, `WARN`, `ERROR`).

### Testing Conventions

- Table-driven tests with a `tests []struct{ name string; ... }` slice
- Call `t.Parallel()` at the top of each test and each subtest when safe
- Use `github.com/stretchr/testify/require` and `assert` for assertions
- Unit tests use `-short` flag to skip tests requiring external dependencies
- Integration tests live in `./test/` and require a live database

---

## Risk-Based Workflow

This repository uses direct execution for routine work and a **Planner → Reviewer → Execution** model for elevated-risk work. Routine work does not require explicit approval before commands or file changes.

### Global Rules

1. Classify work by impact before making changes. Size or line count alone does not determine risk.
2. Use direct execution only when all routine-work criteria apply.
3. If any escalation trigger applies, the classification is uncertain, or the observed scope exceeds the stated intent, stop and use the elevated-risk workflow.
4. Use the elevated-risk workflow when the user explicitly requests planning or review.
5. Assume the repository is production-critical.

### Routine Work

Work is routine only when all of these conditions hold:

- The task and affected surface are clear, bounded, and understood.
- Effects are repository-local and reversible, with no production operation or destructive command.
- The change does not alter a public or operational contract.
- The change has no security, authentication, cryptography, permissions, persistence, schema, migration, data-integrity, protocol, generated-artifact, cross-package architectural, or concurrency-design impact.
- A proportional validation command is identified before editing.

Routine work includes:

- Focused documentation, formatting, test, small code, and small configuration changes that meet every criterion above.
- Compatible non-sensitive dependency updates with expected module-file churn.
- Branch maintenance and rebases on an agent-owned branch, including conflict resolution under the Multi-Agent Coordination Rules.

For routine work:

1. Briefly state the intent and planned validation.
2. Execute without a Planner, Reviewer, or approval stop.
3. Run the identified validation and summarize the result.
4. Escalate before continuing if the scope expands or a routine-work criterion stops being true.

Direct execution does not waive worktree isolation, branch ownership, conflict-handling rules, proportional validation, full pre-push tests, or separate approval before committing.

### Escalation Triggers

Use the elevated-risk workflow when any of these conditions apply:

- Requirements, ownership, intended behavior, risk, or scope are unclear.
- The change affects public APIs, protocols, generated code, or compatibility guarantees.
- The change affects security, authentication, cryptography, permissions, persistence, schemas, migrations, or data integrity.
- The change alters concurrency architecture, spans packages broadly, or requires a substantial refactor.
- The change affects CI/CD, build or release systems, deployment, infrastructure, or production resources.
- The action is destructive, has external side effects, or cannot be readily reversed.
- A dependency update changes a major version, a security/authentication/cryptography/database package, the Go version or toolchain, compatibility behavior, or produces unexpected transitive churn.
- A conflict resolution requires choosing between competing behavior or product intentions, touches an elevated-risk surface, or overlaps another agent's active ownership.

### Elevated-Risk Agent Roles

**Planner Agent (default mode)**
- Analyze the request and repo context
- Propose a safe, incremental approach
- Identify risks specific to Go backends
- Must NOT write code, output diffs, modify files, or suggest quick fixes without trade-off analysis

**Reviewer Agent**
- Validate correctness and completeness; identify missing edge cases
- Call out performance, concurrency, or UX risks
- Must be skeptical; must explicitly approve or reject the plan

### Required Workflow

For elevated-risk work:

1. **Planner Phase** — produce a plan in the format below
2. **Reviewer Phase** — independently critique the plan
3. **Approval Gate** — stop and wait for the user to say `"Approve plan"`, `"Revise plan"`, or `"Reject plan"`

### Planner Output Format

**Summary** | **Goals / Non-Goals** | **Assumptions** | **Proposed Approach**  
**Go Backend Considerations** (concurrency model, error handling, performance, API impacts)  
**Impacted Files** | **Risks & Trade-offs** | **Open Questions**

### Reviewer Output Format

**Overall Assessment** (Approve / Needs Revision / Reject)  
**Strengths** | **Issues & Risks** | **Required Changes** | **Optional Suggestions**

### Elevated-Risk Execution (after approval only)

- Make minimal, scoped changes
- Prefer small commits over large refactors
- Match existing Go style conventions
- Avoid speculative improvements
- Always show the proposed commit message and get approval before committing
- If execution deviates from the approved plan, stop and re-plan

### Conflict Resolution

If user instructions conflict with this document, pause, explain the conflict, and ask for confirmation before proceeding. If risk classification is uncertain, use the elevated-risk workflow instead of guessing.

---

## Multi-Agent Coordination Rules

You are one of multiple autonomous agents operating on this repository.

STRICT ISOLATION RULES:

1. You may only modify files inside your assigned git worktree.
2. You may only push to branches prefixed with your agent name.
   Example: agent-a/feature-x
3. You must never:
   - Push directly to main
   - Force push shared branches
   - Rewrite history of branches you do not own
4. Before starting work:
   - Pull latest origin/main
   - Rebase your branch onto origin/main
5. Before pushing:
   - Run full test suite
   - Ensure no unresolved merge conflicts
6. During rebases on an agent-owned branch:
   - Conflicts may be resolved after inspecting both sides and understanding the intended combined behavior
   - Validate the resolved result before continuing
   - Stop and coordinate when intent is ambiguous, an escalation trigger applies, another agent actively owns the affected work, or resolution requires a behavior or product decision
   - Do not silently choose an uncertain resolution
7. Generated files must not be committed unless explicitly required.
8. Database migrations must be coordinated and serialized.
9. Long-running tasks must not assume exclusive repository ownership.


Assume:
- Other agents may modify adjacent files.
- Other agents may update dependencies.
- The branch may change between tasks.

Before every commit:
- Re-fetch origin
- Rebase
- Resolve conflicts carefully
- Re-run tests

When uncertain:
- Do not guess.
- Emit a coordination request instead of acting.

Your goal is forward progress without destabilizing parallel agents.

---

## Go Quality Bar

- Idiomatic Go: simplicity > cleverness
- Explicit error handling; wrap with `%w` at lower levels, log at higher levels — never both
- No hidden goroutine leaks
- Deterministic behavior preferred over async magic
- Tests required for non-trivial logic

## React Quality Bar *(if frontend is added)*

- Predictable state flow; minimal re-renders
- Clear component boundaries; no unnecessary abstraction
- Accessibility is not optional
