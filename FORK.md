# The stigenai fork

This repository is a fork of [google/ax](https://github.com/google/ax).
We keep our changes as a **patch stack**. The stack is one upstream release tag, with a linear series of our commits on top.
`stigenai/substrate` uses the same model.

| Item | Value |
|---|---|
| Fork branch | `stigenai/deploy` |
| Base | An upstream release tag. `hack/fork/fork.sh base` prints it. |
| Upstream remote | `upstream` = `https://github.com/google/ax` |
| Fork release tags | `<base>-stigenai.<n>`, for example `v0.4.0-stigenai.1` |
| Tools | `hack/fork/fork.sh` |

> **Note:** The stack starts at the `v0.4.0` rebuild (bead `ax-mvu`).
> The commits on `v0.3.1` are merges. They have no trailers, so `fork.sh check` fails on them.

## Rules for fork commits

1. Each commit is one change with its tests. Put a Go test in the package that it tests. Put the test in the same commit as the change.
2. Each fork commit must have two trailers. Deploy CI runs `hack/fork/fork.sh check`.
   The check skips merge commits and accepts commit `62e6843` and its ancestors as legacy history.
   If HEAD does not descend from that commit, the check starts at the upstream tag from `fork.sh base`.

   ```text
   Fork-Topic: ax-cyt
   Fork-Upstream: candidate
   ```

   | `Fork-Upstream` | Meaning |
   |---|---|
   | `candidate` | General fix or feature. Send it upstream as a PR, then drop it here. |
   | `fork-only` | stigenai-specific: our fleet, our deploy, our product. |
   | `test-only` | A test that guards upstream behavior we depend on. |

   Use each trailer once. Use one bead ID for `Fork-Topic`.
   Start the ID with a lowercase letter or digit. Use only lowercase letters, digits, dots, and hyphens.
   Each carry below names its bead.
3. Keep the commits of one topic together in the stack.
4. Add new files when you can. Change an upstream file only when you must. A new file cannot cause a conflict on a rebase.
5. Do not merge upstream into `stigenai/deploy`. Rebase the stack onto a new tag.

To add the trailers to a commit:

```bash
git commit --amend --no-edit --trailer 'Fork-Topic: ax-cyt' --trailer 'Fork-Upstream: candidate'
```

## Show the stack

```bash
hack/fork/fork.sh base     # for example v0.4.0
hack/fork/fork.sh series   # hash, topic, upstream status, subject
hack/fork/fork.sh check
```

## Move to a new upstream release

1. Get the new tags. Run `git fetch upstream --tags`.
2. Make a branch, then replay the stack. The script turns on `rerere`. Git then uses each conflict resolution again.

   ```bash
   git switch -c stigenai/rebase-v0.4.1 stigenai/deploy
   hack/fork/fork.sh rebase v0.4.1
   ```

3. If a commit conflicts:
   - Resolve it, run `git add`, then run `git rebase --continue`.
   - If upstream already has the change, run `git rebase --skip`.
   - If the commit's tests pass on the upstream code, keep them in a `test-only` commit.
4. If a commit changes `pkg/apis/v1alpha1/ax.proto`, regenerate `ax.pb.go` after you resolve it. Do not resolve conflicts in `.pb.go` files by hand.
   If a commit changes `go.mod`, run `go mod tidy`. Regenerate the Bazel files with gazelle.
5. Compare the old and the new stack. The script prints the command: `git range-diff v0.4.0..<old-head> v0.4.1..HEAD`.
6. Run the checks: `make build && make test && hack/fork/fork.sh check`.
7. Push the branch and open a PR to `stigenai/deploy`. Put the `range-diff` output in the PR description. Do not merge the PR.
   After a human approves it, force-push and tag:

   ```bash
   git push --force-with-lease origin stigenai/rebase-v0.4.1:stigenai/deploy
   git tag v0.4.1-stigenai.1 && git push origin v0.4.1-stigenai.1
   ```

8. Run `hack/fork/fork.sh export ../ax-patches`.
   Then commit the result to the `stigenai/patches` branch.
   The history of that branch shows how each patch changed from one base to the next.

## Send a candidate upstream

1. Make a branch from `upstream/main`. Cherry-pick the topic commits on that branch.
2. Remove the trailers. Follow the upstream `CONTRIBUTING.md`.
3. A human sends the PR (constitution Principle IV).
4. Set the bead status to `upstream-proposed`, and add the PR URL.
   Then set the bead status to `upstream-merged`.
   The next rebase drops our commit.

## Carry register

Principle V in `.specify/memory/constitution.md` requires this register.
Each entry has a `carry` bead. The bead and this file MUST agree.
After each rebase, the tests of each entry MUST pass.

Entries are in stack order, the same order as the commits.

## Fork process files (constitution, FORK.md, fork.sh, upstream-sync workflow)

`ax-flulob` adds the trailer check to `.github/workflows/deploy-ci.yml` with the legacy cutoff in rule 2.

**Bead:** `ax-9e2` · **Branch:** `stigenai/deploy` · **Upstream status:** `fork-only`

**Upstream files edited:**

- none

**New files:**

- `.github/workflows/upstream-sync.yml` (on `main`)
- `hack/fork/fork.sh`
- `hack/fork/check.sh`
- `hack/fork/check_test.sh`
- `.specify/.gitignore`
- `.specify/init-options.json`
- `.specify/integration.json`
- `.specify/integrations/claude.manifest.json`
- `.specify/integrations/speckit.manifest.json`
- `.specify/memory/.constitution-template.json`
- `.specify/memory/constitution.md`
- `.specify/scripts/bash/` (6 files)
- `.specify/templates/` (5 files)
- `.specify/workflows/workflow-registry.json`
- `.specify/workflows/speckit/workflow.yml`
- `skills/speckit-analyze/SKILL.md`
- `skills/speckit-checklist/SKILL.md`
- `skills/speckit-clarify/SKILL.md`
- `skills/speckit-constitution/SKILL.md`
- `skills/speckit-converge/SKILL.md`
- `skills/speckit-implement/SKILL.md`
- `skills/speckit-plan/SKILL.md`
- `skills/speckit-specify/SKILL.md`
- `skills/speckit-tasks/SKILL.md`
- `skills/speckit-taskstoissues/SKILL.md`

**Tests:**

- `hack/fork/check_test.sh`

**Reason:** The fork rules, the carry list and the weekly trial rebase exist only for the fork.

**Removal condition:** Remove the carry when stigenai stops using it, or when upstream adds the same behavior.

## Beads and agent tool files

**Bead:** `ax-not` · **Branch:** `stigenai/deploy` · **Upstream status:** `fork-only`

**Upstream files edited:**

- `.gitignore`

**New files:**

- `CLAUDE.md` (imports the upstream `AGENTS.md`, then adds the beads block)
- `skills/beads/SKILL.md` (`.agents/skills` is the upstream link to `skills/`)
- `skills/beads/agents/openai.yaml`
- `.beads/` (4 files)
- `.claude/settings.json`
- `.codex/config.toml`
- `.codex/hooks.json`
- `.cursor/hooks.json`
- `.cursor/rules/beads.mdc`

**Tests:**

- none

**Reason:** The fork tracks work with bd; upstream does not. The fork does not edit the upstream `AGENTS.md`.

**Removal condition:** Remove the carry when stigenai stops using it, or when upstream adds the same behavior.

## Bazel build with BuildBuddy

**Bead:** `ax-k2q` · **Branch:** `stigenai/deploy` · **Upstream status:** `fork-only`

**Upstream files edited:**

- `.gitignore`

**New files:**

- `.bazelrc`
- `.bazelversion`
- `BUILD.bazel`
- `MODULE.bazel`
- `MODULE.bazel.lock`
- `.github/workflows/bazel.yml`
- `BUILD.bazel` in each Go package (made by `bazel run //:gazelle`)

**Tests:**

- `.github/workflows/bazel.yml`: the Go test packages equal the Bazel `go_test` targets, gazelle has no drift, and the Postgres store tests run with no skip.

**Notes:**

- `//cmd/ax:ax_test` is `manual`. The test runs `go build .`, and the Bazel sandbox has no go tool. `deploy-ci.yml` runs it with `go test`.
- `//internal/install/substrate:substrate_test` and `//internal/install/cluster:cluster_test` get `go.mod` and the Substrate manifests as `data`, because they read them by path.

**Reason:** Upstream builds with go and make, not Bazel.

**Removal condition:** Remove the carry when stigenai stops using it, or when upstream adds the same behavior.

## devenv with the CI toolbelt

**Bead:** `ax-lcb` · **Branch:** `stigenai/deploy` · **Upstream status:** `fork-only`

**Upstream files edited:**

- `.gitignore`

**New files:**

- `devenv.lock`
- `devenv.nix`
- `devenv.yaml`
- `.github/scripts/devenv-check.sh`
- `.github/workflows/devenv.yml`

**Tests:**

- none

**Reason:** The devenv serves the fork's CI and workers only.

**Removal condition:** Remove the carry when stigenai stops using it, or when upstream adds the same behavior.

## Deploy CI workflow

**Bead:** `ax-brx` · **Branch:** `stigenai/deploy` · **Upstream status:** `fork-only`

**Upstream files edited:**

- none

**New files:**

- `.github/workflows/deploy-ci.yml`

**Tests:**

- none

**Reason:** The workflow guards the fork's deploy branch only.

**Removal condition:** Remove the carry when stigenai stops using it, or when upstream adds the same behavior.

## LAP Pi task image and turn server

**Bead:** `ax-tzl` · **Branch:** `stigenai/deploy` · **Upstream status:** `fork-only`

**Upstream files edited:**

- `.dockerignore`

**New files:**

- `.github/workflows/lap-pi-task.yml`
- `images/lap-pi-task/` (8 files)

**Tests:**

- `images/lap-pi-task/pi.test.mjs`
- `images/lap-pi-task/server.test.mjs`

**Notes:** The image builds `FROM` the upstream `ax-runner:v0.4.0` image, pinned by digest. Before v0.4.0 it used `ax-task-runner:v0.3.1-stigenai.1`. Test it against a v0.4.0 `ax-server` before the cutover (`ax-mvu.4`).

**Reason:** stigenai task image in images/lap-pi-task; new files and a workflow only.

**Removal condition:** Remove the carry when stigenai stops using it, or when upstream adds the same behavior.

## ax stdio: local stdin, live_output, stream-reset resume

**Bead:** `ax-eah` · **Branch:** `stigenai/deploy` · **Upstream status:** `fork-only`

**Upstream files edited:**

- `cmd/ax/main.go`
- `go.mod`
- `go.sum`
- `internal/guest/client.go`

**New files:**

- `internal/guest/client_stdio_test.go`

**Tests:**

- `internal/guest/client_stdio_test.go`

**Notes:**

- Upstream #413 forwards stdin and Ctrl-C in `ax ssh`. This carry keeps that and adds the `ax stdio` command, a 30-day guest timeout, `live_output`, resume of the output stream after the 300 s router reset, rotation of idle stdin, and a stop of the remote process on SIGHUP.
- `go.mod` replaces `github.com/agent-substrate/env` with `github.com/stigenai/env` at `45314510bec4` (`live_output`, stigenai/env#1). Upstream env has no `live_output`.

**Reason:** Factory workers use `ax stdio` as an ssh ProxyCommand for long sessions.

**Removal condition:** Remove the carry when stigenai stops using it, or when upstream adds the same behavior.

## Task cpu and memory caps in ax-server

**Bead:** `ax-m1q` · **Branch:** `stigenai/deploy` · **Upstream status:** `upstream-candidate`

**Upstream files edited:**

- `cmd/ax-server/main.go`
- `internal/apivalidation/common.go`
- `internal/server/server.go`
- `docs/manifests.md`

**Tests:**

- `cmd/ax-server/main_test.go`
- `internal/apivalidation/common_test.go`
- `internal/server/server_test.go`

**Notes:** `--max-task-cpu` and `--max-task-memory` (env `AX_MAX_TASK_CPU`, `AX_MAX_TASK_MEMORY`) are empty by default, and an empty value turns the cap off. The overlay must set them. Donation branch: `donate/task-resource-caps`.

**Reason:** A task above the size of the largest worker is accepted and then waits in Pending for ever. CreateTask now rejects it when a cap is set.

**Removal condition:** Remove the carry when upstream merges an equal change.

## Task command stop grace period

**Bead:** `ax-wtb` · **Branch:** `stigenai/deploy` · **Upstream status:** `upstream-candidate`

**Upstream files edited:**

- `runner/runner.go`
- `cmd/ax-runner/main.go`
- `docs/sandbox.md`

**Tests:**

- `runner/runner_test.go`

**Notes:** `--stop-grace-period` (env `AX_STOP_GRACE_PERIOD`) keeps the upstream 10 s default. The fork must set `AX_STOP_GRACE_PERIOD=90s` in its task images or template env, and the pod termination grace must be longer than 90 s. Donation branch: `donate/runner-stop-grace-period`.

**Reason:** A node drain or a Spot interruption stops a task with SIGTERM, and 10 s is too short for a worker to commit and push.

**Removal condition:** Remove the carry when upstream merges an equal change.

## ax CLI dials ax-server with TLS

**Bead:** `ax-u1x` · **Branch:** `stigenai/deploy` · **Upstream status:** `upstream-candidate`

**Upstream files edited:**

- `client/client.go`
- `cmd/ax/main.go`

**New files:**

- `internal/tunnel/transport.go`

**Tests:**

- `client/client_test.go`
- `internal/tunnel/transport_test.go`

**Notes:** Only an `https://` server URL dials with TLS. A bare `host:port` stays plaintext, as upstream. Upstream already has the router mTLS dial (`tunnel.RouterTLSConfig`). Donation branch: `donate/cli-tls`.

**Reason:** Upstream `client.Dial` removes the scheme and dials plaintext, so the CLI cannot reach an ax-server behind TLS.

**Removal condition:** Remove the carry when upstream merges an equal change.

## ax-server TLS listener with cert reload, --plain-addr

**Bead:** `ax-bo9` · **Branch:** `stigenai/deploy` · **Upstream status:** `upstream-candidate`

**Upstream files edited:**

- `cmd/ax-server/main.go`

**New files:**

- `cmd/ax-server/tls.go`

**Tests:**

- `cmd/ax-server/tls_test.go`

**Notes:** `--tls-cert-file` and `--tls-key-file` serve `--addr` with TLS, and the files reload when they change. `--plain-addr` adds a plaintext listener for probes and the ax tunnel. All are off by default. Donation branch: `donate/server-tls`.

**Reason:** Upstream ax-server has a plaintext h2c listener only.

**Removal condition:** Remove the carry when upstream merges an equal change.

## Bearer-token caller auth (AX_AUTH_TOKEN)

**Bead:** `ax-cyt` · **Branch:** `stigenai/deploy` · **Upstream status:** `upstream-candidate`

**Upstream files edited:**

- `README.md`
- `client/client.go`
- `cmd/ax-server/main.go`
- `cmd/ax/main.go`
- `internal/server/server.go`

**Tests:**

- `client/auth_test.go`
- `cmd/ax-server/main_test.go`
- `cmd/ax/main_test.go`
- `internal/server/auth_peer_test.go`
- `internal/server/auth_test.go`

**Notes:** `AX_AUTH_TOKEN_FILE` (`client.Options.AuthTokenFile`, bead `ax-gh9.28`) reads the token on each call. With `AX_AUTH_TOKEN` set, every gRPC call must send `authorization: Bearer <token>`. The server compares it in constant time, and `/healthz` stays open. `client.Dial` sends the token only over TLS or to a loopback address. With caller auth on, the server also refuses every gRPC call that uses plaintext from a non-loopback peer (bead `ax-cthp3f`). Off by default. `ax-server --require-auth` (bead `ax-jlq755`) stops the server at startup if `AX_AUTH_TOKEN` and `AX_OIDC_ISSUERS` are both unset or empty. A stack rebase must keep this flag. Donation branch: `donate/server-auth`, based on `donate/cli-tls`.

**Reason:** Upstream ax-server accepts every caller.

**Removal condition:** Remove the carry when upstream merges an equal change.

## OIDC caller auth (AX_OIDC_ISSUERS)

**Bead:** `ax-gh9.28` · **Branch:** `stigenai/deploy` · **Upstream status:** `upstream-candidate`

**New files:**

- `internal/oidcauth/oidcauth.go`
- `internal/oidcauth/BUILD.bazel`

**Upstream files edited:**

- `MODULE.bazel`
- `README.md`
- `go.mod`
- `go.sum`
- `cmd/ax-server/BUILD.bazel`
- `cmd/ax-server/main.go`
- `internal/server/BUILD.bazel`
- `internal/server/server.go`

**Tests:**

- `cmd/ax-server/main_test.go`
- `internal/oidcauth/oidcauth_test.go`
- `internal/server/oidc_test.go`

**Notes:** `AX_OIDC_ISSUERS` lists trusted issuers, and ax-server accepts their JWTs beside `AX_AUTH_TOKEN`. An unlisted issuer causes no fetch. Off by default. Builds on the Bearer-token caller auth carry. New module: `github.com/coreos/go-oidc/v3`.

**Key trust:** `ax-server` reads the keys of an issuer again only when no cached key verifies a token signature. A signature that a cached key verifies causes no key read. There is no periodic refresh. A failed read keeps the old keys. A response that `ax-server` replays within 10 seconds can return the old key set. So a removed key can stay trusted with no time limit. The trust ends only when a later read succeeds with a key set without that key, or when `ax-server` restarts. To revoke a key now, remove it at the issuer, then restart `ax-server`.

**Reason:** One static token does not tell who calls.

**Removal condition:** Remove the carry when upstream merges an equal change.

## ax ssh: one retry on a 421 from atenet-router

**Bead:** `ax-ifv` · **Branch:** `stigenai/deploy` · **Upstream status:** `upstream-candidate`

**Upstream files edited:**

- `cmd/ax/main.go`
- `internal/guest/client.go`

**New files:**

- `cmd/ax/ssh_stale.go`

**Tests:**

- `cmd/ax/ssh_stale_test.go`
- `internal/guest/stale_test.go`

**Notes:** Upstream v0.4.0 already sends `ax ssh` only through atenet-router, and `ATENET_ROUTER_ADDR` replaces the fork's `AX_ROUTER` (so `ax-p6s` has no commit). This carry keeps only the retry. Donation branch: `donate/ssh-stale-retry`.

**Reason:** After an actor moves, atenet-router can answer 421 once. `ax ssh` then fails, but a second try works.

**Removal condition:** Remove the carry when upstream merges an equal change.

## ax ssh: TLS and an auth header for ATENET_ROUTER_ADDR

**Bead:** `ax-gh9.18` · **Branch:** `stigenai/deploy` · **Upstream status:** `upstream-candidate`

**Upstream files edited:**

- `cmd/ax/main.go`
- `cmd/ax/BUILD.bazel`
- `internal/guest/client.go`

**Tests:**

- `cmd/ax/router_auth_test.go`

**Notes:** An `https://` `ATENET_ROUTER_ADDR` dials with TLS and trusts `AX_CA_FILE`. `ATENET_ROUTER_AUTH` is the full `authorization` header value. gRPC refuses to send it over plaintext. An `http://` address and a bare `host:port` stay plaintext. Uses `tunnel.TLSConfig` from the `ax-u1x` carry.

**Reason:** Upstream removes the `https://` scheme and dials plaintext. The Substrate 1.1 router has no plaintext port, so a caller with no kube context cannot run `ax ssh`.

**Removal condition:** Remove the carry when upstream merges an equal change.

## Profile workerLabels and default worker labels

**Bead:** `ax-d9n` (also carries `ax-6tw`) · **Branch:** `stigenai/deploy` · **Upstream status:** `upstream-candidate`

**Upstream files edited:**

- `pkg/apis/v1alpha1/common.proto`
- `pkg/apis/v1alpha1/common.pb.go` (generated)
- `internal/controller/profile.go`
- `internal/controller/task.go`
- `internal/controller/workspace.go`
- `internal/apivalidation/common.go`
- `cmd/ax-server/main.go`
- `docs/manifests.md`
- `docs/installation.md`

**Tests:**

- `internal/controller/profile_test.go`
- `internal/apivalidation/common_test.go`
- `internal/apivalidation/task_test.go`

**Notes:**

- `spec.profile.workerLabels` (Profile field 4) becomes the `workerSelector.matchLabels` of the actor template, and it enters the template-name hash only when it is set. `TestResolveProfileTemplate_WorkerLabels` pins the old name for a profile with no labels.
- `--default-worker-labels` (env `AX_DEFAULT_WORKER_LABELS`, `key=value,...`) applies to a profile that builds a template and sets no labels. It is empty by default. The overlay sets `workload=ax`.
- It replaces the old `spec.workerLabels` of `ax-6tw` and the sandboxClass of `ax-d9n`. Callers must move `spec.workerLabels` to `spec.profile.workerLabels`.
- The name is not `workerSelector`, because upstream #580 rejects that name on purpose.
- Donation branch: `donate/profile-worker-labels`. On upstream `main` it uses the declarative `+k8s:` validation tags.

**Reason:** Tasks must run only on the WorkerPool that is for them. For example, normal tasks must stay off the `sluis` pool.

**Removal condition:** Remove the carry when upstream merges an equal change.

## ResourceExhausted when the worker pool is full

**Bead:** `ax-gh9.17` · **Branch:** `stigenai/deploy` · **Upstream status:** `upstream-candidate`

**Upstream files edited:**

- `internal/server/server.go`
- `internal/server/BUILD.bazel`

**Tests:**

- `internal/server/substrate_error_test.go`

**Notes:** `substrateError` returns `codes.ResourceExhausted` when the Substrate error has that code. Fabriek `isCapacityWait` reads this code (ax-gh9.14).

**Reason:** In v0.4.0, a resume into a full pool returns gRPC `Internal`. A client cannot tell a full pool from a real fault.

**Removal condition:** Remove the carry when upstream maps ResourceExhausted in `substrateError`.

## WaitingForCapacity when no worker has room (dropped)

**Bead:** `ax-16h` · **Branch:** `stigenai/deploy` · **Upstream status:** `dropped`

**Upstream files edited:**

- none

**Tests:**

- none. Upstream `v0.4.0` guards the behavior: `TestClient_ResumeActor_ResourceExhaustedNotRetried` in `internal/substrate/client_test.go`, and the `ResourceExhausted` step in `cmd/ax/promote_test.go`.

**Notes:**

- The carry stored state `Queued` and the `Ready` reason `WaitingForCapacity` when `ResumeActor` returned `ResourceExhausted`. Upstream #789 removed `TASK_STATE_QUEUED`.
- Upstream #779 and #785 mean that `Resume` (`internal/controller/task.go`) sets no condition when `ResumeActor` fails. `ResumeTask` (`internal/server/server.go`) stores no state when `Resume` fails. The task stays `Suspended`, and the next `ResumeTask` call tries again.
- One difference remains. `substrateError` returns gRPC `Internal` for `ResourceExhausted`, because `substrate.IsTransientError` does not accept that code. The carry returned `Unavailable`. Fabriek read the reason in `isCapacityWait`. It must read the code and the message now.
- Donation branch `donate/resume-capacity` is obsolete.

**Reason:** A full pool no longer marks the task as failed on `v0.4.0`.

**Removal condition:** None. Add the carry again only if a caller needs `Unavailable` for `ResourceExhausted`.

## WorkerPool ax and its measure scripts

**Bead:** `ax-rrr` · **Branch:** `stigenai/deploy` · **Upstream status:** `fork-only`

**Upstream files edited:** none.

**New files:**

- `deploy/stigenai/workerpool.yaml`
- `deploy/stigenai/measure-workerpool.sh`
- `deploy/stigenai/measure-workerpool-cpu.sh`

**Tests:** none. Validate the manifest with `kubectl apply --dry-run=server -f deploy/stigenai/workerpool.yaml` on the Substrate 1.0 cluster.

**Notes:**

- The pool is on `ate.dev/v1` with `sandboxClasses: [{name: gvisor}]`. The worker binary is `ateworker-gvisor`.
- Substrate matches a template `worker_selector` against the pool `metadata.labels` (`workload: ax`).
- `spec.workerImage` (ateworker-gvisor v1.1.0-stigenai.2 by digest) and the `nodeSelector` value `ate.dev/substrate-version: v1.1.0-stigenai.2` come from the Substrate 1.1 install.
- The other pools (`sluis`, `factory-manager`, `ax-microvm`) are in `nix-fleet-hosts`.

**Reason:** The pool size and limits are stigenai fleet sizing. The comments in the file keep the sizing history.

**Removal condition:** none. It is fleet config.

## stigenai deploy overlay

**Bead:** `ax-h83` · **Branch:** `stigenai/deploy` · **Upstream status:** `fork-only`

**Upstream files edited:** none.

**New files:**

- `deploy/stigenai/kustomization.yaml`

**Tests:** none. Check it with `kubectl kustomize --load-restrictor LoadRestrictionsNone deploy/stigenai`, then `kubectl apply --dry-run=server` on the output.

**Notes:**

- The base is `deploy/ax-server.yaml`. The overlay adds `workerpool.yaml` (`ax-rrr`).
- The operator applies `deploy/postgres.yaml` alone first. Kustomize refuses its second `ax-system` Namespace.
- `ax-server`: TLS on 8443 with Secret `ax-server-tls`, plaintext on 8080, `AX_MAX_TASK_CPU=6`, `AX_MAX_TASK_MEMORY=16Gi`, `AX_DEFAULT_WORKER_LABELS=workload=ax` and `AX_AUTH_TOKEN` from Secret `ax-server-auth`, which is mandatory.
- `AX_OIDC_ISSUERS` trusts the Substrate actor JWT issuer `https://idp.ate-system.svc` for the subject `actor/factory/f-manager` and the audience `ax-server` (ax-gh9.28). An image without OIDC support ignores it.
- `ax-server-from-egress.yaml` lets the egress gateway reach port 8443, because the factory manager calls `ax-server` from a task. The upstream policy refuses it.
- The WorkerPool limit is 16448Mi: Substrate 1.1 reserves 64Mi per worker, and two 8Gi tasks must fit.
- The `ax-server` and `ax-runner-volume` images come from this stack (ax-gh9.3, built 2026-12-04, linux/amd64). If the stack changes, rebuild both and update their digests in the overlay.
- The overlay sets no default task image, no default task memory and no snapshot bucket. Callers set the image and the memory. Substrate sets the snapshot location.

**Reason:** The overlay holds stigenai images, caps, labels and Secrets.

**Removal condition:** none. It is fleet config.

## ax-router-proxy

**Bead:** `ax-gh9.19` · **Branch:** `stigenai/deploy` · **Upstream status:** `fork-only`

**Upstream files edited:** none.

**New files:**

- `deploy/stigenai/router-proxy/`

**Tests:** `deploy/stigenai/router-proxy/test.sh` (needs Docker).

**Notes:**

- Envoy checks a Basic credential, permits only actors in atespace `factory`, removes the credential and calls atenet-router with its pod certificate.
- `kustomization.yaml` lists the two Secrets and the SPIFFE ID that must exist first.
- The deploy overlay does not include it. Apply it on its own.

**Reason:** The Substrate 1.1 router accepts only listed SPIFFE identities, and each one can reach every actor. The factory manager is a task, so it has no pod certificate, and a certificate must not go into its VM.

**Removal condition:** Remove it when atenet-router can authorize a caller for one atespace and the manager can authenticate to it.

## FUSE for microvm tasks through workerLabels

**Bead:** `ax-gh9.15` · **Branch:** `stigenai/deploy` · **Upstream status:** `fork-only`
**Upstream files edited:**

- `docs/manifests.md`

**Tests:** none. The label key is covered by `TestParseWorkerLabels` (a key with a prefix) and `TestResolveProfileTemplate_WorkerLabels`.

**Notes:**

- PR #54 (`d6e493e`, `c61d13b`, `195f408` on the `v0.3.1` branch) added `spec.guestDevices`. This stack does not port it. The v0.4.0 carry `ax-d9n` already sets `worker_selector.match_labels` from `spec.profile.workerLabels`, and v0.4.0 has no sandbox class. A profile with `workerLabels: {ate.dev/guest-device-fuse: "true"}` selects only the FUSE pool, keeps the old template names when the labels are empty, and works for a `microvm` pool.
- The commit documents this in `docs/manifests.md`.
- The task capabilities that FUSE needs (`SYS_ADMIN`, and `SETUID` and `SETGID` for LayerFS) are not a v0.4.0 profile field. This carry does not add them. See `ax-gh9.15` for the follow-up if they are needed.

**Reason:** The `ax-microvm-fuse` pool needs tasks that select it.

**Removal condition:** Remove it when upstream documents the same, or when `ax-d9n` leaves the stack.

## Task command starts as root when the image asks for it

**Bead:** `ax-gh9` · **Branch:** `pool-ax-10` · **Upstream status:** `upstream-candidate`

**Upstream files edited:**

- `cmd/ax-runner/main.go`
- `docs/sandbox.md`

**Tests:** none in Go. `runner/runner_test.go` covers `Config.DropPrivileges`. The factory manager start on k0s-agents covers the variable.

**Notes:** `AX_DROP_PRIVILEGES=false` in the image env sets `Config.DropPrivileges`. The default stays: UID 1000. The Fabriek worker image sets it.

**Reason:** `factory worker serve` and `factory manager host` start as root, give files to the user `worker` (UID 1001) and then change to that user.

**Removal condition:** Remove the carry when the Fabriek images work with a start as UID 1000.

## Count of actors that have no stored task

**Bead:** `ax-vrrue3` · **Branch:** `stigenai/deploy` · **Upstream status:** `upstream-candidate`

**Upstream files edited:**

- `cmd/ax-server/main.go`
- `docs/observability.md`
- `internal/substrate/substratetest/server.go`

**New files:** `internal/server/orphans.go`.

**Tests:** `internal/server/orphans_test.go`.

**Reason:** A failed create can leave an actor with no task row. The count and log show these actors.

**Removal condition:** Remove the carry when upstream reports these actors or saves the task before it creates the actor.

## Task snapshot reservation in the memory and PostgreSQL stores

**Bead:** `ax-j5i` · **Branch:** `stigenai/deploy` · **Upstream status:** `upstream-candidate`

**Upstream files edited:**

- `internal/store/store.go`
- `internal/store/memory/store.go`
- `internal/store/memory/store_test.go`
- `internal/store/memory/BUILD.bazel` (from the carry `ax-k2q`)
- `internal/store/postgres/store.go`
- `internal/store/postgres/schema.go`
- `internal/store/postgres/schema.sql`
- `internal/store/postgres/BUILD.bazel` (from the carry `ax-k2q`)

**New files:** `internal/store/memory/snapshot.go`, `internal/store/memory/export_test.go`, `internal/store/postgres/snapshot.go`, `internal/store/postgres/snapshot_test.go`.

**Tests:** `internal/store/memory/store_test.go`: `TestSnapshotReservation`, `TestSnapshotWriteConflict`, `TestSnapshotReservationRelease`, `TestSnapshotReservationRace`, `TestOpaqueKeys`, `TestListOrderByKey`. `internal/store/postgres/snapshot_test.go`: `TestSnapshotReservation`, `TestSnapshotWriteConflict`, `TestSnapshotReservationRelease`, `TestSnapshotReservationRace`, `TestSnapshotReservationRestart`, `TestSchemaStartWithTaskWrite`, `TestSnapshotReadFailure`, `TestSnapshotWriteFailure`, `TestSnapshotBadTaskData`. These tests need `AX_TEST_POSTGRES_URL`.

**Notes:** `SnapshotReserver` reserves a task for a snapshot. While the reservation exists, `SaveTask`, `UpdateTaskStatus` and `DeleteTask` return `ErrTaskConflict`. No production code takes a reservation. Each identity value must be non-empty UTF-8 without NUL (`store.ValidIdentity`), because PostgreSQL cannot keep other values. The memory store keys resources by a struct, so names with `:` stay distinct. The PostgreSQL store keeps the reservation in the `tasks.snapshot_reservation` column, outside the task data. SQL NULL alone means free. The column is additive: an old binary does not read it, so stop all old writers before a feature takes reservations.

**Reason:** A snapshot operation must block other writes to its task.

**Removal condition:** Remove the carry when upstream has an equivalent task reservation.

## Task operation admission in the memory and PostgreSQL stores

**Bead:** `ax-i79rfj` · **Branch:** `stigenai/deploy` · **Upstream status:** `upstream-candidate`

**Upstream files edited:** `internal/store/store.go`, `internal/store/memory/store.go`, `internal/store/postgres/store.go`, `internal/store/postgres/store_test.go`, `internal/store/postgres/schema.go`, `internal/store/postgres/schema.sql`. Files of earlier carries: `internal/store/memory/snapshot.go`, `internal/store/memory/export_test.go`, `internal/store/postgres/snapshot.go` and both `BUILD.bazel` files.

**New files:** `operation.go` and `operation_test.go` in `internal/store/memory` and `internal/store/postgres`, and `internal/store/storetest`.

**Tests:** `TestTaskOperations` (shared suite, both stores) and the other `TestTaskOperation*` tests. The PostgreSQL tests need `AX_TEST_POSTGRES_URL`.

**Notes:** `TaskOperator` gives each ordinary operation on a task name its own token row. A current row stops writes without its token. Any row stops `ReserveSnapshot`. Capture stays disabled. The table `task_operations` is additive. An old binary ignores it. Stop all old writers before a feature takes reservations.

**Reason:** A snapshot must wait while an ordinary operation can still take effect.

**Removal condition:** Remove the carry when upstream has an equivalent task admission.

## Single-attempt task tag adapter

**Bead:** `ax-7a105c` · **Branch:** `stigenai/deploy` · **Upstream status:** `upstream-candidate`

**Upstream files edited:**

- `internal/substrate/BUILD.bazel`

**New files:** `internal/substrate/tasktag.go`.

**Tests:** `internal/substrate/tasktag_test.go`.

**Notes:** `SuspendTaskForTag`, `CreateTaskTag` and `GetTaskTag` each send one RPC. `ListTaskTags` sends one RPC for each page. No method retries. A workspace setup actor name or a `ws-<16 hex>-` tag name causes an error before any RPC. Errors carry a fixed message. No production code calls them.

**Reason:** The workspace tag paths retry and delete tags. A task tag must not use those paths.

**Removal condition:** Remove the carry when upstream has an equivalent adapter.

## Snapshot transitions and tag claims in the memory and PostgreSQL stores

**Bead:** `ax-cvcasp` · **Branch:** `stigenai/deploy` · **Upstream status:** `upstream-candidate`

**Upstream files edited:** `internal/store/memory/store.go`. Files of earlier carries: `internal/store/memory/snapshot.go`, `internal/store/memory/export_test.go`, `internal/store/BUILD.bazel` and `internal/store/memory/BUILD.bazel`.

**New files:** `internal/store/snapshot.go`, `internal/store/memory/snapshot_test.go`, `internal/store/storetest/snapshot.go`, and `internal/store/postgres/dispatch_test.go`.

**PostgreSQL files:** `internal/store/postgres/snapshot.go`, `schema.sql`, `schema.go`, `snapshot_test.go`, `store_test.go`, and `BUILD.bazel` in that directory. The shared suite also uses `internal/store/storetest/BUILD.bazel`.

**Tests:** Both stores run `TestSnapshotDispatchCAS`, `TestSnapshotTagClaim`, and `TestSnapshotProvenance`. PostgreSQL tests also cover restart, corrupt state, transaction faults, lock order, and schema upgrades.

**Notes:** `SnapshotTransition.Apply` holds the forward-only phase rules. `SnapshotDispatcher` claims one (atespace, tag name) and keeps the terminal record. No production code calls it, and capture stays disabled. PostgreSQL adds the `snapshot_operations` table at startup without a backfill. Keep the table on rollback to preserve provenance. Before capture activation, stop any replica that lacks the snapshot reservation barrier.

**Reason:** A restart or a stale worker must not send a second suspend or create.

**Removal condition:** Remove the carry when upstream has an equivalent snapshot protocol.

## Task operation checks in ax-server

**Bead:** `ax-wa5s3g` · **Branch:** `stigenai/deploy` · **Upstream status:** `upstream-candidate`

**Upstream files edited:** `internal/server/server.go`, `internal/server/status_test.go`, `internal/controller/task.go`, `internal/controller/actorhttp.go`, `internal/controller/actorhttp_test.go`, `internal/controller/workspace.go`, `internal/substrate/client.go`, `internal/substrate/substratetest/server.go`, `internal/metadata/server.go`, `internal/store/store.go`, and the `BUILD.bazel` files of these packages.

**New files:** `internal/substrate/dispatch.go`, `internal/substrate/substratetest/refuse.go`, `internal/controller/export_test.go`, and the `dispatch_test.go`, `dispatch_internal_test.go` and `operation*_test.go` files.

**Tests:** `TestTaskOperation*`, `TestDispatchInterceptorReadPrefixes`, `TestSnapshotConcurrentResumeDelete`, `TestSnapshotTaskRecreation`, `TestClientClose`, `TestWaitWorkspaceReady_NoRouter` and `TestRunnerResponseHeader`. The PostgreSQL subtests need `AX_TEST_POSTGRES_URL`.

**Notes:** `CreateTask`, `DeleteTask`, `SuspendTask` and `ResumeTask` admit one operation each. These methods check the token before each Substrate mutation, runner request and task write. A Workspace snapshot tag build inside `CreateTask` is a part of that operation. A build inside `CreateWorkspace` is not, and the cleanup of a setup actor is not. grpc-go can send a refused stream again inside one call, so ax-server checks the token for that send too. A tracked mutation uses a second Control connection with gRPC policy retries off. All other calls keep the policy retries. The store text can name the token. A conflict or an admission error reaches the caller without that text. For a tracked request, the runner client uses HTTP/1.1 only, opens a new connection and follows no redirect. HTTP/2 sends a refused stream again with no check. A caller that lost the name gets `FailedPrecondition`. If the result of a request is unknown, ax-server keeps the operation row and logs one warning with `atespace`, `task`, `token` and `method`. Do not remove such a row because of its age. The request can still take effect. A retained row stops `ReserveSnapshot` of that name.

The runner adds the header `X-AX-Runner: 1` to its replies. A reply from an older runner, other than a 2xx or a 4xx (not 408), leaves the operation open. Use the new runner image first. Stop all old ax-server replicas before you rely on the checks.

**Reason:** A stale caller must not change the task or the actor of the next caller.

**Removal condition:** Remove the carry when upstream has an equivalent check.

## Store and lock fault text in ax-server

**Bead:** `ax-x8ebcv` · **Branch:** `stigenai/deploy` · **Upstream status:** `upstream-candidate`

**Files:** `internal/store/opaque.go`, `internal/store/opaque_test.go`, and the RPC and workspace controller files and tests in `internal/server` and `internal/controller`.

**Tests:** `TestOpaque`, `TestSnapshotFaultText`, `TestWorkspacePrewarm_StoreFaultStatus`, `TestTaskOperationWrites`, `TestTaskDispatchDeadline`, `TestStoreFaultSweep`, `TestSubstrateFaultText`, and `TestLockDeadlineText`.

**Reason:** A store fault can reveal database details. The server logs the cause and returns safe text with the existing gRPC code.

**Removal condition:** Remove the carry when upstream masks the same faults.

## Fail closed on the setup gateway

**Bead:** `ax-tycbll` · **Branch:** `stigenai/deploy` · **Upstream status:** `candidate`

**Upstream files edited:** `internal/controller/task.go`, `internal/controller/workspace.go`, `internal/controller/workspace_test.go`, `internal/server/server.go`, and the `BUILD.bazel` files of these two packages. File of an earlier carry: `internal/server/substrate_error_test.go`.

**New files:** `internal/controller/setup_gateway_test.go` and `internal/server/setup_gateway_test.go`.

**Tests:** `TestTaskManager_SetupGateway`, `TestCreateTask_SetupGateway` and `TestSubstrateError_FailedPrecondition`.

**Notes:** A cold snapshot build reads `spec.setup.gateway` before it creates a setup actor. If the read fails, the build creates no setup actor. A missing Gateway gives `FailedPrecondition`. A task whose snapshot tag is ready does not read the Gateway.

**Reason:** A setup run must not run without the egress rules that the Workspace names.

**Removal condition:** Remove the carry when upstream fails on this read error.
