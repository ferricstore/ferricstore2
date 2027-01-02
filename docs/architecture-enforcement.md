# Executable architecture enforcement

This M0 infrastructure gate checks the reviewed workspace boundaries. It does
not execute workflow behavior or certify Elixir parity. Run `cargo arch`, or
`cargo +1.99.0 test -p wf-architecture-tests --locked`, from the checkout root.
The same tests run through `scripts/check.sh` with warnings denied.

## Declared Cargo graph and complete coverage

[`architecture/policy.toml`](../architecture/policy.toml) classifies all twelve
production and four tooling packages (three from M0, and `wf-proofs` from
[ADR-040](adr/040-proven-twins-of-consensus-rules.md)). The checker requests locked, offline
`cargo metadata --no-deps --format-version=1` without a host/target/feature
filter. It inspects each package's **declared** dependencies, including inactive
optional, target-specific, build and dev edges. The resolved active graph alone
would miss those declarations. First-party dependency renames retain their
original package identity and workspace path.

Normal production edges follow [the architecture](architecture.md). Build
edges currently have an empty allowlist. A runtime package may name a tooling
package as a dev dependency only, and only those its policy lists:
`wf-test-support`, and for `wf-consensus` also `wf-proofs` (ADR-040). Dev
permission does not permit imports in shipped source: runtime source names a
tooling crate only inside `#[test]` functions and inline `cfg(test)` modules
(a test module in its own file is read without its declaration's `cfg`). Runtime
normal/build edges into any tooling crate fail. Production
external dependency allowlists start empty, including dev/build declarations.
Tooling external dependencies have exact version, source, feature and default
feature classifications. New packages, crate directories, features, external
dependencies and unsupported target kinds fail until policy is reviewed.

The supported feature profile is `default`, with no declared workspace-package
features. A new valid profile requires an ADR, policy and CI checks; blindly
enabling every future feature is not the supported matrix. Missing classified
members, empty source selections, fixture compiler targets, custom-build and
proc-macro targets are errors. Parser or Cargo failures return failed checks,
never passing empty reports.

## Syntax, facades and safety

Every manifest inherits package metadata and workspace lints without local
overrides. Root lint requirements include rustc/rustdoc documentation rules,
`rust_2018_idioms`, forbidden unsafe, Clippy all/pedantic and the selected
unwrap/expect/panic/todo/unimplemented/dbg/await-holding-lock restrictions.
Every compiler target root must declare `#![forbid(unsafe_code)]`. The syntax
visitor independently rejects unsafe blocks/functions/impls/traits/FFI and
inspects every first-party tooling source as well as production code.

Production root modules and facade visibility are fully classified. Pure types,
domain and wire source may reference only a conservative set of value-oriented
standard-library modules; clock, environment, filesystem, network, thread,
atomic and synchronization paths are excluded. Pure source rejects async/await,
global statics and effect macros. Domain Cargo dependencies are std plus
`wf-types`, with no approved external helper yet.

`wf-wire` may reference only `wf_domain::value`. That value module may not
import/re-export other domain modules. Worker ports are restricted to
`wf_ports::client`; that facade may not import/re-export server port siblings or
non-value domain modules. Worker wire paths are restricted to the private
`client::http` and `client::tcp` modules. Their module ancestors remain private,
and public re-exports through `client` fail. Import groups, aliases, Cargo
renames, glob imports/re-exports and qualified references are inspected.

`vec!`, `format!`, `write!` and `matches!` are the currently approved production
expression macros. Their supported argument grammars are parsed and recursively
visited, including vector repeats and match guards; unparseable arguments fail.
The supported `write!` form requires a destination and a string literal followed
by comma-separated expressions or named assignment arguments. The destination
and every argument receive the same effect, unsafe and dependency checks as
ordinary expressions. Missing or nonliteral format arguments fail closed.
Other runtime macros, code includes, module path redirection and archunit ignore
directives require a new audit gate. The `archunit: ignore` directive is rejected
independently because the evaluated upstream release deliberately omits that
dependency from its own graph. Tooling can use owned fixture includes and I/O.

`include_str!` is approved only in the modules that `embedded_file_modules`
names in `architecture/policy.toml`
([ADR-038](adr/038-http-api-and-console.md): the console's files). Its one
argument is a string literal whose parts are plain file names, so the path
stays under the module's own directory and a build reads nothing else.
Anywhere else, or with any other argument, it fails. Controls live in
`src/tests/runtime_rules/embedded_files.rs`.

ARCH-M2-PROTECTED-PURGE1-PRECISION2 audits three exact test helper imports:
`wf-storage/tests/durable_log/main.rs` imports `disk_backend` from
`../state_store/faults/backend.rs`; `wf-node/tests/snapshot_recovery/main.rs`
imports `fixture_data` from `../recovery/fixtures/shared.rs` and `disk_backend`
from `../../../wf-storage/tests/state_store/faults/backend.rs`. The checker
requires actual integration-test origin, the exact package and declared module,
and a literal matching path. Nested, renamed, malformed and production imports
remain rejected, including production modules marked `cfg(test)`. All helper
bodies still receive the ordinary source checks.

No lint allowances are needed by this implementation. A future test exception
must name one specific Clippy lint on a test function and provide a meaningful
`reason`; whole-group, module-wide, unreasoned and production suppressions fail.
Review still decides whether a syntactically accepted reason is appropriate.

## Panic lints and runtime effects (ADR-010)

The root lint table also denies `unreachable`, `string_slice`, `get_unwrap`,
`unwrap_in_result`, `let_underscore_must_use`, `mem_forget`, `exit` and
`fallible_impl_from`; the manifest check refuses a weaker table.

`tests/lint/panic-ratchet.py` (run by `scripts/check.sh`) holds production
code to `indexing_slicing`, `arithmetic_side_effects` and `panic_in_result_fn`
with per-file counts in `architecture/panic-baseline.json`. Counts may not
rise, new files start at zero, and a fall requires `--update` so the baseline
stays exact.

For runtime production sources, the syntax checker allows `std::fs` only in
`filesystem_packages`, `sync_all`/`sync_data` only in `durable_sync_modules`,
and `std::thread::{spawn, Builder, scope}` only in `thread_owner_modules`, all
in `architecture/policy.toml`. Async code may not call `std::fs`, `std::net`,
`std::thread::sleep` or a non-awaited `sync_all`/`sync_data`/`recv`/
`recv_timeout`; synchronous closures and nested functions are outside async
context. Negative and positive controls live in `src/tests/runtime_rules.rs`.

## Source size

[ADR-003](adr/003-source-size-limits.md) limits every production Rust `src`
file to **400 physical lines**, including conditional source and nested test
modules. Tooling and integration-test/benchmark files may contain **600**.
Blank lines, documentation and comments count; LF/CRLF and a final line without
a newline are handled consistently. Preserved upstream snapshots and explicit
parser fixture data remain outside the first-party Rust selection.

The architecture checker enforces both boundaries in `cargo arch` and the
local/CI wrapper. There are no file-specific exemptions. Divide large files by
responsibility while preserving the module allowlist, pure domain and existing
public contracts. Clippy's long-function/argument checks remain enforced.

The root [`clippy.toml`](../clippy.toml) sets a maximum nesting depth of **4**,
cognitive complexity of **25**, and function length of **100 Clippy-counted
lines**. Nesting depth includes enclosing item scopes. These are project policy
limits; function length is measured separately from physical file size.
Workspace Clippy treats violations as errors across all targets, including
tests and benchmarks. Architecture tests reject missing configuration, changed
thresholds, and weakened nesting or complexity lint levels. The local/CI wrapper
explicitly selects the root configuration through `CLIPPY_CONF_DIR`.

## Archunit evaluation and compiler evidence

The [official archunit API](https://docs.rs/archunit/latest/archunit/) identifies
release 0.0.2 as syntax/file analysis without macro expansion. The exact release
is pinned **dev-only** after executable fixtures proved file/layer rejection of
forbidden imports, re-exports, aliases and qualified references, with positive
controls and strict empty file/layer selections. Workspace layer checks cover
all fifteen classified source scopes; Cargo/source checks supplement the
framework's ignored unclassified endpoints and item/visibility limitations.
The layer test reads its scopes from the policy (sixteen with `wf-proofs`).

Forbidden Rust lives under `crates/wf-architecture-tests/tests/fixtures`, as
parser/string data, outside workspace members and compiler targets. The tests
copy only explicit fixture inputs into isolated temporary projects. Real
consumer compilations first prove approved public facades compile, then require
the intended compiler errors for private worker/application modules (`E0603`),
HTTP/TCP consumers directly importing transitive ports (`E0432`), and forbidden
unsafe. The production API doctests additionally exercise their own dependency
contexts. These prove direct visibility/dependency boundaries; they do not
prove that every future public type is transitively capability-safe.

## Pins and audit boundaries

The current lockfile resolves the architecture tool's direct pins as follows:

| Dependency | Version | Scope / selected features |
|---|---|---|
| archunit | 0.0.2 | dev; default |
| serde_json | 1.0.151 | tooling; default |
| syn | 2.0.119 | tooling; default + full + visit |
| toml | 0.8.23 | tooling; defaults disabled, parse |
| tempfile | 3.27.0 | dev; default |

The pinned source manifests/API were inspected. TOML 0.8.23 meets the ordinary
manifest/policy grammar and unifies archunit's tool chain, avoiding four
duplicate dependency families from the initial TOML 0.9.8 draft. Remaining
versioned tooling duplicate/license decisions and actual cargo-deny results are
recorded in [the CI review](reviews/infrastructure-ci-review.md). Forbid applies
to first-party Rust; transitive dependency unsafe and advisory changes still
require the complete dependency audit.

## Proven twins (ADR-040)

`scripts/check.sh` runs Verus on `crates/wf-proofs`, in its part `lint`: the
pinned release in `.tools/verus` (installed by `scripts/install-verus.sh`,
which checks the archive's SHA-256), on Rust 1.100.1. A missing or different
release fails the wrapper with the install commands. The twins are also built
by the workspace toolchain with their proofs erased, under the same lints, and
the `wf-consensus` tests hold the real rules to them. Neither Verus nor `vstd`
enters a production build.

## Limits and next gates

This is conservative syntax and declared graph enforcement, not name/type
resolution or an effect system. It unions conditional branches, does not expand
procedural/attribute macros, and cannot prove transitive semantic purity through
every future facade, method, trait, dependency or generated artifact. Approved
expression macro inspection closes their visible token escape without claiming
general expansion. Future derives/macros, generated source/build scripts,
external pure helpers and richer public contract types require explicit source
and expansion review, supported profile/compiler checks, capability-focused
negative fixtures and an ADR/policy update. Deterministic ordering and correct
workflow semantics need later behavioral/model tests. Source text and test data
are not passing runtime parity evidence.

See [the architecture review](reviews/infrastructure-architecture-review.md)
for actual checks, reciprocal findings and dispositions, and
[CONTINUE.md](CONTINUE.md) for the next authorized work.

### Pure committed StepContinue boundaries

The [selected core contract](adr/004-committed-time-and-apply-admission.md#selected-pure-committed-stepcontinue-core)
uses the existing domain purity and ports/value classifications. Its source unit
children retain the runtime 400-line limit and every function remains within100
physical lines. The named architecture regression
`step_continue_core_stays_pure_and_server_side` checks approved imports, effect
refusal and value/client facade separation for these actual homes and types.
No parser, graph, allowlist, dependency or size-policy exemption is selected.

These source checks differ from the typed guard, generated-byte and entry-order
tests and the closed response/event boundary controls. The
[eight-mutation wire profile](adr/006-private-prepared-command-codec.md#selected-original-indexed-mutation-batch-composition)
stays closed. Neither source checks nor unit boundaries establish durable or
public operation support, the complete original case or Linux/macOS parity.

The separate M2-STEP-CODEC1 preparation facade and its input/wire children inherit
the pure ports classification by the exact namespace prefix
`log::record_batch::step_continue`. The existing
`state_value_codecs_and_response_parser_reject_effects` test exercises all three
actual homes. It genuinely failed before the stricter classification was saved
in b21f87f and repaired; no effect/dependency or source-size exemption was added.
Existing shared header purity also applies. This does not enable Fresh,
response, durable history/publication or recovery routing for Step.

M2-STEP-RESPONSE1 adds exact effect probes for the response facade and scan/write
children under that same existing pure prefix. The old atomic-start rejection
writer gains only server-private sibling visibility; its complete body remains
exact. No graph, parser, effect, size or lint exemption is selected. Response9 is
a new data grammar; older response and persistence profiles remain closed.

M2-STEP-FRESH1 adds the exact pure Step fresh-module probe. Its private sibling
owns point-gate and proposal composition using the existing opaque Fresh type.
The existing blob association function moves from the395-line scan to step,
preserving old specializations and charges; the scan is now358 lines. An explicit
intent10 singleton Step branch supplies payload-presence provenance, without
opening value-wrapper8/9 mode allowlists. Domain retained-profile validation is
factored into one private helper with the prior non10 behavior. No module,
dependency, effect, source-size or lint exemption is introduced.

### Pure committed StartAndClaim boundaries

The [selected atomic-start contract](adr/004-committed-time-and-apply-admission.md#selected-pure-committed-startandclaim-core)
uses existing command, create/claim, admission, batch and indexed-decision homes.
`start_and_claim_core_stays_pure_and_server_side` exercises their approved pure
imports, environment/async refusal and StartAndClaim/Operation value/client
facade separation. Production files remain within400 physical lines, tooling
within600 and every function within100; no parser, dependency, allowlist or size
exception is selected.

These source checks are distinct from the passing pure atomic behavior and
generated-owner admission tests. Shared legacy codecs and public/independent
profiles remain closed. Source enforcement does not establish public or durable
support, complete original scenarios or Linux/macOS parity.

The private atomic-start body selects four exact pure-source matches:
`log::record_batch::atomic_start`, its `codec` and `response` children, and
`response::scan`. The existing
`atomic_start_retained_profile_stays_pure_and_server_side` matrix covers approved
imports, filesystem/environment aliases, async/await, immutable/mutable globals
and unsafe blocks for each exact module. Each similarly named `_backend`
neighbor remains outside those clauses. All six client-facade exports stay
forbidden. No descendant-prefix or parser/allowlist exemption is added. Six
compiled runtime regressions were saved before body implementation; all six now
pass and the expanded matrix passes within all 50 architecture checks. Storage
and policy discovery have separate passing integration regressions; common
committed-log recovery remains a separate gate.

The selected private `state::transaction::atomic_start` consumer uses the same
namespace-boundary purity rule as the independent consumer, including nested
modules. Its `_backend` neighbor remains effectful. The existing matrix also
names `state::value::outcome::atomic_start` and its nested modules under the
existing pure storage-value rule. An executed missing-diagnosis regression
precedes the classifier repair; all 50 architecture checks now pass. No new
checker function, parser exemption, client export or size exception is added.

## Pure storage value boundary

ARCH-NEXT-M2-STATE-CONTRACT1-CREATE1 applies the existing pure-source rules to
exact `wf-storage::state::value` and its descendants, plus exact
`wf-ports::log::record_batch::response`. Transaction and backend responsibilities
remain effectful. Tests exercise approved pure imports and refusal of filesystem,
environment aliases, async behavior, global state, unsafe and hidden macro
effects. Neighboring effectful modules remain positive controls. Declared graph
mutations reject wire-to-ports/storage and storage-to-consensus edges; client
facade fixtures reject the new server capability and response helper exports.
These checks add no dependency or size exemptions and supply no indirect-call
effect proof. Borrow safety additionally requires compiler-backed trait docs.

ARCH-M2-RECORD-BATCH-PHASES1-CREATE1 additionally applies direct purity checks to
exact `wf-ports::log::record_batch`, its exact intent child and its phase child
and phase descendants. The existing test now exercises filesystem/environment
aliases, async/await, globals, unsafe and macro-hidden effects at those paths;
neighboring response_backend/phase_backend remain effectful positive controls.
The added rule has an executed missing-diagnosis RED before repair and focused
GREEN afterward. The five new exports are also refused by client-facade checks.

ARCH-NEXT-M2-PHYSICAL-FORMATS1-CREATE1 extends the same pure rule to exact
`wf-storage::state::key` and its descendants. Existing tests cover point/ordered
paths, nested descendants, filesystem reexports and neighboring effectful key
modules. The new history child inherits the existing value rule. No broader
storage purity rule, file/function limit exemption or dependency edge is added.

ARCH-M2-STATE-POINT-SCANS1-CREATE1 adds the actual record scan child to the
existing value-module test matrix. The descendant rule already applies; its
filesystem/alias/async/global/unsafe/macro refusals need no new exception.
Behavioral tests separately cover complete point binding, distinct ownership
caps and query/donor lifetimes. Source review verifies pre-copy admission and
shared parsing; the purity matrix alone does not establish those properties.

ARCH-M2-POINT-RETAINED-GATE1-CREATE1 uses existing pure domain/phase/key paths,
without a new policy exemption. Existing client-facade and wire/domain-value
fixtures now reject the point view/inspection exports at their actual paths.
The transaction remains an effect boundary. Compiler-backed behavior tests
separately exercise independent query/outcome lifetimes; direct source checks
do not establish same-revision physical observations or backend durability.

ARCH-M2-TOUCHED-INDEXED-INPUT1-CREATE1 adds exact
`wf-ports::log::record_batch::fresh` and its descendants to the same pure rule.
Its compiled missing-diagnosis test failed twice before repair; the focused
test then passed. The neighboring fresh_backend remains an effectful positive
control. Domain batch/indexed children already inherit domain purity. Existing
client, wire and domain-value checks reject the new server-only exports.
No dependency or source-size exemption is introduced. Borrowed touched facts
remain ordinary supplied values; these checks prove no physical provenance.


ARCH-M2-RECORD-BATCH-TRANSACTION1-CREATE1 keeps the domain policy projection
under existing domain purity and the new storage transaction children effectful.
The state-value test matrix exercises the actual new projection child and nested
path, while client/wire/domain-value fixtures reject its actual server-only
exports. The key encoders, shared borrowed record encoder and scalar scanner
getter inherit existing pure key/value rules. No source policy expansion or
missing-rule RED is attributed to these already-covered descendants. Focused
fixtures pass independently before source implementation; behavioral RED remains
separate. The native main/cases/fixtures are test tooling within600 physical lines;
five adapter/fault implementation files remain within400, all functions within100.
The same strict workspace lint tables apply to the isolated native manifest.

ARCH-PUBLIC-MUTATION-INGRESS1-CREATE1 applies the same direct purity rules to
exact `wf-ports::log::public_mutation` and its descendants. Negative controls
for the root and response child failed twice before the narrow classifier
repair; all42 architecture tests then passed. The named neighboring
`public_mutation_backend` stays effectful. `consensus::mutation` remains an
effect contract, and the worker client facade remains value-only. This adds
no dependency, source-size or lint exemption. The shared pure V1 registry is
the limited delegation recorded in ADR-005; actual authorization, same-writer
observations, retained publication and Linux/macOS durability need separate
executed evidence.
