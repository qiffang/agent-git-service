# Module Contracts

This document records the current implemented package boundaries for
`agent-git-service`. The runtime architecture uses one application metadata
database plus a Git store rooted at `GIT_REPO_DIR`.

## Core Invariant and Authority Split

The most important architectural invariant in this repo is that
`agent-git-service` is Git-backed. Repository content, history, refs, diffs,
merges, rebases, and Git transport semantics should stay grounded in real Git
behavior.

Authority is split by concern:

- `gitstore` owns Git-native repository state and operations.
- `db` owns higher-level relational metadata such as users, auth, issues, pull
  requests, reviews, labels, workflow records, and similar product state.
- `service` coordinates flows that need both Git-backed and DB-backed state.
- surface packages should respect that ownership instead of inventing parallel
  storage rules.

## High-Level Rules

- Transport packages decode requests, call `service`, and render responses.
- Business rules live in `internal/service`.
- GORM model definitions, migrations, and seed data live in `internal/db`.
- Git-native repository operations live in `internal/gitstore`.
- Git Smart HTTP protocol bridging lives in `internal/githttp`.
- `server` is the composition root; package constructors should not open global
  process resources behind the caller's back.

The public import surface is intentionally small:

- `config` exposes environment-backed startup configuration.
- `server` exposes the embeddable composition-root APIs (`New`, `Run`,
  `RunWikiReindex`, `Handler`, and `Shutdown`).
- Everything else in the root module remains internal-only unless documented
  otherwise.

## Package Ownership

| Package | Owns | May Depend On | Must Not Depend On |
|---|---|---|---|
| `apperrors` | sentinel application errors and helpers | stdlib | transport rendering |
| `connectedlogin` | configurable login URL, token exchange, userinfo claims | HTTP helpers, stdlib | service persistence |
| `config` | environment-backed configuration | stdlib | internal runtime packages |
| `crypto` | secret encryption primitives | NaCl dependencies, stdlib | service or DB policy |
| `db` | models, migrations, seed data | GORM, stdlib | service, router, transports |
| `embedding` | embedding client and vector search support | HTTP helpers, stdlib | transport packages |
| `githttp` | Git Smart HTTP CGI bridge | `service`, `gitstore`, HTTP stdlib | REST/GraphQL handlers |
| `gitstore` | bare repository filesystem layout and Git commands | go-git, `git` CLI, stdlib | service, DB, auth |
| `graphql` | GraphQL parsing, resolver dispatch, field filtering | `service`, DB model types | REST response helpers |
| `httputil` | bounded outbound HTTP helpers | stdlib | service policy |
| `logging` | structured logging helpers | stdlib/logging dependencies | DB or Git behavior |
| `mentions` | mention parsing and extraction helpers | stdlib | persistence or auth |
| `metrics` | Prometheus collectors and recorder facade | Prometheus client, stdlib | business-rule ownership |
| `middleware` | auth extraction, current-user context, request guards | `service`, `db` model types, logging/metrics helpers | transport handlers |
| `oauth` | OAuth device-flow endpoints and headless device approval API | `service`, middleware-compatible auth context | REST transform helpers |
| `oidc` | OIDC discovery, device flow, token verification | HTTP helpers, stdlib | service persistence |
| `randutil` | shared random-hex generation | crypto/rand, stdlib | callers' persistence rules |
| `ratelimit` | GitHub-compatible rate-limit snapshots | stdlib | transport handlers |
| `rest` | REST decoding and response orchestration | `service`, `rest/respond`, `rest/transform`, DB model types for shapes | direct GORM queries for business behavior |
| `router` | route registration and host rewrite | REST, GraphQL, Git HTTP, OAuth, middleware | direct DB/Git operations |
| `service` | business rules and orchestration | `db`, `gitstore`, embedding/OIDC helpers, metrics/logging | transport response packages |
| `testharness` | real-router integration harness | server-adjacent packages, TiDB test schemas | production-only process setup |
| `wikicatalog` | wiki catalog indexing support | DB/Git-adjacent helpers | transport routing |
| `wikiv2` | wiki V2 storage helpers | Git/storage helpers | transport routing |

## Auth Contract

`internal/middleware/auth.go` is the only package that extracts bearer, token,
and Basic-auth credentials from HTTP requests.

Authenticated routes use `TokenAuth`; discovery or public-capable routes use
`OptionalTokenAuth`. Both paths validate tokens through `service` and inject the
current `db.User` into request context for downstream code.

Embedded hosts may provide `server.WithAuthenticator(...)`. When the embedded
authenticator returns a trusted identity, middleware maps that identity into an
internal user through `service` and uses it as the current user for REST,
GraphQL, Git HTTP, OAuth approval, and optional-auth discovery paths.

When the token table is empty, any non-empty token is accepted as a
local-development convenience. Production deployments should seed explicit
tokens.

## Database Contract

`service.Service` owns the primary `*gorm.DB` handle. Production service code
should call `s.DBForCtx(ctx)` instead of directly reaching for
`s.DB.WithContext(ctx)` when there is a helper available. This keeps
transaction-scoped and test-scoped DB overrides working for background jobs and
integration harnesses.

`service.ContextWithDB(ctx, db)` and `service.DBFromContext(ctx)` are neutral
context-scoped DB override helpers. They are not a routing boundary.

Transport handlers should not query GORM directly for business decisions. If a
handler needs data, add or reuse a service method.

## Git Store Contract

`internal/gitstore` owns the physical bare-repository layout:

```text
GIT_REPO_DIR/{owner}/{repo}.git
```

Repository full names are logical GitHub-compatible identities. Git store code
must validate full names before mapping them to filesystem paths, and
write-sensitive operations must take the per-repository mutex.

Multi-file plumbing writes create blob/tree/commit objects separately from ref
publication. Callers that coordinate Git with another system of record persist
the prepared SHA first and then publish it with a parent CAS. Any process-local
tree cache must be bounded, transfer mutable ownership to only one preparer,
and validate the cached commit against the current branch parent.

`service` is responsible for deciding whether a caller may access a repository.
`gitstore` should not know about auth or DB permissions.

## Git HTTP Contract

`internal/githttp` bridges HTTP requests to `git-http-backend`.

- Auth middleware populates the current user before protected Git operations.
- `githttp` asks `service.HasRepoAccess(...)` for read/write authorization.
- `git-http-backend` remains responsible for protocol-level pack and ref
  negotiation.
- `git-receive-pack` holds the same concrete-store repository mutex used by
  service writes while it snapshots and updates refs.
- Post-push side effects, such as workflow sync and webhook dispatch, are
  coordinated through service-level helpers.

## REST Contract

REST handlers should:

1. parse route params, query params, and JSON request bodies
2. call `service`
3. convert models through `rest/transform`
4. write responses through `rest/respond`

Handlers may reference DB model types for request/response shape compatibility,
but business queries and mutations belong in `service`.

## GraphQL Contract

GraphQL resolvers use service methods directly and then prune response fields
according to the requested selection set. GraphQL should not call REST
transform helpers.

## Background Work Contract

Background goroutines started from service methods must preserve the pieces of
context that affect correctness, especially transaction-scoped DB overrides
when a test or caller deliberately installs one with `ContextWithDB`.

Long-running or asynchronous jobs should log enough repository/user/workflow IDs
to debug failures without relying on transport-level request state.

## Testing Contract

- Package and service tests should cover business rules first.
- Router and integration tests should use `internal/testharness` when they need
  real middleware and route wiring.
- Git behavior tests should exercise real bare repositories where practical.
- E2E scripts should remain shell-based, executable, and focused on externally
  observable behavior.

The regression gate manifest is `scripts/regression_gate.list`; keep it aligned
with this document when packages move or disappear.

### Drive9 reference publication (internal, not enabled by standalone gh-server)

The trusted ingress calls `receive.Freeze` on the decompressed receive-pack
request, then constructs a single-use `receive.Gate` before passing the replay
reader to Git. The prefix limit is 1 MiB, with up to 4096 SHA-1 commands and
4096 push options. Report-status is required. Signed certificates and SHA-256
are not supported by this path. Reject unsupported inputs before launch.

Install cmd/ags-proc-receive as proc-receive in the immutable hook directory.
The private /run/ags/publish.sock must terminate at this operation's Gate only.
The launcher owns cancellation, connection deadlines and process cleanup.
Git has no database handle or repository selector. The publisher is responsible
for draining writes and asking Drive9 to validate and commit updates. For
non-atomic pushes Git may already have rejected some commands. For atomic
pushes both the command set and the result must be all-or-nothing.

Serve errors must abort the outer transport, including after a lost reply.
Resolve unknown outcomes from durable operation records before reporting or
emitting events. The hook alone cannot attest to final HTTP status. The
standalone local-disk transport must not serve Drive9 requests.

### Drive9 repository and process lifetimes

Trusted ingress binds one RepositoryStream to a gitstore.RepoSession. The name
labels the session only. No API on RepoSession selects another repository or
returns a host path. A stream owns its billy filesystem and checks authorization
for every handle operation. It must interrupt active I/O on concurrent Close,
make persisted objects immutable, and publish through server-side CAS. Prepared
commits are session-local. Recovery from a durable intent requires fresh
authorization and server-side verification.

internal/drive9/native.Pool counts starting, executing and cleaning groups.
Create one shared pool per pod. NewPool requires explicit pod budgets and
worst-case per-operation reservations for memory, processes, descriptors,
tmpfs and bytes per second. Each slot reserves one full share of every
resource. Capacity is the smallest whole number of shares available across
those budgets, capped at eight. Zero shares or capacity fail construction.
Memory must include tmpfs, buffers and overhead. The launcher must enforce
these limits independently and keep operation settings within the reserved
share. Before pool admission, Smart HTTP checks the configured tmpfs sizes
rounded to pages (including the push socket mount) against the tmpfs and
memory shares. The memory check also counts identity and body budgets,
CGI headers, push prefix and report limits, and buffer overflow probes.
This is a lower bound. It excludes runtime and allocator overhead, process
working sets and transport buffers. Pool accounting alone does not enforce
kernel or bandwidth limits.

Run consumes one fresh group per operation. Start and the stop methods must
synchronize on partially initialized resources. Verify must positively establish
that no processes, mounts, or open connections remain. A cleanup error reserves
the slot until instance replacement. Late successful cleanup can release a
timed-out slot. Readiness loss is sticky. This package manages admission and
cleanup ordering only. It does not create Linux namespaces or mounts.

### Drive9 ags.v1 and repofs

The ags.v1 IDL is shared with Drive9 Server. Regenerate in internal/drive9/agsv1
with protoc --go_out=paths=source_relative:. --go-grpc_out=paths=source_relative:. ags.proto.
The adapter consumes one bound Channel and never accepts a tenant, repository
or server URL. Server-side root confinement and immutable object installation
are required independently of local validation. Symlink creation and advisory
file locks are unsupported on this Go path. Read-only operations never take
write capability. Close reports any preceding write, flush or fsync error.

A read-only handle can create a missing file on a writable repository. Creation
is a durable mutation, but writes and truncates on that handle are forbidden.
Truncate without write access and exclusive open without create are rejected.
Append offsets come from the server. A Go directory listing fails explicitly
above 65,536 entries (128 entries per page, 255 bytes per name, cursor up to
4096 bytes). This initial memory budget requires compatibility testing before
deployment. The adapter never returns a truncated listing as complete.

### internal/drive9/gateway

The AGS Handle stream pairs one signed binding with one operation. Authority must
persist single-use admission and enforce the metadata epoch. RepositoryPolicy
returns authorized immutable repository identities within that scope.
Handlers own completion of all work and must respect cancellation. They must
use Push for decompressed receive-pack POST bodies and enforce branch policy
before publication. Raw transport errors abort the operation. Unknown
publication requires a durable result lookup before further action.

One receiver services four body credits independently from one serialized
request/reply lane for both repository slots. Mutation IDs advance across
slots. A writable handle must close successfully before publication.
Each slot binds once. The handler must close its sessions before returning,
emit one final HTTP chunk, and propagate every send error. A completed stream
indicates successful transport only. Publication depends on per-ref results.
No production authority, process launcher or public listener is installed by
this package.

A repository bind requires whole-repository read access even on a write
operation. The first publication seals mutation admission for that binding.
Merge planning walks both tips by distance, newest first within each
level, sharing a budget of 4096 distinct commits. Stop at the common
frontier once the lowest common ancestor is unique. Reject ambiguous
or over-budget merges with HTTP 405.
Read pending merges as open in lists. Detail, duplicate creation and merge
requests query the original operation through the configured backend.
Keep the fence on unknown results. For an expired result, check whether
the pending merge is reachable from the current base using the same read-only
walk. A missing pending commit or multiple merge bases means it was not
merged. Retain the fence on other lookup or traversal errors.
Never reissue PublishRefs during recovery.

Authority returns ErrDenied for explicit denials. Unavailable dependencies
and internal timeouts yield 503 during admission. Parent cancellation stops
the RPC. Bind distinct repository IDs in strict ASCII byte order using canonical positive decimal strings. Closing a
session with an in-flight request aborts the transport. SessionFinish requires
all bound repositories closed, no dirty handles and no unresolved writes.

ForegroundSubject derives the exact mapping key from the verified workspace
and principal type plus the canonical QueryEscape(issuer) and QueryEscape(id)
joined by a colon. A ticket retains the parent identity and its own action
and repository limits. A new MCP OAuth family needs its own explicit mapping.
Only a workspace_owner matching that FS may be considered for first-owner
initialization. Maintenance principals cannot enter through Handle.
Parsing a key grants no rights. Authority must check mapping, membership,
generation, current policy and revocation independently.

### Drive9 internal transport

TransportFromEnvironment selects internal plaintext gRPC by default. This
applies only to the private AGS endpoints. Public Drive9 HTTPS is unaffected.
Configuring TLS requires all three DRIVE9_GIT_AGS_CA_FILE, DRIVE9_GIT_AGS_CERT_FILE
and DRIVE9_GIT_AGS_KEY_FILE paths. Missing or invalid files stop initialization.
The optional mode uses a dedicated client CA and TLS 1.3 mutual authentication.

Only the derived signing key stays in the gateway. Every RPC signs the
millisecond timestamp, random nonce and binding, separated by vertical bars.
No Bearer value is sent. Foreground and epoch RPCs have separate instance-local budgets
of 65,536 nonce/binding pairs each, with at least 120 seconds of retention
and up to 60 seconds of clock skew. A clock rollback delays eviction.
Timestamps in a retired window remain unusable even after a large rollback.
A full budget rejects new calls of its class. Durable single-use admission and change ID deduplication
must cover replicas and restarts.

The signature covers only the binding and freshness fields. It provides
neither payload integrity nor confidentiality. Deployment requires a trusted,
isolated network path in both directions with independent protection against
observation and modification. Do not expose this transport publicly.
A credential_lineage identifies one grant family. Its derived tickets share
the mapping key and revocation lifecycle. A new family requires a new mapping.

### internal/drive9/metadb

This package implements admission and epoch storage for pre-provisioned
workspaces. The deployment must install the offline schema and provision subject
mappings before admission. The control plane requests initialization
separately from admission and alone decides when to activate the workspace. A missing mapping
denies access. Owner enrollment and the membership and action Policy remain
separate prerequisites. The scoped push tables are independent of the legacy ORM.

Use one pool per process. The driver permits only the listed prepared SQL
inside a workspace transaction. It checks the statement shape and both
scope arguments. Isolation and transaction mode must match READ COMMITTED
and pessimistic locking. There are no joins or startup scans.
Push policy reads use scoped key prefixes for actor team IDs, repository
rulesets and the latest result per SHA and check name. The two latest
queries alone allow ordering by updated_at and id descending with LIMIT 1.
The remaining queries use complete primary keys. Admission
locks one shard, reads one mapping and inserts one session. Rechecks read
one shard, one mapping and one pinned session. A change locks 16 keys in
order, checks one change ID and writes at most 16 updates and one receipt.
A failed commit returns no confirmed result. Reconcile with the original
change ID. No automatic cleanup or retry is enabled here.

Scripted driver tests cover control flow only. Verify actual point plans,
including empty keys, lock contention, lost acknowledgements and recovery
on an isolated TiDB before deployment.

A change on an already deleted workspace of the same generation advances
the epoch and returns the tombstone. The receipt stores the requested
delete bit separately from the effective state. A matching retry returns
the original result. Changing the intent under the same ID fails.
Session expiry is capped at 15 minutes before admission. Oversize scope,
subject and operation keys are permanent denials. Measure check counts
and total time per large pack alongside point plans and revocation latency.

An admitted session pins a digest of the exact workspace scope and
verified principal, including data epoch, credential version, space,
repository constraint and allowed actions. Checks compare it on the
session primary key before invoking policy. This is a same-session
consistency check. The digest neither authenticates the peer nor replaces
current policy verification.

InitializeWorkspace uses the epoch replay window and signs all six
request fields in the init binding. Only this RPC seeds a workspace.
Lock the 16 shard keys in order, then the event, repo and user sequences,
business rows and finally the wakeup key. A new live workspace starts at
epoch 1 with all counters at 1 and a dormant wakeup. A delete before
initialization writes a marker, 16 tombstones and a deletion receipt.
Neither case permits partial state. Missing live counters or a missing
wakeup abort the transaction. Additional counter kinds need a migration.
The bucket is FNV-1a 32 over tenant ID, a zero byte and FS ID modulo 64.

Normal initialization IDs encode both generations. The marker fences
older initialization attempts. A retry returns the current state including
subsequent revocation or deletion. Tombstone IDs have separate receipts
bound to the initialization generation. CoordinateAuthEpoch cannot seed
rows or use either reserved prefix. Conflicting concurrent first inserts
may fail and must be reconciled by retry with the original request.

A superseded tombstone retry may return the higher persisted generation
only after verifying the original deletion receipt and its parameters.
Unrecorded stale calls fail. A partial set of shards can also reflect a
concurrent first commit between READ COMMITTED reads. Abort the attempt
and recheck on retry. Never fill missing shards from a partial result.

### First push owner enrollment

Only an authenticated workspace_owner with read, write and create on a
writable workspace may request enrollment during canonical receive-pack
GET discovery. The request must match the verified space and any repository
constraint. POST, upload-pack and API routes never enroll users. Standard
Smart HTTP parsing requires lowercase repository names, a single .git
suffix and the exact normalized method and query supplied by Drive9.

The policy must explicitly implement OwnerPolicy to enable enrollment.
Sample the shard first and check enrollment policy outside the transaction.
Recheck the same epoch under lock and serialize allocations on the existing
user counter. Commit the Space owner, session claim, new ID and subject
mapping together. Keep disabled Space records. Every owner recheck reads
the current Space binding. Enrollment grants no repository or branch
permission by itself. The separate action policy runs after identity
enrollment and may reject the action without removing the identity.
Drive9 remains responsible for current credential and workspace status.
Store.SmartAuthority enables enrollment and repository checks for Smart
HTTP. It does not start a listener. Before admission Drive9 must verify
the credential, workspace state and scopes, reject pending revocations
and coordinate subsequent changes through both epochs and stream cancellation.
AGS makes no cross-service query while holding its gate lock.

After successful admission, a separate best-effort transaction with a
100 ms timeout deletes at most 32 expired sessions in the same tenant and
filesystem. Cleanup failure does not invalidate the admission. Within one stream and epoch, reuse successful metadata checks
for less than 900 ms from their start. Always check again before binding,
publishing refs or sending the response head.
On admission and each subsequent check, validate the request deadline,
canonical route and action scope. Require nonempty frozen refs only on
receive-pack POST. Check the local permission shard, personal user and
enabled space owner. Only owner push discovery with create permission
may proceed with an absent or pending reservation. An orphan reservation
blocks enrollment. For a ready repository, require at least read for
upload-pack and write for receive-pack, including discovery. Archived
repositories allow reads only. Disabled repositories deny both.

### Smart HTTP CGI bridge

After authorization and repository binding, the gateway builds a fresh
environment for git-http-backend in the private group. Stream chunked receive-pack without CONTENT_LENGTH.
Measure upload-pack after bounded buffering. Server must preserve the
single matching POST Content-Type and optional single Git-Protocol header.
Forward up to 8192 bytes of Git extra parameters of printable ASCII.
ForwardCGI excludes receive-pack POST entirely. Push status requires a
separate path that checks durable publication before sending any packet.
Discovery and upload-pack accept up to 8192 bytes of CGI headers, rebuild a successful
Git response and stream the body. On failure abort the transport. Only
the caller can send final EOF after checking process exit and the receive
gate result. These helpers do not launch a process or create a mount.

Reserve create: for creation only. All parent IDs are at most 120 bytes. A writable primary creation bind derives
create:<parent> and rejects all other explicit IDs. Ref publication and
ordinary binds retain the parent ID. RecoverCreation uses the original authorized pending creation operation
and the configured regional backend. Only a confirmed commit without ref
statuses permits marking the same reservation ready. On confirmed abort,
retain the ID for a new authorized attempt. Keep the reservation pending
on any ambiguity. This lookup never mutates metadata or retries BindRepo.

### Reference authorization

The current metadb.Authority grants writes only for Smart HTTP pushes.
It accepts proc_receive with frozen intent, matching atomic mode and
byte-identical push options. It does not grant internal Go writes, merges,
rebases, Wiki updates, repairs or forks. The generic RepositoryStream
go_commit method requires a separate resolver and policy for that action.
Its input is a single atomic update without frozen intent or push options.
The gateway rejects any other source until its action is wired.

Only the trusted Go publisher can submit PublishRefs. The private file
channel and ordinary repository calls cannot set AllowNonFf. Require a
RefPolicy for Smart HTTP startup. Recheck the scope, epoch, ready repo ID
and write grant before and after the policy lookup. Limit that lookup to
two seconds. The policy must evaluate membership, pending denials, branch
and tag protection, lock rules and approvals for each exact old/new/ref
tuple. Return an explicit decision per tuple. Missing decisions, faults
and cancellation abort the operation.

For proc_receive, reject bare namespaces and refs/pull/*, and clear AllowNonFf on
non-delete updates outside refs/heads/* and refs/tags/*, even when the
policy grants force. A custom ref deletion still requires explicit
permission and exact old-OID comparison. The storage server must enforce
ancestry for all custom namespaces before deployment.

The metadb direct push evaluator takes one validated tuple and its scoped
facts. Require an active ready repository and Write or higher. Never delete
the default branch. Only Maintain or Admin may replace existing tags.
Branch admin exemptions cover restrictions, PR and status gates only.
Deletion needs explicit protected-branch permission and restrictions but
has no target commit to verify. All matching active rulesets intersect,
including for admins. SmartEndpoints requires both policies from the same
Store.SmartAuthority. Custom base policies cannot start this endpoint. Read the subject, user, ready reservation and repository in
the gated workspace. Resolve team and organization roles only for the
owning organization. Compare exact branch names and all active rulesets.
Ruleset patterns match full refs with * and ? confined to a component and
** crossing slashes. Unknown rules, invalid JSON or missing required rows
abort publication. PR bypass applies only to the review requirement.
Trim user and team candidates before case-insensitive comparison.
Ignore blank team candidates. A pull_request rule denies matching direct
pushes regardless of its optional merge parameters. Those parameters may
be absent, null or any JSON object. Other types fail parsing. Only
required_status_checks interprets parameters during direct push.
Status requirements use contexts and checks (context or name), with both
sources required to pass on a timestamp tie. Until trusted verification
is available, signature requirements reject all non-delete pushes.

Keep permitted updates in hook order. Only explicit force/delete approval
may set AllowNonFf. On a complete denial or any atomic denial send one
empty PublishRefs with the original source, atomic flag and push options.
Require an error-free reply with zero statuses before returning all ng.
Merge local denials only after validating every submitted status. A lost
reply remains unknown. Across streams only an empty ABORTED result confirms
no publication for this empty request. This result alone does not prove
object cleanup. The server owns durable cleanup of installed objects.

### First owner push discovery

On Linux, metadb.Authority.SmartEndpoints constructs the private gRPC
service and its outbound recovery client together. Before durable admission,
reject routes outside Smart HTTP, incompatible push intent presence and
invalid discovery CGI metadata. The authority still checks membership and
policy. Only the dispatch path verifies the actual push body against the
intent. Supply a fresh unstarted group per call and keep the delegated
parent open through shutdown. Check the cgroup v2 directory descriptor,
worker identity and push budget before constructing endpoints. Delegation
and cleanup controls are verified per leaf at execution time. The caller
owns listener and client shutdown.

On Linux, metadb.Authority.SmartHTTP dispatches an admitted operation.
Receive-pack POST always uses PushHTTP and its frozen intent check.
Discovery and upload-pack use ReadHTTP. Only owner receive-pack discovery
with create permission selects OpenOwnerDiscovery. Other reads require
an existing ready repository. Never retry a failed owner bind as a read.
The caller supplies a fresh execution group and the same authority used
for admission. This does not enable a production listener.

The action policy must cover the exact target, including creation for a
missing name. A workspace-local counter serializes absent names. Recheck
the name after locking the counter, insert a pending reservation and
advance the counter in one transaction. The immutable ID is shared by
all attempts. Only the creator binds writable with initial HEAD main.
After a successful bind, confirm the same pending ID and operation under
the current permission gate before returning the session.

First enrollment inserts a scoped User named owner-<space> in the same
transaction as the new subject and space. Existing mappings require an
existing User and keep its login. The ready transition, including recovery,
must insert or verify the same scoped repository ID, owner, name, full
name, initial main branch and active flags in that transaction. Conflicts
roll back the transition. These tables belong to the isolated v4 schema.

On another discovery, query the original creation outside transactions.
A committed result permits a read-only bind after marking ready. An
aborted result permits swapping the pending operation for a new creation
ID without changing the repo ID. On expiry, rebind create-if-missing using the same repo ID and
original default branch under a new authorized operation. Other unknown
results hold the reservation. Concurrent changes invalidate stale transitions. Recovery
is request-driven here. Background reconciliation, migration of existing
names, production authorization and listener wiring remain outstanding.

### Receive-pack confirmation

After joining the native process and private hook, call PushSession.FinishCGI
with the execution error and bounded private stdout. Only this path handles
receive-pack POST. Gate.Report compares the complete report against a copy
of durable per-ref outcomes saved after a successful hook flush. Missing
hook commands can only report rejection. Incomplete exchanges stay unknown.
The 2 MiB result budget includes side-band framing and progress. Discard
progress, replace rejection details with a fixed reason and reject fatal
bands, extra bytes, unsupported status options or contradictory results.
No response header is emitted until verification succeeds. On failure
abort transport and reconcile via the original operation ID.

Authority.ResolveRepository is the existing-repository Smart HTTP policy.
It checks the admitted action, current gate and exact reservation key.
Only ready records bind. Discovery and upload-pack bind read-only.
Receive-pack POST requires the frozen intent, matches its commands
before binding and binds writable without creating a missing repository.

### Drive9 private adapter transport

After successful repository binding, Operation.NativeFiles issues at most
one filepipe endpoint for the primary slot. It derives the launch record
from the bound mode, negotiated frame size and endpoint ticket. Only the
Git UID/GID and identity memory budget come from the launcher. A rejected
launch consumes the attachment attempt. The launcher must give only
the trusted adapter an inherited socket pair end and a separate launch
pipe containing the ticket. Git must inherit neither. Serve runs with the execution
group context and consumes the endpoint even on handshake failure. There
is no listener or session lookup. The adapter serializes ordinary file
calls using local sequence numbers and big-endian uint32 length prefixed
protobuf frames up to 512 KiB. The gateway supplies the actual slot and
stream counters, checks authority and tracks dirty handles. Publication,
repair, result lookup and import remain outside this transport. Cancellation
during I/O closes the connection. A failed transport requires group teardown.
This package does not create a mount or launch a process.

Drive9 adapter file handles serialize range reads, writes and synchronization
against the server handle ID. Reads split at the negotiated frame. The Linux
mount must set MaxWrite at most that frame so each append is a single request.
FLUSH and FSYNC return the first accumulated write or sync failure. RELEASE
sends one CLOSE and invalidates the handle, even on failure. Publication still
requires the gateway dirty-handle and failure checks.

The adapter uses handle-only Stat for open files, including unlinked
files. A missing or changed stream-local identity, unexpected kind or
negative size fails the callback. Never retry these errors by path.

To check compatibility against a trusted Drive9 checkout, run
`DRIVE9_FS_CHECKOUT=/absolute/path/to/fs go test -count=1 -race ./internal/drive9/gateway -run TestDrive9Peer`.
The peer runs as a separate Go process with that checkout's module and
uses its receive-pack parser, signer and gRPC client. The test exercises
a deletion command without a pack, discovery, upload and cancellation.
Real Git and the compiled proc-receive hook also process a pack on a
temporary bare repository. For the same two updates, a fixture permits
topic and denies main. Check one submitted update and mixed statuses for
ordinary push, zero updates and two denials for atomic push, and a stream
abort without HTTP status for an unknown empty publication. Admission,
policy, binding, stat and publication replies are fixtures. This test does
not exercise Drive9 storage, object cleanup, FUSE or SQL.

NewRoot constructs a single pre-bound FUSE tree. The caller budgets the
total bytes of distinct opaque identity keys, including the root, separately
from process memory. Inode numbers are allocated once per identity for the
life of this tree. Directory pages reuse repofs validation. Node Getattr
delegates to a matching open handle when available. Read-only Open checks
the returned identity before handing the descriptor to the bridge. The
launcher must set writable from the bound slot. Write opens, create, link,
rename, mkdir and removal use the same stream and tree lock. Link and
rename reject a destination in another tree. The gateway and Drive9 must
still enforce mount scope and protected paths. No kernel mount is enabled.

Setattr routes truncate and chmod by handle when supplied. A path-only
mtime change checks the live node identity and uses millisecond precision.
The wire format has no handle selector for utimes, so a handle-based mtime
change returns ENOTSUP. Access time is not persisted. Multiple supported
changes run in order and stop on the first failure without rollback.
Directory fsync checks the live directory before forwarding the barrier.

The Linux-only ags-fuse process serves an already mounted FUSE character
device on FD 3. FD 4 is the private file socket. FD 5 supplies exactly one
big-endian Launch record followed by EOF. FD 6 is a private readiness pipe.
The trusted parent must verify the matching single-use ticket after root
Stat and FUSE_INIT, enforce the startup deadline, and supervise all exits.
Never pass these descriptors to Git. The launcher must enforce the same
read-only mode and Git UID/GID on the mount and provide a frame size from
4096 to 262144 bytes. The adapter disables writeback and passthrough and
sets zero metadata TTLs. It does not create the namespace or the mount.
A successful process exit alone never confirms a Git operation.

Launch.Handshake owns both parent pipe ends. It requires a startup deadline,
writes exactly one configuration, closes the writer, and accepts only the
matching 32-byte response followed by EOF. Both pipes close on failure or
cancellation. The parent must independently track the file channel and child.

Linux ags-init and ags-fuse each require one canonical decimal argument
from the launcher, the reserved descriptor count. Smart HTTP checks this value before
admission. Direct launchers check before spawning and consume their file
arguments even when rejecting the limit. Both helpers lower soft
and hard RLIMIT_NOFILE to at most that value before processing configuration
or signaling readiness. The writable protocol uses FD 9, so values below
10 are invalid. The unbounded sentinel is invalid. A stricter current
limit wins. Git inherits this ceiling. This limits new descriptor numbers
per process. It does not close existing descriptors or enforce an aggregate
group quota. Deploy the launcher and both helpers from the same build.

The Linux adapter launcher consumes an already mounted device descriptor.
The caller supplies a deadline covering the operation. The child receives
the device, a private Unix socket and two pipes, an empty environment and
the configured unprivileged identity. The supervisor must abort active Git
work on Lost, even when a file call has yet to drain. Stop requests shutdown.
Done requires both process reaping and file endpoint termination. Wait returns
the termination reasons, including cancellation and EOF during teardown.
This helper neither creates a mount nor verifies cleanup of a namespace.

The file endpoint reads independently of the single serial repository
call. It buffers at most one complete pending request and aborts on
overflow. EOF cancels the in-flight call and signals Lost immediately.
A blocked call continues to count towards cleanup until it returns.

Linux mount staging runs only in the trusted per-operation PID 1 helper.
It requires a distinct mount namespace from its parent, a FUSE device
and fixed, root-owned, non-writable-by-others image directories under
/usr/local/lib/ags-root. The image and its ancestors must be immutable.
After recursively making propagation private, stage a nonrecursive
read-only runtime bind, a size-limited private tmpfs and a single FUSE
mount at /repo.git inside that runtime. Git uses /dev/null for redirection
and /dev/urandom for temporary object names. Provide an immutable root-owned
dev directory containing only regular null and urandom stubs. The directory
and stubs must be root-owned and neither group nor world writable. Bind
only checked character devices 1:3 and 1:9 respectively and remount each
nosuid,noexec. All other runtime mounts retain nodev. Never mount the host device directory. The repository mount forbids
devices, set-ID and execution, omits allow_other and enforces MS_RDONLY
for read-only bindings. No Git process may start on any setup failure.
Exit the helper on failure to discard the entire mount namespace.
Staging alone does not change root or authorize command execution.

Run the kernel fixture only in a disposable, mount-capable Linux test
image with /dev/fuse, an immutable /usr/local/bin/ags-fuse built from
this checkout, immutable /usr/bin/git and its dependencies inside the runtime,
and traversable root-owned 0755 directories at
/usr/local/lib/ags-root/{tmp,repo.git}. Run as root with CGO_ENABLED=0
using `go test -tags drive9_fuse -count=1 -run '^TestPrivateKernelMount$' ./internal/drive9/native`.
The fixture uses a child PID/mount/network/IPC namespace, real adapter,
and simulated repository. It checks parent mount visibility, kernel
flags, root stat, Git symbolic-ref HEAD and mkdir in both modes. It does
not run TiDB or serve a client push.

After the device closes, the CGO-disabled Linux init must pivot into the
runtime bind and detach the old root. It sets no_new_privs across Go
threads, clears supplementary groups, changes real, effective and saved
IDs and verifies that effective, permitted and inheritable capabilities
are empty. Failures are terminal. The kernel fixture also checks that
/proc, /dev/fuse and the old runtime path are absent inside the image
and that the private temporary directory remains writable.

Dockerfile.drive9-fuse-test packages this fixture independently of the
production image. Build from the repository root on Linux with
`docker build -f Dockerfile.drive9-fuse-test -t ags-fuse-test .`.
The build checks Git inside the minimal runtime and runs the mount argument
and identity rejection tests. Executing the image still requires a
disposable Linux runner provisioned for private namespaces, mount,
pivot_root, credential changes, and /dev/fuse. Keep the image offline
during the test and provide no host directories or service credentials.
Image construction alone does not exercise the kernel fixture.

Linux ags-init runs once as PID 1 in private PID, IPC, network and mount
namespaces. Version 1 handles read-only upload-pack and both discovery
routes. It rejects writable mounts and receive-pack POST. FD 3 holds the
device, 4 the fixed big-endian initRecord followed by up to 8192 protocol
bytes and EOF, 5 the readiness writer and 6 the release reader. The parent
must supply a fresh nonce and actual parent namespace IDs. No adapter
ticket or arbitrary environment is accepted. After pivot and identity
checks, init returns the SHA-256 digest of the complete record, the
repository FUSE device minor as a big-endian uint32, and EOF on FD 5.
Use matching parent and init builds. Init reads the unique fuse mount
with source ags at the fixed repository path in /proc/self/mountinfo
before pivot, without issuing requests to the unserved mount.
The parent must verify this on the private pipe, start and verify the
associated adapter, then send that digest and EOF on the release pipe.
The digest correlates the two steps and does not authenticate a peer.
Only standard streams reach the fixed Git HTTP command. Failure exits
the helper. This entry point alone enables no gateway traffic.

Linux Supervised.RunRead owns the child stdin/stdout pipe ends and one /dev/fuse
descriptor. The caller must drain output concurrently and require a
successful return before completing the HTTP response. Only a read-only
primary attachment is accepted. The parent generates a fresh nonce,
captures namespace IDs, clones a new PID/mount/IPC/network group and
checks readiness before starting the adapter on the same device.
After adapter readiness it releases Git. FD 7 reports the record digest
and EOF only after successful Git exit. Init keeps the mount alive until
the parent verifies the result while the adapter is still live and
returns the digest and EOF on FD 8. Unconfirmed results, adapter loss
before confirmation, cancellation and any nonzero init exit fail the run.
The parent waits for both children and the file endpoint. This helper
requires an external resource reservation and cleanup verification and
does not implement writable Git, background jobs or admission policy.

During first-push discovery the owner can create a repository in the
bind request. Validate its write generation, then restrict the bound
repository, Go filesystem and adapter launch to read-only access for
the remaining GET. A subsequent receive-pack POST must bind separately.

The test image also runs TestPrivateHTTP through the low-level HTTP runner, ags-init,
ags-fuse and Git's HTTP backend with a minimal simulated bare repository.
It checks upload and receive discovery and protocol v2 ls-refs, including
the observed HEAD read and absence of parent mounts after each operation.
For receive-pack POST it uses the low-level runner with delete-only commands,
checks both denial and acceptance against a simulated publisher and
verifies the final report. No real Drive9 storage or pack writes are
exercised by this fixture.

Linux Operation.ReadHTTP takes a primary repository opener and a fresh
execution group. Invoke the opener only after pool admission. For discovery
validate the CGI request first so a malformed GET or capacity rejection
cannot trigger repository creation. Upload-pack binds read-only before
reading negotiation bytes because the peer may wait for BindRepo.
The operation closes the binding before group verification. A close error
retains the slot and prevents a successful response EOF. The group must
reserve space for the upload-pack negotiation buffer (BodyBytes plus
allocation overhead) and independently verify teardown.
Only discovery and upload-pack may use this path. Both declared and streamed
negotiation lengths are bounded. CGI output may stream before process exit,
but final EOF requires successful input delivery, Git exit and group cleanup.
On error abort the operation without attempting a second response.

Native Supervised.RunPush requires receive-pack POST, a writable primary attachment
and the operation's frozen Gate. Init record version 2 carries only this
method. Its private Unix socket pair uses child FD 9 (close-on-exec).
After entering the private root and dropping privileges, init accepts one
hook on /run/ags/publish.sock in an operation-local 4 KiB tmpfs. Init
signals byte 1 before relaying the bounded proc-receive exchange.
The operation deadline covers publication. Only the socket dial and
policy lookup have independent two-second limits. If Git
exits before connecting, init sends byte 0 followed by EOF. This permits
only a report denying every ref. The caller must still check FinishCGI
after process and cleanup success. A missing marker, bad exchange or
unconfirmed publication aborts the operation. Read-only version 1
receives neither this mount nor the publication channel.

Operation.PushHTTP reserves the native slot before freezing the request.
It owns and closes the primary binding. Both known and unknown lengths stream
under MaxPushBytes. The publication callback waits for successful input EOF
and pipe close. Reserve memory for the request prefix,
8 KiB CGI headers, 2 MiB status and parsing/allocation overhead. No headers
or status may leave the gateway until process exit, group cleanup and
FinishCGI verification against the same gate. A missing confirmation is
indeterminate and requires result lookup, never blind retry.

Pool.Run returns bare ErrTenantBusy or ErrUnavailable only at admission,
before Start. Smart HTTP maps these to 429 or 503 respectively with
Retry-After: 2 (the initial queue budget in seconds) and no-store.
After admission all failures remain wrapped, including failures with the
same underlying cause. Never invite a retry after execution may have begun.

### Linux process accounting

The native processLeaf helper requires an exclusively delegated cgroup v2
parent with memory and PID controllers enabled. Keep the parent descriptor
open and the subtree private until removal. Each new leaf uses a random
name, writes memory.max and pids.max and checks both values before launch.
Attach through UseCgroupFD on each child before Start. Unsupported clone3
placement must fail. Never migrate a running PID as a fallback.

Stop new launches before cgroup.kill. Join all kill calls and reap children
before removal. Only a complete cgroup.events with one populated 0 confirms
an empty subtree. Before launch, missing or malformed controls fail startup.
If the unused leaf is removed and its descriptors close successfully,
the pool releases the slot. Incomplete rollback keeps it quarantined.
After launch, unreadable or malformed events and unconfirmed cleanup
retain the slot. This check covers tasks only. Namespace, FUSE and
pipe cleanup still require separate evidence. Linux Operation.ReadHTTP and Operation.PushHTTP wrap
the caller's resource group with Pool.Supervise. The delegated parent
must outlive the pool and all pending teardown. Construction checks for
an empty leaf and opens cgroup.kill for writing without sending a kill.
A pre-launch kill can terminate the first child before exec.
Both init and adapter use the same leaf. Stop serializes with Start of
each command and closes launch admission before killing the group.
Verify runs after the operation and all stop calls have joined. A valid
populated 1 or EBUSY during removal keeps the descriptor open. Reissue
kill and recheck every 50 ms for up to 30 seconds. Confirmed empty state
and successful removal supersede transient busy observations. The pool's
five-second timeout and thirty-second draining rule still apply. Permanent failure closes the handle and quarantines
the slot.

Each supervised HTTP run opens /sys/fs/fuse/connections before launch
and verifies the fusectl filesystem type. The supervisor needs read-only
visibility of this control directory for the lifetime of the operation.
Before starting the adapter it must observe the reported connection
directory relative to that same open descriptor. After child teardown,
Verify requires ENOENT there, retrying a present directory every 50 ms
for up to 30 seconds. A lost readiness record after init starts, missing
initial observation, lookup error or close error prevents slot release.
The supervisor also reads its own /proc/self/mountinfo before launch,
after observing the child connection and during final verification. The
image must supply /usr/local/lib/ags-root as a directory in its filesystem.
A mount at or below that directory in the parent blocks execution. A final
read failure or remaining mount prevents slot release. The check reads
the mount table without accessing an unserved FUSE path. This covers
the parent runtime tree only.

After the HTTP job joins, Verify also checks the supervisor's Go handles
for the device, child stdio, init and adapter pipes, and both private
socket pairs (including the original files used by net.FileConn).
An open handle or an inconclusive check retains the slot. These checks
use the original objects so reuse of a descriptor number by another job
does not affect the result. They do not detect untracked duplicates or
replace kernel connection and process checks. The base group must still
verify other mounts and open resources.

For both Smart HTTP paths the gateway records both ends of each CGI
pipe as soon as it is allocated. After the operation and its I/O workers
have returned, the pool requires both the underlying group verification
and closed file objects for all allocated pipe ends. A partial setup
checks only the pipes created. A cleanup failure retains the reservation
and prevents a successful response EOF.

The image always runs TestPrivateHTTP/direct. Without AGS_TEST_CGROUP_PARENT,
TestPrivateHTTP/supervised and TestProcessLeaf explicitly skip. A passing
direct run alone provides no evidence of supervised cleanup. With an
exclusively delegated parent, the supervised subtest repeats the same read
and push cases using Pool.Supervise. It checks both helper PIDs and a third process
in cgroup.procs during HEAD reads, excludes the test parent, and verifies
leaf removal and slot release. In the supervised ls-refs case the test
alone opens the init mount namespace via /proc before configuration.
It requires the slot and FUSE connection to remain live after child exit,
closes that descriptor at the first cleanup lookup and requires another
lookup to confirm disappearance. An empty or unusable configured path fails
the test. The repository and base cleanup group remain test doubles. TestProcessLeaf runs only with AGS_TEST_CGROUP_PARENT
set to a dedicated writable test parent. It starts and kills a test child
inside a newly created leaf.

### Private Linux gateway

Build `./cmd/ags-drive9` separately. It serves only AGSGateway gRPC.
Set DRIVE9_AGS_LISTEN, DRIVE9_GIT_BACKEND_ADDRESS, DRIVE9_GIT_AGS_TOKEN
and DRIVE9_AGS_METADB_DSN. Supply credentials through the environment only.
The default native mode also requires DRIVE9_AGS_CGROUP_DIR pointing to an
exclusively delegated cgroup v2 directory. Native startup failures are fatal.

For staging without a delegated cgroup or FUSE, set DRIVE9_AGS_GIT_MODE=go.
This selects in-process Smart HTTP v0 on the bound Drive9 filesystem, with
the same admission slots, repository authorization and PublishRefs checks.
It starts no Git child and skips the native mount and CGI self-test. No
automatic fallback occurs. Unset, empty or native selects the original path.
Other values prevent startup.

Go mode supports advertised tips, depth-based shallow fetch, full clone,
atomic updates, push options and deletion. It rejects pushes with shallow
boundaries. Negotiation is limited to 1 MiB, loose ref traversal to 4096
entries and upload history to 4096 visited tips and commits. Go mode caps
incoming packs and their expanded data at 64 MiB each and limits outgoing
object selection to 64 MiB of decoded data. Packed lookups allow up to
512 pack directory entries and 8 MiB of combined index files per request.
The first lookup in each stored pack streams the whole pack for validation,
including delta instructions and reconstructed sizes. Touched packs together
must fit 64 MiB on disk and 64 MiB expanded, even on a shallow fetch.
Larger repositories and other Git protocol extensions may require native mode.
Set all three DRIVE9_GIT_AGS_{CA,CERT,KEY}_FILE paths for mutual TLS or
omit all three for plaintext on the private network.

Positive decimal overrides under DRIVE9_AGS_ default to EXEC_UID and
EXEC_GID 65534, MAX_SLOTS 4 (1–8), SLOT_MEMORY_BYTES 536870912,
SLOT_TMP_BYTES 67108864, SLOT_PIDS 64, SLOT_FDS 256,
LIMIT_TMP_BYTES 33554432 and LIMIT_BODY_BYTES 67108864.
The command validates budgets and opens the metadata connector before
listening. Database and backend connections are lazy.

In native mode, before opening the listener, the server advertises an empty in-memory
repository via the supervised Git upload-pack discovery path. It requires
a real HEAD read, a Git advertisement, and verified cleanup. No user
credentials, repositories, or backend calls participate. The operation has
a 20-second timeout plus the pool cleanup budget. Failure exits before TCP
readiness. This does not test metadata connectivity or push publication.

The supervisor logs fixed stage names and sanitized error categories
(including kernel errno when available). For cgroup.mkdir or cgroup.configure
check delegation of a private empty cgroup v2 parent with memory and pids.
For fuse.control and fuse.open check the fusectl mount and /dev/fuse.
For init.clone, init.mount and fuse.launch check namespace creation,
atomic cgroup placement, mount operations and worker identity changes.
Use an isolated Linux guest. Never expose the host cgroup tree for writing.
Validate the same image, identity and runtime policy before routing traffic.
To repeat the kernel check with installed helpers, set AGS_TEST_CGROUP_PARENT
to the isolated parent and run go test -run '^TestPreflight$' ./cmd/ags-drive9
on Linux with CGO_ENABLED=0.

SIGINT, SIGTERM and listener failure stop admission and share a 35-second
deadline for RPCs, group cleanup and resource closure. Pool.Shutdown waits
through Verify even if the RPC has returned. An undrained process exits
with failure and leaves all three handles to the kernel. After draining,
close the backend, metadata store and delegated parent in order. Serve,
cleanup or close failures and deadline expiry yield nonzero exit status.

Linux can deliver FUSE Release after Git exits. Before acknowledging
completion to init, the supervisor keeps the adapter alive until each
successful Open has a matching successful Close reply on the private
channel. Adapter loss or cancellation while waiting fails the operation.
