# Atlas Mainframe Connector | Production assurance review

20 December 2026 · jclcli working tree · Decision for critical automated dispatch

## 1. Executive summary

**NO-GO.** A failure before any native submission and a failure after JES acceptance can both end in an acknowledged Kafka record. One needs dispatch, the other may already have moved money. Operators cannot safely select replay from that acknowledgement. Furthermore, the adjacent z/OS implementation can publish success without a known return code. Protect downstream releases as well as intake.

Immediately restrict the reviewed paths to isolated nonfinancial qualification. If already active, preserve offsets, registry versions, agent logs and spool before intervention. Suspend blind retries and dependency release for uncertain attempts. Establish the actual deployed adapter before deciding which agent findings apply.

## 2. Overall score

**29.10/100**, fundamentally unsafe for the proposed workload. Engineering judgment on the supplied dispatch path. Scores measure demonstrated safeguards, not incident probabilities. Design has clear boundaries but inadequate handoff semantics. Implementation has directly reproduced control-flow defects. Operational readiness is weak in the supplied artifacts and unverified in the estate. Production readiness fails independently of score. Confidence is high in the rejection decision, moderate in relative scoring and low in runtime capacity estimates.

## 3. Decision basis

F01 and F02 alone block approval even with a perfect observer. F03 and F04 independently block reliance on the adjacent z/OS agent. F05, F08 and F11 block unrestricted intake and route activation. P1 conditions must also close where applicable before enterprise rollout. No positive safe financial throughput has been established.

## 4. Scope and ownership

Reviewed current directory, supplied SQL, Maven and container files, application properties, README, test assets and relevant adjacent agent source methods. Parent repository HEAD a513d59 listed this component as untracked. Findings apply to the working files, not that revision or historical deleted files. Relative Java locations start under src/main/java/com/example/jclcli unless specified. Adjacent agents are integration evidence only. The seed selects HERCULES_AGENT, the README describes z/OS, and code adds ZOSMF. Deployed binaries and route mix are unverified.

Atlas owns eligibility, workflow dependencies, tenant authorization at origin, attempt policy and observation application. Connector owns validation, routing, handoff and offset discipline. Registry administrators own approved mappings and dataset changes. Vault/PKI owns credentials. Agent or direct adapter owns native submission evidence and observation continuity by agreement. JES owns actual execution. Kafka and PostgreSQL operations own replication and retention. Scheduler leadership, cancellation orchestration, banking ledger atomicity and platform-wide DR are outside local implementation scope. Control examples alone establish no cancellation guarantee.

## 5. Architecture and assumptions

```text
Atlas -> request partition -> synchronous listener -> two SQL reads
                                      |             -> Vault on cache miss
                                      +-> agent POST -> JES -> monitor -> observations -> Atlas
                                      +-> z/OSMF PUT -> observation owner unverified
                 normal return -> acknowledge source offset
```

Assumed invariants pending business signoff are one authorized immutable intent per attempt, no duplicate native effect from transport replay, no committed request without an accountable owner, and no terminal success without native evidence. Acceptance, completion and financial settlement are distinct. Downstream financial exposure is conditional on actual JCL effects and Atlas decisions.

## 6. Method and evidence limits

Traced normal, exception and restart paths across system boundaries. Compared proposed JSON schema, fixtures, DDL and implementation. Used Java 21 in a temporary copy. Offline Maven could not resolve the Spring Boot 4.2.0 parent in the temporary repository. No Maven suite pass or failure inferred. Compiled current main sources with javac against BOOT-INF/lib from the existing packaged JAR. This does not verify clean dependency resolution.

Direct harness called onExecutionRequested with real service and mapper, counting acknowledgement callback, repositories returning active tenant t, target r version 1, owner owner and a stub agent throwing IOException. Input `{` produced zero submissions and one acknowledgement. Next input `{"tenantId":"t","targetRef":"r","targetVersion":1,"applicationId":"other"}` produced cumulative one submission and two acknowledgements. This verifies invocation only. Broker commit, live JES, TLS, PostgreSQL isolation, Docker build, load and disaster recovery were not exercised.

Classifications appear per finding. Source observations are confirmed within inspected code. Incidents and scenario outcomes are conditional risks. Proposed changes are improvement opportunities, alternatives architectural trade-offs, unsupported deployment claims unverified assumptions, absent proof missing evidence and excluded responsibilities non-applicable. Likelihood is qualitative under stated stressors. Confirmed confidence concerns the mechanism only.

## 7. Scorecard

Baseline weights retained for the end-to-end dispatch boundary. Messaging includes HTTP adapters, durability covers attempt evidence, DR covers restoring that evidence and concurrency includes replay. Non-applicable scheduler internals receive no weight. Scale anchors are 20 for a broken core guarantee, 35 for partial safeguards without a demonstrated bound and 50 for coherent but materially incomplete controls. H means high confidence from static review, T adds targeted harness evidence, P means moderate or lower confidence and a provisional score for supplied controls only. External environments remain unscored.

Dimension | Weight % | Score /100 | Points | Strength / weakness and gates | Verification
---|---:|---:|---:|---|---
Architecture|8|55|4.40|Clear adapter boundary / unclear receipt ownership F11|H
Integrity|14|20|2.80|Version lookup / dropped failures and false outcomes F01 F03 F05 F13|T
Capacity|8|35|2.80|Configurable consumers / shared workers F10|P
Timing|7|35|2.45|Expiry guard / late admission F06|P
Concurrency and distribution|12|20|2.40|Group coordination / unguarded native replay F02|H
Resilience|12|20|2.40|Timeouts / swallowed failures and orphaning F01 F04|T
Durability|9|20|1.80|Registry keys / volatile bindings F02 F04 F07|H
Messaging and integration|6|30|1.80|Explicit ack / unverifiable receipt F01 F11|T
Security controls|8|45|3.60|Read role and TLS support / endpoint and identity gaps F05 F08 F09|P
Operations|4|30|1.20|Health plumbing / missing progress signal F14|P
Deployment|3|30|0.90|Non-root image / broken inputs F12|H
Disaster recovery|4|20|0.80|Kafka history potentially reusable / no proven safe replay F02 F04|P
QA|3|25|0.75|Negative cases / stale fixtures F12|H
Maintenance|2|50|1.00|Small classes / drifting contracts F05 F12|H
**Total**|100||29.10||

## 8. Strengths

Small synchronous classes make the ack boundary inspectable. Parameterized registry reads, exact composite target key, FK and a provisioned SELECT role reduce accidental mutation if used. Requesters select a registered dataset. Reusable TLS clients avoid per-request keystore construction. Agent-side observation removes connector dependence on job duration when monitoring is isolated. Each benefit depends on the corresponding controls below.

## 9. Consolidated findings register

ID|Problem|Component|Severity|Likelihood|Confidence|Priority|Root cause|Impact|Recommended fix|Status
---|---|---|---|---|---|---|---|---|---|---
F01|Lost dispatch after normal return|Kafka intake|Critical|High|Confirmed|P0|Normal return conflates all outcomes|Whole affected partition range or fleet during outage|Persist an inbox or obtain a durable downstream receipt before ack|Open
F02|Duplicate native submission|Connector and z/OS agent|Critical|Medium|Confirmed|P0|No durable attempt ownership across JES|One duplicate per extra successful submission, potentially a whole replay window including financial postings.|Atomically claim tenant and attempt with immutable payload digest at the side-effect owner|Open
F03|Unsupported success and failure claims|z/OS observation|Critical|Medium|Confirmed|P0|Missing evidence treated as terminal evidence|Dependent workflow may advance on invented success or retry live work.|Represent UNKNOWN separately|Open
F04|Lost completion after acceptance|Agent to Kafka|Critical|Medium|Confirmed|P0|Volatile monitoring and publication|All in-flight jobs on a failed agent can become orphans|Persist monitor ownership and terminal evidence with an outbox|Open
F05|Unbound execution identity|Request validation|High|Medium|Confirmed|P0|Routing treated as authorization|Incorrect attribution within a tenant|Agree a versioned contract, canonicalize once, enforce authenticated producer scope via trusted ingress or isolated ACLs, compare owner and require stable attempt IDs|Open
F06|Deadline checked too early|Dispatch timing|High|High|Confirmed|P1|No end-to-end time budget|An entire slow lane can miss cutoff and submit late if deadline means latest acceptance.|Define cutoff semantics|Open
F07|Ambiguous routing across versions|PostgreSQL registry|High|Low|High|P1|Inconsistent identity and snapshot rules|All targets sharing the ambiguous LPAR could run on the wrong system.|Preflight collisions, enforce canonical unique keys and exact join in one snapshot|Open
F08|Transport policy accepts insecure endpoints|HTTP clients|High|Unknown|Confirmed|P0|Policy label substitutes for URI enforcement|Affected credential scope and routed jobs if misconfigured.|Require approved HTTPS authorities and secret namespaces before I/O, enforce egress policy and verify peer identity|Open
F09|Stale credentials and cold-start contention|Vault and HTTP cache|High|Medium|Confirmed|P1|Cache lifetime unrelated to credential lifetime|Fleet handshake failures on reconnect plus F01 losses|Bound cache and token lifetime, coalesce loads, refresh with jitter before expiry and retire old pools under explicit revocation policy.|Open
F10|Shared workers block intake|Connector and agent capacity|High|High|High|P1|Blocking work shares scarce slots|One LPAR then unrelated partitions sharing listeners|Separate bounded admission and durable monitor scheduling|Open
F11|Receipt and protocol ambiguity|AgentClient and z/OSMF|High|Medium|Confirmed|P0|Transport success substitutes for correlated acceptance|All jobs on an incompatible route can lose correlation.|Allowlist protocols and validate status, body and destination against per-adapter contracts|Open
F12|Unreproducible release checks|Build and tests|High|Very High|Confirmed|P1|Artifacts drifted across revisions|All clean builds using that context, potentially delayed emergency recovery.|Correct build inputs, align probes, explicitly provision versioned DDL and run real PostgreSQL, Kafka and mTLS fixtures before promotion.|Open
F13|Hercules spool misattribution|Hercules integration|High|Medium|Confirmed|P1|Shared spool lacks exact attempt isolation|Overlapping jobs and validity of simulator-based qualification.|Bind exact native IDs, isolate records by job, cap retained bytes and return unknown on missing evidence or rotation.|Open
F14|Business failure invisible to health|Operations|High|High|Confirmed|P1|No business progress invariant in supplied telemetry|Fleet-wide silent divergence, delayed detection and extra log sensitivity.|Track durable stages with source coordinates, route revision and protected evidence|Open
F15|Stale native queries|z/OS agent|High|Unknown|Confirmed|P1|Job ID alone|Wrong prior outcome|Scope and expire bindings|Open

## 10. Detailed findings

### Finding F01 — Lost dispatch after normal return

**Kafka intake · Confirmed defect · Critical · P0**  
Likelihood High · Confidence Confirmed · Integrity risk  
**Location and evidence** — ExecutionRequestConsumer:35–37, JobDispatchService:38–90, KafkaConfiguration:22–25

**Root cause** — Normal return conflates all outcomes.

**Trigger and failure mechanism** — A Vault outage or agent refusal throws inside submitJob. The catch logs and returns, so the listener acknowledges. Malformed, expired and absent routes also return. A committed offset can pass a job never handed off.

**Existing protection and limits** — Manual acknowledgement protects thrown failures only. JDBC failures escape to fixed 500 ms retries (three retries for eligible errors), with no explicit durable recoverer. Do not assume a particular recovered offset commit.

**Impact and blast radius** — Whole affected partition range or fleet during outage. Lag may fall while jobs disappear.

**Detection and recovery** — Compare source offsets to durable dispositions. Freeze affected ranges and reconcile before selective replay.

**Correction** — Persist an inbox or obtain a durable downstream receipt before ack. Persist rejection reasons, quarantine invalid records and pause on failed persistence. Classify pre-send failures separately from unknown sends.

**Alternative and trade-off** — Kafka transactional handoff to a work topic reduces database writes but transfers the same HTTP boundary to its consumer.

**Verification and acceptance** — Crash around each write and ack, break JDBC and Vault beyond retry exhaustion. Every committed record must map to a durable disposition or pending owner.

**Residual risk** — Retention gaps can still erase evidence.

**Effort** — Large. Requires coordinated changes and failure testing across boundaries. **Dependencies** — Atlas disposition contract and F02.

### Finding F02 — Duplicate native submission

**Connector and z/OS agent · Confirmed defect · Critical · P0**  
Likelihood Medium · Confidence Confirmed · Replay integrity risk  
**Location and evidence** — AgentClient:50–102, ../zos-agent/src/ZosLparAgent.java:179–205, ExecutionRequestConsumer:35–37

**Root cause** — No durable attempt ownership across JES.

**Trigger and failure mechanism** — JES accepts, then the process dies before offset commit or the submit output lacks a parseable ID and the agent returns 502. Redelivery or operator retry invokes submit again. The supplied agent runs submit before storing context.

**Existing protection and limits** — Attempt IDs aid correlation but impose no uniqueness. Consumer group assignment cannot fence a previously issued HTTP call.

**Impact and blast radius** — One duplicate per extra successful submission, potentially a whole replay window including financial postings.

**Detection and recovery** — Match attempt, route and JES records. Hold ambiguous jobs and reconcile downstream postings before authorizing a new attempt.

**Correction** — Atomically claim tenant and attempt with immutable payload digest at the side-effect owner. Return prior receipt on identical repeat, reject conflicts. Journal intent before submit, bind native ID afterward and block unknowns pending authoritative lookup.

**Alternative and trade-off** — Without native deduplication or conclusive lookup, manual holds sacrifice availability to preserve integrity. A lease alone cannot fence JES.

**Verification and acceptance** — Race two instances, drop responses and kill after submit before binding. Require at most one native effect and visible unresolved state for every gap.

**Residual risk** — Native side effects can remain unknowable. Require business-level duplicate controls.

**Effort** — Architectural Redesign. Changes the ownership and recovery protocol across systems. **Dependencies** — JES operator and Atlas identity owner.

### Finding F03 — Unsupported success and failure claims

**z/OS observation · Confirmed defect · Critical · P0**  
Likelihood Medium · Confidence Confirmed · Business integrity risk  
**Location and evidence** — ../zos-agent/src/ZosLparAgent.java:238–325, AgentClient:65–76

**Root cause** — Missing evidence treated as terminal evidence.

**Trigger and failure mechanism** — After a status line passes two string checks, empty or unrecognized OUTPUT with no matched error falls through to SUCCEEDED and CC 0000. Monitor timeout or exception becomes FAILED even if JES is running. Nonzero RC always fails despite maxAllowedRc sent by connector.

**Existing protection and limits** — Explicit JCL error and abend matching helps recognized formats only. Whether nonzero thresholds should apply needs contract approval.

**Impact and blast radius** — Dependent workflow may advance on invented success or retry live work.

**Detection and recovery** — Compare observations with retained authoritative job output. Stop affected successors and reconcile completed side effects manually.

**Correction** — Represent UNKNOWN separately. Require verified job identity, terminal state and explicit RC provenance. Version the allowed RC policy and preserve native evidence.

**Alternative and trade-off** — Use an authoritative job-status API if available, accepting integration cost.

**Verification and acceptance** — Replay empty, truncated, unrelated, RC 4 with thresholds 0 and 4, abend and late completion fixtures. Zero unsupported terminal claims.

**Residual risk** — Spool retention and parser changes still need monitoring.

**Effort** — Large. Requires coordinated changes and failure testing across boundaries. **Dependencies** — Atlas state model and F02.

### Finding F04 — Lost completion after acceptance

**Agent to Kafka · Confirmed defect · Critical · P0**  
Likelihood Medium · Confidence Confirmed · Durability risk  
**Location and evidence** — ../zos-agent/src/ZosLparAgent.java:195–205,318–384 and ../hercules-agent/src/HerculesLparAgent.java:224–225,425–434

**Root cause** — Volatile monitoring and publication.

**Trigger and failure mechanism** — Restart after HTTP success discards queued monitoring. Kafka delivery failure ends in logging. A timed-out publish may also land late.

**Existing protection and limits** — Waiting for broker acknowledgement helps while alive. No durable pending publication or restart scan is visible in these paths.

**Impact and blast radius** — All in-flight jobs on a failed agent can become orphans. Workflows stall or initiate unsafe retries.

**Detection and recovery** — Alarm on missing observations by attempt age. Inventory JES before replaying observations with stable IDs.

**Correction** — Persist monitor ownership and terminal evidence with an outbox. Resume on restart, deduplicate at Atlas and reject stale transitions.

**Alternative and trade-off** — An external reconciler can own recovery if it has durable native bindings and adequate history.

**Verification and acceptance** — Kill after HTTP success, isolate broker then restore. Account for every binding and apply each logical terminal once.

**Residual risk** — Missing native history limits reconstruction.

**Effort** — Large. Requires coordinated changes and failure testing across boundaries. **Dependencies** — F02 F03 and Atlas consumer.

### Finding F05 — Unbound execution identity

**Request validation · Confirmed defect · High · P0**  
Likelihood Medium · Confidence Confirmed · Authorization risk  
**Location and evidence** — model/ExecutionRequest.java, JobDispatchService:38–80, TargetConfigurationRepository:30–46, AgentClient:67–82

**Root cause** — Routing treated as authorization.

**Trigger and failure mechanism** — A routable record with another application ID and no attempt ID reaches submission. The DB owner is read but the request application is forwarded. Type, schema and required identity are unchecked. Proposed test schema requires additional fields including idempotencyKey.

**Existing protection and limits** — Tenant predicate, prepared SQL and fixed dataset constrain selection. Actual producer entitlements are unverified.

**Impact and blast radius** — Incorrect attribution within a tenant. Unauthorized dispatch depends on upstream access controls.

**Detection and recovery** — Compare owner, request identity and agent observation. Suspend inconsistent records and review producer provenance.

**Correction** — Agree a versioned contract, canonicalize once, enforce authenticated producer scope via trusted ingress or isolated ACLs, compare owner and require stable attempt IDs. Bound parameters. Quarantine mismatches.

**Alternative and trade-off** — One trusted ingress simplifies connector policy but requires evidence of isolation and replay controls.

**Verification and acceptance** — Test missing IDs, wrong owner, whitespace variants, unknown versions and unauthorized tenant. Zero agent calls for invalid cases.

**Residual risk** — A compromised authorized producer remains material.

**Effort** — Medium. Scoped implementation and integration qualification. **Dependencies** — Atlas and Kafka administrators.

### Finding F06 — Deadline checked too early

**Dispatch timing · Confirmed defect · High · P1**  
Likelihood High · Confidence Confirmed · Timing risk  
**Location and evidence** — JobDispatchService:53–85, AgentClient:50–99, VaultCertificateClient:43–75

**Root cause** — No end-to-end time budget.

**Trigger and failure mechanism** — A request passes Instant.now then waits for two queries, cold secrets and HTTP. Deadline is optional and absent from the outbound body. Even the configured timeout has a one-second floor.

**Existing protection and limits** — Early expiry check filters stale arrivals only.

**Impact and blast radius** — An entire slow lane can miss cutoff and submit late if deadline means latest acceptance.

**Detection and recovery** — Compare deadline to agent admission and JES timestamps with uncertainty. Hold late jobs for business review.

**Correction** — Define cutoff semantics. Inject Clock, propagate deadline, cap waits by remaining monotonic budget and enforce at the final controllable boundary with skew allowance.

**Alternative and trade-off** — Admission-only deadlines cost less if explicitly accepted. Hard native cutoffs require native support.

**Verification and acceptance** — Delay each stage across cutoff and step clocks both ways. No admissions outside agreed bound, every expiry recorded.

**Residual risk** — JES queue delay remains independent.

**Effort** — Medium. Scoped implementation and integration qualification. **Dependencies** — F01 and clock SLO.

### Finding F07 — Ambiguous routing across versions

**PostgreSQL registry · Conditional risk · High · P1**  
Likelihood Low · Confidence High · Routing integrity risk  
**Location and evidence** — db/init/01_schema.sql:1–35, LparConnectionRepository:29–46, TargetConfigurationRepository:30–46

**Root cause** — Inconsistent identity and snapshot rules.

**Trigger and failure mechanism** — Case-distinct primary keys can match LOWER(lpar_id) together under ordinary case-sensitive text equality. First row wins. Separate reads can also pair an old target with a repointed connection during rollout.

**Existing protection and limits** — Exact FK and target composite key protect existence but cannot ensure that lookup selects that FK row.

**Impact and blast radius** — All targets sharing the ambiguous LPAR could run on the wrong system.

**Detection and recovery** — Audit grouped normalized IDs and historical route versions. Freeze changes and verify actual destination before replay.

**Correction** — Preflight collisions, enforce canonical unique keys and exact join in one snapshot. Pin immutable destination and dataset release to the attempt and define revocation checks.

**Alternative and trade-off** — Exact case-sensitive IDs avoid normalization if all writers preserve case. Joining alone cannot prevent later mutation.

**Verification and acceptance** — Race registry updates with reads. Require one approved version pair or rejection, including replay after failover.

**Residual risk** — Dataset contents can change outside SQL.

**Effort** — Medium. Scoped implementation and integration qualification. **Dependencies** — Registry owner and F02.

### Finding F08 — Transport policy accepts insecure endpoints

**HTTP clients · Confirmed defect · High · P0**  
Likelihood Unknown · Confidence Confirmed · Confidentiality risk  
**Location and evidence** — AgentClient:38–99, VaultCertificateClient:28–71

**Root cause** — Policy label substitutes for URI enforcement.

**Trigger and failure mechanism** — An HTTP address can be constructed for Vault or agent. Vault sends its token header and the agent client logs mTLS on any success. A configured SSLContext does not require the URI to use HTTPS.

**Existing protection and limits** — MTLS mode check and TLS key stores support secure operation. Seed uses HTTPS. No actual plaintext production traffic established.

**Impact and blast radius** — Affected credential scope and routed jobs if misconfigured.

**Detection and recovery** — Inspect effective endpoints without secrets. Stop bad routes, rotate exposed credentials and audit use.

**Correction** — Require approved HTTPS authorities and secret namespaces before I/O, enforce egress policy and verify peer identity. Limit and redact response bodies in errors.

**Alternative and trade-off** — Managed proxy termination shifts the trust boundary and needs documented local protection.

**Verification and acceptance** — Reject insecure or unapproved endpoints before outbound requests. Test wrong CA, hostname and missing client cert. No raw errors in logs.

**Residual risk** — Trusted endpoint compromise remains possible.

**Effort** — Medium. Scoped implementation and integration qualification. **Dependencies** — PKI and deployment policy.

### Finding F09 — Stale credentials and cold-start contention

**Vault and HTTP cache · Confirmed defect · High · P1**  
Likelihood Medium · Confidence Confirmed · Credential lifecycle risk  
**Location and evidence** — AgentClient:31,108–127, VaultCertificateClient:27–70

**Root cause** — Cache lifetime unrelated to credential lifetime.

**Trigger and failure mechanism** — Same-reference rotation retains old TLS context. Changed references accumulate clients. Concurrent misses build before putIfAbsent and a static token can expire before the next fetch.

**Existing protection and limits** — Concurrent map protects insertion only. Warm reuse avoids most Vault reads.

**Impact and blast radius** — Fleet handshake failures on reconnect plus F01 losses. Old trust may persist longer than intended.

**Detection and recovery** — Track certificate version, expiry, refresh errors and cache size. Canary refreshed credentials before draining stale clients.

**Correction** — Bound cache and token lifetime, coalesce loads, refresh with jitter before expiry and retire old pools under explicit revocation policy.

**Alternative and trade-off** — Controlled rolling restart is simpler for infrequent rotation if overlap and emergency revocation are proven.

**Verification and acceptance** — Rotate under unchanged refs and concurrent cold starts. One active load per key per instance, bounded cache and no use beyond approved overlap.

**Residual risk** — Vault outage beyond overlap requires fail-closed pause.

**Effort** — Medium. Scoped implementation and integration qualification. **Dependencies** — F01 F08 and Vault owner.

### Finding F10 — Shared workers block intake

**Connector and agent capacity · Conditional risk · High · P1**  
Likelihood High · Confidence High · Availability risk  
**Location and evidence** — ExecutionRequestConsumer:29–37, ../zos-agent/src/ZosLparAgent.java:51,115,199,238–265,375–383

**Root cause** — Blocking work shares scarce slots.

**Trigger and failure mechanism** — Four long monitors can occupy the same four workers serving HTTP. Sleeping, command waits and Kafka waits delay intake. Queued requests may outlive client timeouts. Serial consumer work extends poll gaps.

**Existing protection and limits** — Fixed pool limits running tasks but supplies no explicit bounded admission. Listener concurrency alone increases offered load.

**Impact and blast radius** — One LPAR then unrelated partitions sharing listeners. Rebalance and retry can amplify backlog.

**Detection and recovery** — Measure oldest queued age, poll gaps, thread occupancy and pending requests. Pause overloaded routes and reconcile expired requests before gradual drain.

**Correction** — Separate bounded admission and durable monitor scheduling. Apply per-LPAR quotas and fair queues, cap command duration, limit poll batch and pause before saturation.

**Alternative and trade-off** — Sharding by LPAR improves isolation at cost of skew and more partitions.

**Verification and acceptance** — Hold four monitors, slow Kafka and burst a second tenant. Demonstrate bounded queues, responsive health and no load-induced ownership churn within envelope.

**Residual risk** — Hot routes can still exceed physical capacity.

**Effort** — Large. Requires coordinated changes and failure testing across boundaries. **Dependencies** — F01 F02 F04.

### Finding F11 — Receipt and protocol ambiguity

**AgentClient and z/OSMF · Confirmed defect · High · P0**  
Likelihood Medium · Confidence Confirmed · Integration integrity risk  
**Location and evidence** — AgentClient:49–102, README.md:7,183–205

**Root cause** — Transport success substitutes for correlated acceptance.

**Trigger and failure mechanism** — Any 2xx including empty success is logged as submitted. Returned jobid is discarded. ZOSMF sends only file via PUT, bypassing documented agent publication. Any other agent type falls into POST.

**Existing protection and limits** — Non-2xx raises an error but F01 swallows it. External z/OSMF observer unverified.

**Impact and blast radius** — All jobs on an incompatible route can lose correlation.

**Detection and recovery** — Compare accepted logs to native IDs and observation coverage. Disable unproven routes and investigate gaps manually.

**Correction** — Allowlist protocols and validate status, body and destination against per-adapter contracts. Store binding before completion. Keep direct mode disabled until an observer is proven.

**Alternative and trade-off** — Restrict to the agent for simpler ownership and fewer deployment paths.

**Verification and acceptance** — Exercise empty 204, malformed 200, wrong route and valid receipts. Zero false acceptance and full native mapping.

**Residual risk** — Response loss still needs F02.

**Effort** — Medium. Scoped implementation and integration qualification. **Dependencies** — F02 F04.

### Finding F12 — Unreproducible release checks

**Build and tests · Confirmed defect · High · P1**  
Likelihood Very High · Confidence Confirmed · Deployment risk  
**Location and evidence** — Dockerfile:4–9,19–22, JobDispatchServiceTest:38–116, application-test.properties, compose.yml

**Root cause** — Artifacts drifted across revisions.

**Trigger and failure mechanism** — Docker copies absent root contracts and examples. Test uses auth_token absent from DDL and obsolete HTTP token expectations. Test migration path is absent. Compose lacks init script mount and health probe fixes port 9080 despite configurable server port.

**Existing protection and limits** — Non-root runtime and test scaffolding are useful. Image packaging skips tests. External provisioning could initialize DB.

**Impact and blast radius** — All clean builds using that context, potentially delayed emergency recovery.

**Detection and recovery** — Run clean CI and inspect schema and actual probe port. Restore last verified image and compatible registry snapshot.

**Correction** — Correct build inputs, align probes, explicitly provision versioned DDL and run real PostgreSQL, Kafka and mTLS fixtures before promotion.

**Alternative and trade-off** — External schema pipeline works with startup compatibility checks.

**Verification and acceptance** — Build without target, start on alternate port, verify empty DB bootstrap and rollback. Require green test reports.

**Residual risk** — Production infrastructure parity remains unverified.

**Effort** — Medium. Scoped implementation and integration qualification. **Dependencies** — CI and database owner.

### Finding F13 — Hercules spool misattribution

**Hercules integration · Confirmed defect · High · P1**  
Likelihood Medium · Confidence Confirmed · Evidence integrity risk  
**Location and evidence** — ../hercules-agent/src/HerculesLparAgent.java:288–357, db/init/02_seed.sql:1–15

**Root cause** — Shared spool lacks exact attempt isolation.

**Trigger and failure mechanism** — Concurrent windows accumulate unrelated output. A matching job name selects a banner, but parsing scans the entire collected text. Another job’s abend or RC can decide the result. Absent CC defaults to zero.

**Existing protection and limits** — Start offset and name filter narrow candidates but allow overlapping output. Reads cap individual chunks at 1 MiB while accumulated text grows.

**Impact and blast radius** — Overlapping jobs and validity of simulator-based qualification.

**Detection and recovery** — Compare per-job spool slices to emitted IDs. Discard contaminated test conclusions and requalify.

**Correction** — Bind exact native IDs, isolate records by job, cap retained bytes and return unknown on missing evidence or rotation.

**Alternative and trade-off** — Serialize simulator workloads temporarily, sacrificing concurrency coverage.

**Verification and acceptance** — Interleave identical names and distinct RCs with truncation. Zero cross-job attribution or unsupported success.

**Residual risk** — Simulator parity with JES remains unproven.

**Effort** — Large. Requires coordinated changes and failure testing across boundaries. **Dependencies** — F03 and test environment owner.

### Finding F14 — Business failure invisible to health

**Operations · Confirmed defect · High · P1**  
Likelihood High · Confidence Confirmed · Detectability risk  
**Location and evidence** — application.properties, Dockerfile HEALTHCHECK, JobDispatchService:38–90, AgentClient:94–102

**Root cause** — No business progress invariant in supplied telemetry.

**Trigger and failure mechanism** — Disabled listener or repeated caught failures can leave a running web process. Some warnings lack attempt or source coordinates and errors include raw remote text.

**Existing protection and limits** — Actuator dependencies and logs aid diagnosis. No demonstrated link between health and accounted attempts. External dashboards unknown.

**Impact and blast radius** — Fleet-wide silent divergence, delayed detection and extra log sensitivity.

**Detection and recovery** — Compare independent Atlas sent counts and oldest outstanding attempts to native receipts and observations. Halt dispatch on unexplained gaps.

**Correction** — Track durable stages with source coordinates, route revision and protected evidence. Alert on age and mismatches. Separate readiness from liveness and restrict sensitive logs.

**Alternative and trade-off** — External reconciliation reduces instrumentation coupling but increases detection lag.

**Verification and acceptance** — Disable intake and simulate green HTTP with failed handoffs. Require an alert within approved detection budget and complete forensic reconstruction.

**Residual risk** — Telemetry outages require independent checks.

**Effort** — Medium. Scoped implementation and integration qualification. **Dependencies** — F01 F04 and SRE.

### Finding F15 — Stale native queries

**z/OS agent · Confirmed defect · High · P1**  
Likelihood Unknown · Confidence Confirmed · Recovery integrity risk  
**Location and evidence** — ../zos-agent/src/ZosLparAgent.java:52–53,198,213–215,261

**Root cause and mechanism** — The in-memory maps use job ID without execution generation. On ID reuse a new name replaces the old name but the old outcome remains available to a query until overwritten. Entries accumulate with distinct IDs. Concurrent maps protect individual operations only.

**Impact and detection** — A reconciliation client relying on that query could close a newer job using stale evidence. No such connector query is established. Compare query identity to submission time, system and attempt. Quarantine conflicts and rebuild from authoritative history.

**Correction and alternative** — Bind queries to durable execution generation and expire memory entries after archival. Disabling ID-only recovery costs operator time but prevents accidental reliance.

**Verification** — Reuse an ID before the second completion and deliver the old completion late. Require zero stale responses and bounded cache occupancy.

**Residual risk and effort** — Native history can expire. Medium effort for a versioned query contract dependent on F02 and F04.

## 11. Root cause analysis

Fundamental root cause|Related findings|Affected components|Consequences|Foundational fix
---|---|---|---|---
External effects lack durable ownership|F01 F02 F04 F11 F15|Listener, adapters, Atlas|Loss, duplicates, stale recovery|Claim, receipt and reconciliation protocol
Inference replaces evidence|F03 F13 F14|Observers, operations|False terminal decisions and invisible gaps|Evidence-gated transitions and independent balancing
Unbound identity or lifetime|F05 F07 F08 F09|Registry, PKI, ingress|Wrong destination or stale trust|Immutable authorized route and credential lifecycle
No coordinated admission budget|F06 F10|Consumer, workers|Late work and cascading timeout|Deadline and capacity enforcement per destination
Release drift|F12|CI and deployment|Cannot reliably rebuild or recover|Clean environment qualification

## 12. Systemic and cross-component risk

Highest danger is F10 → F01 → F02 → F03. Queue delay obscures submission, acknowledged timeout invites a manual rerun, then an unsupported success can release dependent work. More consumers increase offered pressure. Adding generic retries before solving F02 increases exposure. F04 plus F15 can turn an attempted recovery into misattribution. Agent businessOutcome is UNDETERMINED even when executionStatus is SUCCEEDED (z/OS lines 340–348). Actual dependency release by Atlas is unverified.

## 13. Concurrency and distributed correctness

A group member losing a partition cannot retract bytes already sent. Another consumer or group may issue the same intent. After a network partition a lease check followed by submit still has a gap unless the effect owner enforces fencing. Require atomic uniqueness across all submitters, including DR and administrative paths. On uncertain ownership stop new effects for that key. Plan for stale results crossing cancellation, migration or retry. Record cancellation requested separately from cancellation confirmed. Require monotonic per-attempt state, immutable terminal evidence and explicit conflict review. z/OS publishes a random event UUID, tenant/jobRun key and fixed terminal sequence 3. Deduplicating solely on event UUID would not collapse regenerated observations. No controller quorum or Atlas offset model was verified.

## 14. Capacity and cost model

All figures below are illustrative calculations. No measured throughput or service limit is implied.

* **Normal** — 3 million requests/day averages 34.72/s. Valid warm requests require two reads, roughly 69.44 SQL reads/s before replay. With 16 active serial lanes and 50 ms mean occupied time including commits, an ideal ceiling is 320/s. At a chosen 70% load budget use 224/s. Active lanes ≤ min(request partitions, replicas × concurrency). Require at least ceil(arrival rate × service seconds / target utilization) balanced partitions and lanes. One hot partition at 50 ms caps its own lane near 20/s.
* **Spike** — 100,000 arrivals in 1 ms is a 100 million/s interval rate. At 1 KiB each this represents 102.4 MB before replication, equivalent to 819.2 Gb/s over that millisecond if actually transported then. Equal timestamps do not prove equal arrival times. Clearing in one second at 50 ms would require at least 5,000 perfectly balanced busy lanes, 200,000 SQL reads/s and 100,000 accepted submissions/s. No evidence supports this. Prefer durable smoothing and explicit maximum age.
* **Degraded** — 16 lanes at 15 s occupied time yield about 1.07 attempts/s, possibly zero useful acceptances. Two distinct cold secret reads have 10 s configured timeouts each before agent I/O. These are not an overall bound. With 20 records sequentially taking 15 s, a poll cycle consumes 300 s before other overhead. Compare measured worst batch time with deployed max.poll.interval.ms. Eligible DB failures can reach four deliveries per retry cycle, more across restarts. Concurrent cold misses can cost up to two reads per constructing caller.
* **Recovery** — at 224 useful/s and 34.72 new/s, 100,000 queued requests drain in about 528 s and one million in 88 minutes using backlog/(useful rate − arrivals). At nonpositive surplus recovery never converges. Apply per-route rates, expired holds and reconciliation cost. Falling lag can instead reflect F01.
* **In flight** — mean active jobs ≈ accepted rate × mean duration. At 34.72/s and 300 s expect about 10,416 active. Sustaining 100,000 at that duration requires 333.3/s. Four dedicated blocking monitor slots held for 300 s support about 0.013 completions/s per process before shared HTTP contention. This is a hypothetical occupancy model, not JES capacity.
* **Resources** — size JDBC connections from query rate × measured connection hold seconds plus burst margin, summed across replicas within DB limits. Measure query plans including LOWER without matching expression index. Measure CPU seconds per accepted job × rate / utilization for cores. Heap budget includes fetch buffers, parsed payloads, HTTP responses, clients, command output, queues and live bindings. Profile allocation, GC, thread waits, sockets, descriptors and native RSS. At 3 million/day and 2 KiB combined logical evidence per job, 30 days consumes 184.32 GB decimal before indexes, WAL, replicas and backups. Budget quarantine, spool and outbox independently. Long-term costs depend on retention and replay frequency.

## 15. Performance and timing precision

Timestamp resolution is representable granularity. Instant fields can represent fractional seconds, while z/OS duration subtracts epoch milliseconds and clamps negatives. Accuracy requires a measured UTC error bound. Measurement precision depends on actual clock ticks, sampling and jitter. Scheduling precision concerns Atlas eligibility versus intended time. Dispatch latency spans Kafka residence, poll, decode, JDBC, trust setup, HTTP queue and native admission. Actual start is when JES runs the job. ZosLparAgent.java:179 records startedAt **before submit**, and lines 318–321 end at publication preparation. This confirmed F06 integration defect conflates elapsed monitoring time with execution. Correct labels and require authoritative JES start/end or explicit unavailable. Verify by holding jobs in JES and comparing timestamps.

Use monotonic elapsed timers locally including monitor timeouts (currently wall time at lines 238–246), measured clock offset bounds across hosts and separate cutoff policy. Measure scheduled, produced, received, admitted, submitted, started, finished and observed timestamps by attempt. Budget each stage from agreed cutoff minus skew and safety reserve. Measure full-path percentiles directly. Polling, JVM pauses, network queues and JES arbitration preclude a hard nanosecond dispatch guarantee here. Hardware timestamping and disciplined clocks may improve measurement, without constraining JES.

## 16. Resilience and containment

During failure pause affected destinations before retries saturate healthy ones. Keep group polling within budget or use a durable handoff. Bound retry count and elapsed age with jitter only for proven safe operations. Rate-limit probes when recovering. z/OS runCommand at lines 466–489 waits for process completion without a timed wait. A blocked command can defeat the monitor loop deadline. Include blocked subprocess and output stream tests under F10, enforce command deadlines and reconcile uncertain submit termination. Use independent readiness for intake, ability to persist and per-route admission. Never restart all replicas because a common dependency is slow.

## 17. Security and compliance

F05/F08/F09/F14 are the immediate controls. Apply [OWASP TLS guidance](https://cheatsheetseries.owasp.org/cheatsheets/Transport_Layer_Security_Cheat_Sheet.html) to enforce authenticated transport. Confirm Kafka authentication, topic and group ACLs, PostgreSQL peer verification, runtime DB grants, Vault policy and workload identity, agent certificate authorization and dataset permissions in the deployed environment. The supplied read role spans tenants. Validate whether shared trust is approved. Separate mapping approval, deployment, execution and replay privileges. Require dual control over sensitive reruns, tamper-evident evidence, redacted logs and tested access revocation.

Compose is development evidence only. It exposes plaintext single-node Kafka with auto-created topics and replication one for internal state, plus PostgreSQL with development credentials. SQL also seeds a development role password. Keep isolated, prohibit promotion and rotate any reused values. Require image digests, signed provenance, SBOM and dependency scan against the exact promoted build. No CVE clearance, encryption-at-rest proof, jurisdiction, retention schedule or compliance attestation was available.

## 18. Adversarial scenario matrix

Each row links to the protection, evidence and recovery limitations detailed in section 10. These are modeled combinations.

Trigger and preconditions|Progression and safeguard limit|Spread and impact|Detection|Recovery and residual
---|---|---|---|---
Burst + slow agent F06 F10|Four monitors block HTTP, timeout cannot retract queued calls|LPAR backlog and late effects|Poll gaps, queue age, JES admission|Pause route, reconcile, ramp slowly. Cutoffs may be lost
JES accepts + response lost F01 F02|Exception returns normally, acknowledgement advances|One unknown per lost response, replay duplicates|Receipt gap vs JES|Hold, bind and reconcile. Missing history may preclude retry
Crash before commit + rebalance F02|Group reassigns after native effect|Duplicate attempts across replayed partitions|Duplicate native bindings|Fence ownership and inspect postings. Compensation may require approval
DB failover + retry exhaustion F01 F07|Lookup errors repeat or stale route appears after restore|Multiple routes stalled or wrong|Retry and configuration generation alarms|Validate registry watermark and offsets before resume. History may differ
Broker outage + agent restart F04|Publish wait ends, volatile monitor disappears|All local in-flight jobs orphaned|Age of unresolved attempts|Recover JES inventory and republish stable evidence. Late original may arrive
Credential expiry + rollout F08 F09|Cold nodes fail while warm nodes retain old trust|Fleet divergence and missing dispatch|Certificate versions and receipt deficit|Canary refresh and reconcile failed interval. Revocation window persists
Clock step + timeout F03 F06|Wall deadline jumps, observer marks running job failed|Workflow retries active work|Clock offset and contradictory native state|Block successors and verify native evidence. Historical times uncertain
DR + million-record replay F02 F04 F15|Old bindings and reused IDs meet new offsets|Multi-tenant duplicate or stale completion|Balance restored ledger against JES|Fence old site, reconcile before rate-limited replay. No automatic resolution of unknowns
Schema rollout + healthy web F05 F12 F14|Missing identity accepted or invalid records acknowledged|Producer cohort silently lost or misattributed|Contract rejection and receipt ratios|Stop producer version, quarantine and repair. Old payload provenance may be lost
Concurrent same-name jobs F13|Spool windows overlap despite offset guard|Test results contaminate qualification|Compare isolated evidence|Repeat with unique bindings. Simulator remains limited
Cancellation + delayed terminal F02 F03|Control semantics external, stale result may race retry|Workflow state conflict if Atlas lacks guards|Conflicting attempt sequence|Hold dependent work and reconcile by attempt. Irreversible work may stand

## 19. Risk prioritization

Priority|Severity and likelihood|Decision
---|---|---
P0|Critical high F01, critical medium F02 F03 F04|Stop unaccounted effects and unsupported completion first
P0|High medium F05 F11, high unknown F08|Block untrusted or unverified routes
P1|High very high F12, high high F06 F10 F14|Restore qualification, admission and detection before load
P1|High medium F09 F13, high low F07, high unknown F15|Close lifecycle risks before enabling affected paths

## 20. Architecture recommendations

Keep the read-only registry. Put durable attempt ownership in an existing authoritative Atlas or agent service if it can enforce the protocol. A new connector database is optional. Use separate permissions for execution evidence. Persist source coordinates uniquely to account for duplicate transport records as well as a unique tenant/attempt identity for logical effects. Preserve payload digest, authorized immutable route, deadline, actor, native binding, evidence and transition sequence. Retain deduplication beyond the maximum replay and restore horizon.

## 21. Proposed changes

```text
Kafka -> validate -> durable rejection OR durable pending intent -> source ack
                                     |
                         bounded per-route admission
                                     |
                       claim -> submitting -> native receipt
                                  |                 |
                             uncertain hold     monitoring
                                  |                 |
                           reconciliation -> verified terminal + outbox
                                                    |
                                       Kafka -> Atlas inbox + state
```

Commit evidence and outbox atomically where they share storage. Commit Atlas inbox and guarded state together. Use compare-and-set progression and reject conflicting digests. Crash after journal commit but before ack must reuse the existing intent. Crash after native call but before receipt must enter reconciliation. Kafka transactions cannot atomically include JES. For Kafka handler configuration consult [Spring Kafka error handling](https://docs.spring.io/spring-kafka/reference/kafka/annotation-error-handling.html) and test actual commit behavior against the promoted version.

## 22. Prioritized roadmap

Effort is relative scope, not calendar time. Each row inherits component-specific changes, dependencies and acceptance tests in section 10. Phase 0 containment remains until permanent fixes pass.

Phase and priority|IDs and owners|Change and prerequisite|Effort and benefit|Exit evidence
---|---|---|---|---
0 P0|F01 F02 F03 F04 F11 operations and Atlas|Freeze unsafe replay, disable unverified routes and gate dependency release pending inventory|Medium, limits irreversible effects|Reconciled inventory, uncertain work held, route-disable drill
0 P0|F05 F08 ingress and PKI|Approve identities and endpoints before enabling traffic|Medium, protects execution authority|Negative contract and TLS tests pass
0 P1|F12 CI|Restore clean builds before qualification|Medium, repeatable rollback|Clean build, migration and probe evidence
1 P0|F02 F11 Atlas and adapter|Agree stable identities then implement claims, receipt and uncertainty protocol|Architectural Redesign, prevents duplicate retry|Crash matrix and conflict tests prove one effect maximum
1 P0|F01 F04 connector and agents|After claim design add durable dispositions, monitoring, outbox and inbox|Large, closes loss windows|Every offset accounted, eventual observation after broker recovery
1 P0/P1|F03 F13 F15 observer owners|After native binding enforce evidence rules and generation-aware lookups|Large, prevents false completion|Job reuse, missing RC and mixed spool suites pass
1 P1|F07 registry|Clean canonical keys before enforcing immutable joins|Medium, stable routing|Concurrent migration and rollback preserve pinned routes
2 P1|F06 F10 connector and agents|After durable intake enforce cutoff, isolated queues and timed commands|Large, bounded load|Spike, skew and degraded-mode gates below
3 P1|F09 F14 PKI and SRE|After binding instrumentation implement safe refresh, balancing, alerting and DR drills|Large, limits silent failure duration|Rotation, independent alert and timed restore evidence
4 P2|F07 F09 F10 F14 performance team|After baseline measure query plans, cache churn, capacity cost and archival tiers|Medium, reduces operating cost|Compare cost per verified completion at equivalent tails and integrity

## 23. Testing and verification strategy

1. Build an independent oracle from generated authorized intents, broker coordinates, native submission journal and terminal fixtures. Count unique effects outside the application. Generate duplicate, reordered, expired, conflicting and malformed events. Require every committed coordinate linked to exactly one disposition, no unauthorized call, no duplicate effect, no unsupported terminal and no regression after terminal.
2. Use real PostgreSQL and Kafka, a controllable TLS/Vault fixture and a native stub with an independent ledger. Repeat critical scenarios on a controlled representative LPAR. Inject loss before/after each durable boundary, long GC pauses, stale ownership, disk full, process kill, DB failover, poison records, rebalance, mixed versions and cancellation. Verify prior and next offsets in the same partition and no cross-tenant blockage beyond approved limits.
3. Run open-loop steady, stepped saturation, same-millisecond 100k burst, skewed partition, 100k active equivalent monitoring, prolonged dependency outage, million-record recovery and multi-day soak through rotation and deployment. Separate queue admission from completion. Record offered, accepted, rejected, held, duplicate, late and completed counts. Include timed-out work to avoid survivor bias.
4. Report p50/p95/p99/p99.9/p99.99 by stage, route and end-to-end with sample counts, confidence intervals and coordinated-omission checks. One million observations yield only about 100 above p99.99. Repeat trials. Capture JFR, GC, heap after collection, locks, CPU throttling, JDBC waits, SQL plans, network bytes, disk growth, broker lag and command concurrency. Find sustainable rate where backlog stays bounded and all SLOs hold during failover.
5. Restore isolated backups with deliberately mismatched Kafka offsets and registry generations. Fence old writers, verify schema and credential versions, recover intent and deduplication records, reconcile JES and financial postings, resume observers before submissions and canary traffic. Time recovery and measure missing evidence. Require operator signoff and exercised rollback.

## 24. Mandatory production gates

All open pending evidence. Exclude an adapter only with enforced disablement.

* **Correctness** — F01–F05, F11, F13, F15. Independent oracle passes all invariants, unknown cases remain visible and blocked until resolved. Obtain signed Atlas/JES reconciliation and cancellation procedures.
* **Authorization** — F05 F07–F09. Demonstrate effective least privilege, endpoint restrictions, protected audit history, credential rotation and revocation without silent loss.
* **Capacity** — F06 F10. Business owners specify tolerated queue age, admission cutoff, skew, useful minimum throughput, tail budgets and headroom per route. Demonstrate finite queues, positive recovery surplus and no unaccounted work in normal, degraded and recovery tests.
* **Release and continuity** — F02 F04 F12 F14. Reproducible signed artifacts, compatible schema rollout, rollback and regional rehearsal meet approved RTO/RPO. Demonstrate no unexplained loss of accepted intents, dual-site fencing and independent detection within agreed time. Retain test ledgers, dashboards and operator records.
* **Governance** — Named risk owners approve data classification, retention, evidence access, residual unknown handling and operating envelope before any production decision.

## 25. Missing information and unverified assumptions

Obtain deployed image and source digests, enabled adapter inventory, Atlas producer and observation state machines, authorized schema, native lookup guarantees, dataset change controls, authoritative job time source and maximum replay age. Obtain actual partition keys and counts, poll settings, broker durability and retention, DB pool and HA configuration, workload distributions, LPAR quotas, Vault renewal, network boundaries, regional topology, on-call runbooks, incident history and recovery results. CI reports, full dependency inventory, approved SLOs, control obligations and cost rates remain missing. External guarantees could reduce exposure only if evidenced and enforced.

## 26. Residual risks

Even a durable protocol may leave a native submission unresolved after evidence destruction. Delayed observations, irreversible financial effects and externally changed JCL require business reconciliation. Capacity remains limited by the slowest authorized destination. Retaining records indefinitely increases privacy and storage exposure. Approve an explicit retention horizon and prohibit unverified replay beyond it.

## 27. Final technical assessment

**NO-GO for mission-critical automated execution.** The decisive evidence is the reproduced acknowledgement after a failed dispatch combined with absence of safe native replay in the inspected path. A faster connector would process the same ambiguity faster. Reassess only against a named release, enabled route list, tested operating limits and independently balanced failure and recovery results.

