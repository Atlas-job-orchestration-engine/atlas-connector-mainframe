# Atlas mainframe connector • Production assurance review
21 December 2026 · cli-fixed working copy · Independent reassessment

## 1. Executive summary

**NO-GO for unattended financial execution.** A Hercules parser probe produced success from application text alone. A delayed same-name job can supply another attempt’s evidence. Moving a retry to a fresh agent can submit twice. These are three different decisions to control — what ran, whether it ran once and whether it finished correctly.

Keep qualification isolated from financial effects. If active, pause uncertain routes and downstream releases, preserve journal files, offsets, route history and native output, then reconcile by business action before authorizing replay. No production incident or financial loss was established.

## 2. Overall architecture score

**41.3/100 provisional — major weaknesses.** The score measures demonstrated suitability for the requested workload. Design has useful separation but incomplete ownership. Implementation has effective local guards and unsafe evidence handling. Operational readiness is unproven. Production readiness fails the correctness gates. Evidence confidence is high for source paths, moderate overall and low for deployed controls.

## 3. Production decision

NO-GO applies to the supplied combined path. R01–05, R10 and R12 require closure or demonstrable exclusion of the affected route. R06–09 and R11 also gate the stated scale. R13 gates that image recipe. A z/OS-only deployment excludes Hercules-specific failures but still needs independent native evidence qualification.

## 4. Responsibility boundaries

Reviewed the actual working tree, which is untracked relative to the parent repository. The older ARCHITECTURE_AUDIT.md is historical. H denotes hercules-agent/src/HerculesLparAgent.java, Z denotes zos-agent/src/ZosLparAgent.java and J denotes agent-common/Journal.java. Connector class names resolve under jclcli/src/main/java/com/example/jclcli. SQL paths are relative to jclcli.

Atlas owns eligibility, workflow dependencies, business retries, consumer application and cancellation policy. jclcli owns request validation, registry resolution, credentials, HTTP dispatch and Kafka disposition. Agents own native submission, monitoring and observation delivery. JES owns execution. Operators own identity policy, retention, recovery and release controls. No implemented cancel channel was established here. Timeout cannot imply cancellation. Scheduler leadership, business DB commits and Atlas offset handling are outside direct scope. Simulator and mock UI are test dependencies only.

## 5. Architecture and assumptions

```text
Atlas -> request topic -> jclcli -> SQL route + Vault -> mTLS POST
                            |                              |
                      error recovery                  local claim
                            |                              |
                           DLT                    reader or USS submit
                                                           |
                              HTTP 202 <- accepted file + monitor
                                                           |
Atlas <- observed topic <- Kafka ack <- pending file <- spool or TSO
```

The listener acknowledges after processMessage returns. MANUAL_IMMEDIATE and disabled auto-commit separate success from exceptions. Recovery is configured to commit recovered records after DLT publication. No transaction spans JES, disk and Kafka. Receipt means local acceptance and monitoring handoff. Native success still carries businessOutcome UNDETERMINED. No guarantee that an accounting transaction balanced follows from a return code.

## 6. Method and executed evidence

Traced happy paths and cuts before and after every external write. Inspected properties, init SQL, Dockerfile, launch settings, README contracts and test doubles. Built copies under /tmp with Java 21. No supplied source or baseline edits. Snapshot fingerprint from sorted sha256sum listings of jclcli/src, jclcli/db, agent-common and both agent src trees was 834c6f19a3f176500524b178cb1519944be9d7419c6780327c3203d4468be65e.

|Check|Observed result|Limit|
|---|---|---|
|Offline Maven verify with local resolver locks and db fixtures|5 passed, 0 skipped|Four direct listener tests use H2 and stub HTTP. Context test disables listener. Initial temporary copy omitted db fixtures, corrected before final run|
|Both build.sh scripts and smoke_agents.py|Both passed with temporary keys, fake Vault and native substitutes, local sockets|Checks certificate requirement, wrong SID, expiry, duplicates, conflict and restart against pending files. Kafka offline|
|HardcopyTest synthetic fixture|4 checks passed including maximum RC 8 and wrong name, number and offset|No live spool|
|Standalone H parser probe R01|SUCCEEDED with no authoritative record in supplied section|Method-level counterexample. Actual site output mix unknown|

No production access, load benchmark, live Kafka/PostgreSQL failover, real USS conversion, power cut, container build, dependency advisory assessment or regulatory attestation. Classification in the register governs related projections throughout. Scenarios are conditional unless reproduced. Missing evidence is an approval gap.

## 7. Weighted scorecard

Original weights retained because dispatch depends on every listed boundary. Scores are reviewer judgments. 25–40 indicates a basic safeguard with a major unresolved failure mode, 45–65 partial protections with substantial gaps. Low-confidence rows are provisional with a sensitivity range of ±20 points each. Varying those three together moves the total by ±3.2. No statistical confidence interval is implied.

|Dimension|Weight %|Score /100|Points|Strength, gap and blockers|Confidence and verification|
|---|---:|---:|---:|---|---|
|Architecture|8|65|5.20|Clear dispatch boundary, mutable owner R03|High, source review|
|Integrity|14|35|4.90|Version checks, unreliable outcome R01–02 R10|High, partial local tests|
|Scale|8|25|2.00|Bounded slots, saturation R07–08|High, source review|
|Timing|7|40|2.80|Expiry checks, blocking writes R09|Moderate, source review|
|Concurrency|12|40|4.80|Local lock, no cross-owner proof R03|High, source review|
|Resilience|12|40|4.80|Restart scan, unresolved claims R04 R06|High, partial local tests|
|Durability|9|40|3.60|File sync, metadata risk R05 R07|Moderate, source review|
|Messaging|6|50|3.00|Checked DLT sends, schema drift R11|High, source review|
|Security|8|50|4.00|mTLS, grants unverified R12|Low, deployment unverified|
|Operations|4|35|1.40|Health flags, closure unclear R04 R06|Low, deployment unverified|
|Deployment|3|40|1.20|Nonroot image, COPY failure R13|High, source review|
|DR|4|30|1.20|Local restart, restore unverified R03–05|Low, deployment unverified|
|Testing|3|50|1.50|Local passes, no live boundary R01–06|High, partial local tests|
|Sustainability|2|45|0.90|Shared journal, retention debt R07|Moderate, source review|
|Total|100||41.30|||

## 8. Strengths

One active-route join avoids two inconsistent reads within a dispatch. Composite target key and LPAR foreign key constrain lookup. Application and definition checks precede POST. Vault-backed HTTPS, deadline recheck after credential lookup, strict agent JSON parsing, single-directory locking and refusal to replay orphan claims reduce common failure modes. Z limits command output to 8 MiB and waits up to ten seconds for process exit. Persisting the serialized observation preserves eventId during ordinary redelivery.

## 9. Consolidated findings register

Likelihood refers to the stated trigger environment, especially sustained overload for R08. Confidence refers to evidence of the mechanism. Severity describes potential consequence. R12 is an evidence gate.

|ID|Problem|Component|Severity|Likelihood|Confidence|Priority|Root cause|Impact|Recommended fix|Status|
|---|---|---|---|---|---|---|---|---|---|---|
|R01|Untrusted result evidence|H and Z parsers|Critical|Unknown|Confirmed|P0|Text mistaken for proof|False workflow release|Require complete JES records|Open • Confirmed defect|
|R02|Wrong job can own a result|H spool|Critical|Medium|High|P0|No native receipt binding|Cross-attempt attribution|Bind input to JES ID|Open • Conditional risk|
|R03|Retry crosses ownership domains|Registry and J|Critical|Unknown|High|P0|Directory-local uniqueness|Duplicate native effects|Pin and fence ownership|Open • Conditional risk|
|R04|Unresolved claims lack closure|J, agents and DLT|Critical|Medium|Confirmed|P0|Native effect outside commit|Missed or repeated work|Own reconciliation|Open • Conditional risk|
|R05|Metadata durability unproven|J storage|Critical|Unknown|High|P0|Persistence boundary|Lost dedup state|Qualify durable commits|Open • Conditional risk|
|R06|One record stalls publication|J sender|High|Medium|Confirmed|P1|Batch-wide error handling|LPAR outage|Isolate poison records|Open • Confirmed defect|
|R07|History grows on live path|J filesystem|High|High|Confirmed|P1|No retention lifecycle|Disk and restart failure|Separate active state|Open • Architectural trade-off|
|R08|Busy treated as dispatch failure|Listener and agents|High|Very High|Confirmed|P1|No admission feedback|Valid jobs diverted|Schedule by capacity|Open • Confirmed defect|
|R09|Slow reader holds dispatch lock|H submission|High|Medium|High|P1|Blocking I/O under lock|Agent-wide stall|Bound reader writes|Open • Conditional risk|
|R10|Version does not pin content|H file and Z dataset|Critical|Unknown|High|P0|Mutable artifact mapping|Wrong program|Pin full artifact|Open • Conditional risk|
|R11|Observation contracts disagree|Z and Atlas|High|Unknown|Confirmed|P1|Divergent v1 definitions|Stuck workflows|Ratify sequence and UNKNOWN|Open • Confirmed defect|
|R12|Scope grants unverified|Kafka and agent trust|Critical|Unknown|Unverified|P0|External identity binding|Unauthorized work|Prove scoped grants|Open • Missing evidence|
|R13|Missing container inputs|jclcli Dockerfile|Medium|Very High|Confirmed|P2|Stale recipe|Release blocked|Align build context|Open • Confirmed defect|

## 10. Detailed findings

### Finding R01 — Untrusted result evidence

**H and Z parsers · Critical · likelihood Unknown · confidence Confirmed · P0**  
Confirmed defect • Text mistaken for proof • False workflow release

**Location and evidence**  
H 321–351,402–425. Calling parseOutcome("APPLICATION REPORT COND CODE 0000\n","JOB00001",0) returned SUCCEEDED. Z 310–346 likewise scans full OUTPUT for CC and RC.

**Trigger, mechanism and impact**  
A matching banner or OUTPUT status accompanies partial evidence. Incidental low codes bypass missing-evidence handling and H hardcopy fallback. High incidental codes can also cause false failure.

**Existing protection, detection and recovery**  
Maximum code and selected abend checks help recognized formats only. Compare to JES accounting before release. Freeze dependent jobs on mismatch and reconcile postings manually.

**Correction and trade-off**  
Allowlist authoritative records and required step coverage. Treat conflicts as UNKNOWN. Native API integration costs more but reduces format drift.

**Verification and residual risk**  
Run mixed, skipped, incidental, truncated and abnormal fixtures against native truth. Zero false successes. Site changes need recertification.

**Effort and dependencies** — Large, native formats and Atlas policy

### Finding R02 — Wrong job can own a result

**H spool · Critical · likelihood Medium · confidence High · P0**  
Conditional risk • No native receipt binding • Cross-attempt attribution

**Location and evidence**  
H 242–293,321–351,440–495. Socket flush precedes acceptance. Published tracking ID comes from Journal.id. Banner matching uses job name.

**Trigger, mechanism and impact**  
A times out but continues. B with same name starts before A prints. A ends after B’s offset and B takes A’s result. A dropped deck can still get SUBMITTED.

**Existing protection, detection and recovery**  
One slot and section splitting help only locally. Check spool generation, reader and JES logs. Hold both attempts on mismatch. Names cannot reconstruct ownership.

**Correction and trade-off**  
Carry a native receipt and unique matched token through completion. Until then dedicate the reader, bar unresolved name reuse and label writes as transport only.

**Verification and residual risk**  
Delay A across restart, rotate printer at equal size and interleave jobs. Zero cross-links. ID reuse still requires generation context.

**Effort and dependencies** — Architectural Redesign, reader and R01

### Finding R03 — Retry crosses ownership domains

**Registry and J · Critical · likelihood Unknown · confidence High · P0**  
Conditional risk • Directory-local uniqueness • Duplicate native effects

**Location and evidence**  
TargetConfigurationRepository.findActive, db/init/01_schema.sql and J 27–32,57–84. Each delivery resolves current rows. Unique route keys permit updates.

**Trigger, mechanism and impact**  
A accepts, response disappears, route changes or standby starts empty. B can submit the same attempt before expiry. Distinct event IDs can survive deduplication.

**Existing protection, detection and recovery**  
Exact payload comparison and locking help on one directory. Compare all destinations per attempt and fence both if histories diverge. Reconcile business effects separately.

**Correction and trade-off**  
Persist immutable route revision and unique intent reservation. Fence old writers at execution before takeover. Pinned manual failover sacrifices availability for simplicity.

**Verification and residual risk**  
Rebalance after response loss, change URL and restore stale disk. At most one native submit or explicit hold. Reservation cannot settle native uncertainty.

**Effort and dependencies** — Architectural Redesign, dispatch owner and R04

### Finding R04 — Unresolved claims lack closure

**J, agents and DLT · Critical · likelihood Medium · confidence Confirmed · P0**  
Conditional risk • Native effect outside commit • Missed or repeated work

**Location and evidence**  
J 75–94,107–113, H 240–255, Z 228–252. Claim precedes final deadline check and submit. Only accepted files resume.

**Trigger, mechanism and impact**  
Crashes immediately before and after JES intake leave indistinguishable claims. Even final expiry can strand one. Retry sees 409 or expires into DLT without assured Atlas outcome.

**Existing protection, detection and recovery**  
Refusing replay protects against duplicates. README calls for manual checks. Scan claim minus accepted and join DLT to JES. Block replacement attempts for the business action.

**Correction and trade-off**  
Persist definitive aborts, queue uncertain cases with searchable token and require dual approval for unresolved replay. Manual review needs measured staffing.

**Verification and residual risk**  
Kill at every boundary. Every input must have an accepted receipt, definitive rejection or owned hold within SLO. Native history may expire.

**Effort and dependencies** — Large, operations and R03

### Finding R05 — Metadata durability unproven

**J storage · Critical · likelihood Unknown · confidence High · P0**  
Conditional risk • Persistence boundary • Lost dedup state

**Location and evidence**  
J 62–70,96–125 syncs temporary file then renames without parent sync. Sent transition also renames.

**Trigger, mechanism and impact**  
Power loss on susceptible storage may erase a claim after execution or acceptance after 202. Regeneration can create a new observation UUID.

**Existing protection, detection and recovery**  
Atomic visibility helps readers. After unclean boot compare against independent receipts before admission. Missing files may otherwise be silent.

**Correction and trade-off**  
Force directory metadata at critical transitions on qualified platforms or use transactional storage with durable outbox at higher operating cost.

**Verification and residual risk**  
Power-cut representative volumes at each transition. Zero forgotten acknowledged attempts. Regional loss still needs recovery.

**Effort and dependencies** — Large, storage and R03–04

### Finding R06 — One record stalls publication

**J sender · High · likelihood Medium · confidence Confirmed · P1**  
Confirmed defect • Batch-wide error handling • LPAR outage

**Location and evidence**  
J 114–128 catches outside the directory loop and waits on every send. degraded gates H 222 and Z 221.

**Trigger, mechanism and impact**  
Bad pending JSON or permanent send error aborts each pass. Later files can starve under stable enumeration. Broker stalls delay health changes.

**Existing protection, detection and recovery**  
Pending files survive and sequence 2 waits for pending 1. Inspect stderr and oldest pending. Restore verified originals with same IDs.

**Correction and trade-off**  
Quarantine permanent errors durably with per-attempt barriers. Back off shared outages with jitter. Global pause is safer for suspected widespread corruption.

**Verification and residual risk**  
Place bad files before healthy ones and restore brokers under load. Healthy keys progress without bypassing predecessors. Shared outages remain.

**Effort and dependencies** — Medium, J and R11

### Finding R07 — History grows on live path

**J filesystem · High · likelihood High · confidence Confirmed · P1**  
Architectural trade-off • No retention lifecycle • Disk and restart failure

**Location and evidence**  
J 62–73,107–128 retains claim, accepted and sent files. Startup reads every accepted file and sender enumerates the directory repeatedly.

**Trigger, mechanism and impact**  
Growth consumes inodes. One unreadable accepted file can abort startup. Failed writes set sticky storageFailure and monitor persistence can fail after submit.

**Existing protection, detection and recovery**  
Health reacts after failure. Forecast bytes and inodes, monitor scan time and missing outcomes. Pause before reserve depletion and restart on validated state.

**Correction and trade-off**  
Index active work, archive verified history and retain tombstones beyond replay horizon. Time buckets reduce cost but complicate lookup.

**Verification and residual risk**  
Soak to retention volume, corrupt one accepted file and exhaust disk. Meet RTO without forgotten keys. Archive confidentiality remains.

**Effort and dependencies** — Large, retention owner and R05

### Finding R08 — Busy treated as dispatch failure

**Listener and agents · High · likelihood Very High · confidence Confirmed · P1**  
Confirmed defect • No admission feedback • Valid jobs diverted

**Location and evidence**  
KafkaConfiguration, AgentClient.submitJob, H 72,211–255 and Z 66,210–252. All non-202 become IOException. Fixed backoff permits three retries for ordinary retryable errors.

**Trigger, mechanism and impact**  
Long H job or eight occupied Z monitors cause fast 503s. Retries exhaust before a slot opens and block unrelated partition traffic.

**Existing protection, detection and recovery**  
Slots bound monitoring. DLT preserves cases if published. Join 503 counts, lag, slack and DLT. Reconcile earlier sends before replay.

**Correction and trade-off**  
Separate busy, invalid, conflict and ambiguous outcomes. Use route credits or bounded deferred delivery with original deadline and jitter. Partition pause hurts mixed routes.

**Verification and residual risk**  
Run hot and healthy routes during DB degradation. No starvation or silent expiry. Excess demand still needs explicit refusal.

**Effort and dependencies** — Large, Atlas intake and R04

### Finding R09 — Slow reader holds dispatch lock

**H submission · High · likelihood Medium · confidence High · P1**  
Conditional risk • Blocking I/O under lock • Agent-wide stall

**Location and evidence**  
H 211–293 reads all JCL and holds synchronized dispatch through socket writes. Five seconds bounds connect only.

**Trigger, mechanism and impact**  
Reader stops draining a large deck. Buffers fill, connector times out and repeats. Other calls wait on same monitor.

**Existing protection, detection and recovery**  
Card width and HTTP limits do not bound file bytes. Inspect blocked threads and claim age. Fence reader and check partial input before restart.

**Correction and trade-off**  
Limit deck size and use cancellable writes under a bounded single owner. Watchdog close is simpler but leaves ambiguity.

**Verification and residual risk**  
Stall a test reader and exceed size limit. Bound worker release and prevent second writes. Partial intake remains possible.

**Effort and dependencies** — Medium, H and R04

### Finding R10 — Version does not pin content

**H file and Z dataset · Critical · likelihood Unknown · confidence High · P0**  
Conditional risk • Mutable artifact mapping • Wrong program

**Location and evidence**  
H 600–629 maps different DSNs sharing a member to one filename. Z 225–244,427–441 reads first job name then submits dataset by name.

**Trigger, mechanism and impact**  
Libraries share a member, content changes between reads or a Z deck has multiple jobs. A valid version can describe different work.

**Existing protection, detection and recovery**  
Configured DSNs, H card checks and no parameter expansion help. Compare approved manifests with submitted decks. Suspend route and enumerate affected JES jobs.

**Correction and trade-off**  
Bind full DSN, tenant, version, RC policy and immutable single-job snapshot. Read-only versioned libraries simplify enforcement.

**Verification and residual risk**  
Test aliasing, replacement and multi-job input. Reject drift before submit. Referenced procedures still need controls.

**Effort and dependencies** — Large, registry and R03

### Finding R11 — Observation contracts disagree

**Z and Atlas · High · likelihood Unknown · confidence Confirmed · P1**  
Confirmed defect • Divergent v1 definitions • Stuck workflows

**Location and evidence**  
jclcli/README.md 78–83 promises Z submission then terminal including TIMED_OUT. Root README and Z 268–307,350–406 show only sequence 2 and MONITORING_UNKNOWN on timeout.

**Trigger, mechanism and impact**  
Strict consumer waits for 1 or rejects UNKNOWN. Restart past timeout skips polling. J treats an existing sequence 2 as finished even if JES later completes.

**Existing protection, detection and recovery**  
Queued bytes survive redelivery. Compare sent IDs to applied state. Hold dependencies until audited resolution.

**Correction and trade-off**  
Version schemas and allow sparse sequences or emit both. Define later resolution separately. Dual-read during rollout.

**Verification and residual risk**  
Mix versions, reverse and duplicate events, resolve late completion. One monotonic decision and no release on UNKNOWN. Legacy migration remains.

**Effort and dependencies** — Medium, Atlas and R04

### Finding R12 — Scope grants unverified

**Kafka and agent trust · Critical · likelihood Unknown · confidence Unverified · P0**  
Missing evidence • External identity binding • Unauthorized work

**Location and evidence**  
JobDispatchService checks supplied fields against registry. J 40–54 checks routing. TLS requires client certificates. Deployed principal-to-tenant policy unavailable.

**Trigger, mechanism and impact**  
Overbroad shared identities could exceed entitlements with otherwise valid requests. Local start-all.sh uses plaintext Kafka and defaults to atlas despite atlas_ro in SQL.

**Existing protection, detection and recovery**  
mTLS and active routes help. Local defaults do not establish production exposure. Correlate principals and JES accounting, revoke questionable grants and hold affected work.

**Correction and trade-off**  
Prove producer isolation, agent client restrictions, dataset grants, restricted DLT readers and read-only DB access. Dedicated identities cost more to rotate.

**Verification and residual risk**  
Review grant exports and controlled denials plus rotation evidence. Zero out-of-scope actions. Authorized insider misuse remains.

**Effort and dependencies** — Large, IAM and audit owners

### Finding R13 — Missing container inputs

**jclcli Dockerfile · Medium · likelihood Very High · confidence Confirmed · P2**  
Confirmed defect • Stale recipe • Release blocked

**Location and evidence**  
Lines 4–9 copy contracts and examples. Neither exists in jclcli. Recipe skips tests.

**Trigger, mechanism and impact**  
Clean jclcli context lacks COPY sources before packaging. Local jars can obscure divergence.

**Existing protection, detection and recovery**  
CI failure visible. Use previous verified image only after compatibility review.

**Correction and trade-off**  
Remove stale copies or package inputs. Verify with db fixtures in CI and promote tested artifact. Runtime-only image avoids rebuilding.

**Verification and residual risk**  
Clean build, digest check, configured health port and rollback must pass. Base image provenance remains separate.

**Effort and dependencies** — Small, release engineering

Storage qualification for R05 follows the [Linux fsync manual](https://man7.org/linux/man-pages/man2/fsync.2.html). Syncing file contents alone does not guarantee the containing directory entry survives a crash. Actual filesystem, controller and z/OS behavior require platform-specific tests.

## 11. Root cause mapping

|Fundamental root cause|Related findings|Affected components|Consequences|Foundational fix|
|---|---|---|---|---|
|Identity lost between approved and observed work|R01 R02 R10|Registry, JES, agents|Different work appears valid|Bind content, native token and final evidence|
|Ownership and effect persistence differ|R03 R04 R05|Router, agent and storage|Replay dilemma|Fenced durable owner and reconciliation|
|Shared blocking paths|R06 R07 R08 R09|Agent and intake|Localized delay becomes outage|Bound demand, isolate failures and index active state|
|Unverified release contracts|R11 R12 R13|Atlas, IAM, CI|Incompatible or overprivileged deployment|Versioned policy and executable release checks|

## 12. Systemic risks

The highest loss pathway combines R04, R03 and R01. A lost receipt leads to an alternate submission, then a credible-looking result releases dependents while the first job still runs. A clean DLT or zero lag cannot disprove this. Reconcile independent native counts to unique approved business actions including replacement attempt IDs. Count conflicting outcomes even when an earlier success has already been applied.

A second pathway connects R06 to R08 and R07. Broker delay stops observation progress, health gates intake, attempts reach DLT, and recovery traffic competes with ordinary work. A full disk then prevents evidence capture. Preserve storage and reconciliation capacity before reopening intake.

## 13. Concurrency and distributed correctness

Synchronized dispatch serializes submissions per process. The active counter covers monitor lifetime, which may end before native lifetime. File locking protects a cooperating writer on the same supported filesystem. It provides no cross-region epoch or revocation of in-flight native commands. A consumer rebalance changes Kafka ownership without cancelling HTTP. No JVM deadlock was demonstrated. R09 is a starvation path.

Crash after broker ack but before sent rename can replay identical bytes. Crash after DLT publication before offset commit can duplicate recovery cases. Use origin cluster, topic, partition and offset for delivery lineage plus tenant and attempt for semantic reconciliation. Observations use tenant and jobRunId as Kafka key. Require Atlas to atomically record deduplication and state transition before committing its offset. Reject conflicting equal sequences, ignore older ones and audit late evidence. Atlas implementation unverified.

## 14. Capacity and cost model

All figures below are hypothetical bounds. Let C be assigned listener threads capped by partitions, S mean blocked seconds per record including retries, D serialized dispatch seconds, A monitor slots, W mean seconds occupying a slot, K events per attempt and L mean seconds per synchronous broker acknowledgement. Intake is bounded by C/S. Each agent is bounded by the minimum of 1/D, A/W and 1/(K×L), before scan cost, host capacity or business quotas. A hot route cannot borrow idle slots elsewhere.

|Regime|Illustrative inputs|Consequence|
|---|---|---|
|Steady|1 million/day, W 10 s|11.57/s average needs about 116 occupied slots. H offers 1 and Z 8 per process. Ideal ceilings 0.1/s and 0.8/s respectively|
|Burst|100,000 arrivals in 1 ms|Equivalent to 100 million/s during that interval. At 0.8/s one Z path takes at least 125,000 s or 34.7 h with no new work and perfect queuing. Current busy handling may divert work much earlier|
|Degraded|Four retryable failed HTTP calls consuming 15 s each|About 63 s including fixed delays before DLT, excluding SQL, Vault and recovery. Up to four joins and sends per delivery in this example. Rebalances and recovery failures can add more|
|Recovery|1 million queued, sustainable 200/s, new 150/s|Drain time B/(μ−λ) = 20,000 s or 5 h 33 min. No finite drain when λ ≥ μ|
|Retention|1 million accepted/day for 30 days|About 90 million Z or 120 million H files across fleet at three or four per completed attempt. At illustrative 4 KiB allocated each, roughly 343 or 458 GiB before metadata, backups and logs|

100,000 simultaneously monitored jobs would require at least 12,500 eight-slot equivalents. This is arithmetic, not a safe replication plan. Independent journals can break ownership. At 70% target utilization provision measured capacity ≥ demand/0.7 per hot route. Partitions must cover required parallel consumers and measured bytes/s per partition. Measure skew before assigning counts.

One successful route read per delivery implies SQL reads/s approximately arrival rate times mean attempts. Required busy DB connections approximate reads/s × mean query seconds. Verify query plans, pool waits, cancellation and replica freshness. No per-job SQL write here. Check whether the additional active index improves measured plans enough to justify update cost. Network bytes/s approximately arrival rate × (request bytes × delivery attempts + POST bytes × sends + K × observation bytes), plus DLT, TLS and replication. CPU cores approximate arrivals/s × measured CPU seconds per job divided by target utilization. Heap sizing needs baseline, concurrent JSON copies, file buffers, TLS and GC headroom. Eight simultaneous Z drains alone can hold 64 MiB of raw output before copies. Profile JFR, native RSS, child processes, socket counts and GC pauses. Measure cache growth under LPAR and credential-reference churn. AgentClient refreshes on use after five minutes and retains distinct keys. Actual sustainable throughput, costs and quotas remain unknown.

## 15. Timing precision

|Quantity|What can be established|
|---|---|
|Resolution|Instant carries fractional seconds. Epoch-millisecond subtraction discards finer differences|
|Accuracy|Host offsets to a common reference unknown. Opposite clock errors can compound across hosts|
|Measurement precision|H and Z duration includes submission and polling. Wall-clock jumps can inflate or shorten duration, with negative values clamped|
|Scheduling precision|Eligibility belongs to Atlas. No scheduling bound inferred here|
|Dispatch|Measure eligibility to poll, SQL, Vault, HTTP, reservation, native intake and receipt separately|
|Execution start|startedAt precedes native submission. Require JES start evidence. H sequence 1 even supplies start as observed time|
|Observation|H defaults to 500 ms polling and 60 s timeout, Z 1 s and 300 s. J waits one second after each sender pass. Commands, scan and GC add delay|

Expiry checks constrain initiation. Writes and JES queues can cross the deadline. Wall time drives monitor expiry even across reboot. Specify latest permitted action, synchronized clock error budget and fail-closed skew threshold. Use monotonic elapsed time locally and persisted wall deadlines for restart. Submillisecond deterministic starts cannot be promised by this path. Even precision clocks and isolated hosts cannot bound a remote JES queue without reservation and a native scheduling contract.

Measure end-to-end p95, p99, p99.9 and p99.99 from scheduled arrivals including rejected and late outcomes as separate counts. Use open-loop generators, correlated traces and independent clock offsets. A million samples gives only about 100 observations beyond p99.99. Repeat across peaks, cold credentials and recovery. Do not add stage percentiles to infer end-to-end tails.

## 16. Resilience and containment

Distinguish liveness from readiness. Restarting on Kafka delay adds full scans without fixing publication. Alert on oldest claim without acceptance, accepted without observation, pending age, disk reserve, DLT arrival, offset lag, repeated 409/503, expiry slack and native count mismatch. Page immediately on conflicting success or duplicate native IDs per intent. Assign response deadlines before launch. Log messages saying Publishing precede enqueue and cannot prove delivery.

On outage pause new admissions, preserve evidence and continue safe monitoring. Restore identity, clocks, authoritative routes and journal integrity before enabling writes. Fence prior site, reconcile JES and Atlas, replay verified pending bytes at a controlled rate, then ramp new arrivals against free capacity. Never initialize a fresh directory as proof of no earlier work.

## 17. Security and compliance

R12 is unresolved. Validate principal-to-topic, topic-to-tenant, certificate-to-agent, registry-to-dataset and native user permissions as one chain. Require authenticated encrypted broker and DB connections, Vault access logs, restricted trust anchors, rotation overlap and revocation tests. VaultCertificateClient uses five-second connect and ten-second request limits and can fetch separate trust material. Agent certificate refresh requires restart per README. Rehearse staggered renewal under load.

Claims and acceptances include parameters. DLT can retain original payloads. Protect logs, disk, backups and topic readers with minimization, encryption, audited retention and independent approval for route edits and replay. Store immutable evidence of approver, actor, intent revision, timestamps, outcome and reconciliation. Verify signed image provenance, SBOM, dependency review and cached agent build inputs. No production grants, jurisdiction, retention schedule or control mapping supplied. No compliance conclusion.

## 18. Adversarial scenario matrix

Each row extends the linked finding’s protections and residual risks. Scope denotes potential blast radius. Recovery actions are proposed unless explicitly described as automatic.

|Trigger and precondition|Sequence and protection limit|Impact and scope|Detection and recovery|Residual|
|---|---|---|---|---|
|Burst and hot partition R08|Busy slots → fixed retries → DLT despite valid intent|Partition deadlines missed|Track slack and 503, pause hot route and drain by deadline|Expired work needs owner|
|Rebalance after JES intake R03–04|Lost HTTP → new consumer → same disk refuses or new disk submits|Duplicate workflow effects|Cross-check reservations and JES, fence both sites|External compensation|
|Power cut after 202 R05|Metadata rollback → committed input lacks monitor|Silent missing result on volume|Compare independent receipts, restore and reconcile|Native evidence expiry|
|Late same-name print R01–02|Timeout frees slot → delayed success matched by name|Wrong workflow release|Correlate native token, stop dependents|Already executed consequences|
|DB failover plus rollout R03 R10|Retry observes another active route or mutable deck|Route-wide incorrect work|Diff approved revisions, pause and pin|Historical bytes may be absent|
|Broker outage and poison file R06–08|Synchronous wait → degraded → repeated scan failure|Agent unavailable and backlog|Inspect oldest item, isolate poison and throttle replay|Disk pressure|
|Disk full during monitor R05 R07|Pending write fails → sticky unhealthy → restart after timeout|Agent loses timely evidence|Restore capacity, verify accepted set and inspect JES|UNKNOWN may persist|
|Credential expiry during rollout R08 R12|Cold Vault requests coincide with stale agent certificates|Fleet rejects intake|Trace TLS errors and versions, rotate in stages|Deadline loss|
|Clock jump during slow write R04 R09|Earlier check passes → late native intake → premature monitor expiry|Attempt ambiguity|Compare clock offsets and JES times, hold replay|Actual start uncertain|
|Kafka ack then crash R06 R11|Pending survives → identical redelivery|Repeated downstream transition if inbox absent|Check applied IDs and replay ledger|Regenerated IDs need semantic check|
|Restart during partition and stale DR restore R03–05|Old writer lives while standby lacks recent claims|Regional duplicate processing|Prove isolation and reconcile before takeover|Longer RTO|
|Strict consumer during mixed rollout R11 R13|Sparse sequence rejected despite broker ack|Tenant workflows hang|Compare applied and sent, roll back compatible reader|Repair rejected history|

## 19. Risk prioritization

|Priority|Findings|Decision basis|
|---|---|---|
|P0|R01–05 R10 R12|Potential irreversible effects or unproven authorization. Unknown likelihood cannot justify release|
|P1|R06–09 R11|Grade against overload, recovery and compatibility gates before scale|
|P2|R13|Build determinism. Blocking if image path selected|

## 20. Architecture recommendations

Keep SQL lookup and native adapters. Put immutable intent ownership in Atlas if it already provides durable reservations and execution fencing. Otherwise implement a minimal dispatch ledger. Avoid holding SQL transactions across native calls. Reserve before send, persist receipt separately and never infer failure from transport timeout. A Kafka transaction alone cannot settle JES state.

## 21. Proposed state and evidence flow

```text
authorized immutable intent -> reserved owner -> submission started
                                 |                     |
                          definitive abort        receipt known -> monitoring
                                                       |               |
                              uncertain <--------------+        verified evidence
                                  |                                    |
                         native reconciliation                  durable outbox
                                  |                                    |
                         approved resolution -> Atlas inbox + state transition
```

Any ambiguous boundary enters hold. A later resolution must reference the original attempt and superseded observation. Reject stale owner epochs before the side effect. Where JES cannot enforce fencing, require proven physical exclusion and manual takeover. Backfill all unresolved claims before migration and dual-read legacy observations before switching writers.

## 22. Remediation roadmap

Each row incorporates the linked finding’s effort, dependencies, validation and residual risk. Phases order work. All applicable gates precede production.

|Phase|IDs and priority|Owners and required work|Prerequisite and effort|Benefit and exit evidence|
|---|---|---|---|---|
|0 Production blockers|R01–05 R10 R12 P0|Ops, Atlas and native teams isolate routes, stop automatic replay, inventory claims and prove grants|Immediate, medium containment|No unowned ambiguous cases or unapproved release in tabletop and inventory|
|1 Foundations|R03–05 R10 P0|Registry and agent owners pin content, durable ownership, reconciliation and storage barriers|Phase 0, redesign|Power cut and takeover tests show no duplicate or forgotten attempt|
|1 Foundations|R01–02 R11 P0/P1|JES and Atlas bind evidence and version transitions|Identity contract, large|Native corpus and mixed-version tests show zero false release|
|2 Reliability and scale|R06–09 P1|Agent and intake owners isolate pending records, bound writes, index state and meter demand|Stable journal format, large|Spike, soak and poison tests meet approved drain and latency targets|
|3 Operations|R04–07 R12 R13 P0–P2|SRE, IAM and CI rehearse restoration, rotation, alarms and verified images|Phases 1–2, large|Clean build, denied cross-scope calls and timed regional recovery witnessed|
|4 Optimization|R06–09 P1 follow-up|Performance team tune scans, batching, caching and partitions|Measured baseline, medium|Lower CPU and storage per completed job with no tail or invariant regression|

## 23. Verification strategy

1. Generate state histories including duplicate, reordered, cancelled upstream, timed out and replaced attempts. Assert immutable intent, no second native action for an unresolved intent, no terminal regression and no release on insufficient evidence. Preserve random seeds and failing traces.
2. Run real PostgreSQL, Kafka with multiple brokers, Vault and two connector instances. Verify DLT send denial, offset commit failure, group rebalances, DB failover, route deactivation and schema migration. Compare offsets to an independent input ledger.
3. On nonfinancial Hercules and real test LPARs validate USS encoding, JES ID reuse, STDOUT and error combinations, large OUTPUT, held jobs and delayed spool. Use independent native accounting as oracle. Execute every finding-specific negative test.
4. Load with realistic route skew, staggered and simultaneous arrivals, 100,000-event bursts, million-event recovery and ongoing baseline. Measure generated versus actually offered rate. Run at least a proposed 72-hour soak plus pre-aged retention volumes. Include JVM pauses, CPU limits, slow storage, full inodes and certificate renewal. Stop on any duplicate or false release.
5. Restore a backup into an isolated region during broker degradation. Demonstrate writer exclusion, reconciliation of every in-flight operation and measured RPO/RTO. Repeat rolling upgrade and rollback with old journal files and new consumers. Archive versions, traces, histograms and signed decisions.

## 24. Production gates

|Gate|Required evidence|
|---|---|
|Integrity|Zero incorrect releases, duplicate native actions and unaccounted requests across fault suite. Every uncertain case owned and time bounded|
|Durability|No acknowledged intent forgotten in tested failures. Signed RPO and RTO, verified backups and regional rehearsal|
|Capacity|Approved rate, skew, deadlines, p95 through p99.99, queue limits and recovery budget met under peak and degraded profiles. Positive drain margin|
|Security|IAM and data-owner signoff on least privilege, encryption, secrets, artifact provenance, audit retention and revocation|
|Operations|On-call drills prove detection before business cutoffs. DLT, UNKNOWN, late evidence, rollback and route-change procedures exercised|
|Compatibility|Both directions of contract migration verified with actual Atlas. Reproducible artifacts and tested DB migrations. Flyway disabled and init SQL alone cannot upgrade existing volumes|

## 25. Missing information and unverified assumptions

Obtain Atlas schema and transition rules, attempt uniqueness horizon, cancellation and compensation policy, exact JES output and native token support, immutable deck controls, production topology and quotas, Kafka partitions, replication, minimum ISR, retention and offset reset policy, DB HA and grants, storage guarantees, backup manifests, clock error measurements, capacity traces, on-call staffing and jurisdiction-specific control requirements. Local single-broker launch settings do not answer these questions. No reliable SLA, financial loss estimate or safe production throughput can be assigned.

## 26. Residual risks

Even a durable reservation cannot prove a native outcome when both receipt and independent evidence disappear. Safe containment then requires withholding further action, possibly missing a business cutoff. Define who can accept delay or authorize compensation. Correct native completion can still conceal business errors. Reconcile against independent financial balances.

## 27. Final technical assessment

**NO-GO.** Local tests support continued isolated qualification. The next decision requires independent evidence that the approved job ran at most once, the reported result belongs to it, and every unresolved action survives recovery without triggering blind replay. Reassess after the gates above, scoped to measured routes and operating limits.
