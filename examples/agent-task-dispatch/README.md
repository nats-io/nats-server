# Agent task dispatch reference

External agent supervisors and tool workers can use an existing JetStream stream rather than treating a volatile request/reply exchange as a durable task queue. This package demonstrates a bounded publish and fetch/ack protocol, without changes to server semantics or new dependencies.

Provision a dedicated stream for agent.tasks.* with WorkQueuePolicy, explicit acknowledgements, a bounded duplicate window, retention/storage limits, a durable pull consumer with a filter appropriate to its authorized tenants, and a finite MaxDeliver. Give producer and consumer credentials only the permissions they require. The test provisions a disposable in-memory example; use appropriate replicas and file storage in real deployments.

Publish uses Nats-Msg-Id derived from a validated tenant and task identifier. The identifier and immutable payload must be reused on retry. ConsumeOne retrieves one task and confirms its acknowledgment only after the handler succeeds. It propagates errors instead of acknowledging failed or invalid tasks. Set a context deadline at the call site. Monitor max-delivery advisories and implement an explicit poison-task recovery policy.

This is at-least-once delivery, not exactly-once execution. Deduplication expires, different content using the same identifier is outside the contract, and a crash after an external effect but before acknowledgment can cause a repeat. A durable result ledger and downstream idempotency/fencing are mandatory for side-effecting tools. Subject names are not an access-control mechanism. The sample does not implement tenant authentication or a tool runner. Do not send secrets in task payloads.

Run `go test ./server -run '^TestJetStreamAgentTaskDispatch' -count=1` and optionally `go test -race ./server -run '^TestJetStreamAgentTaskDispatch' -count=1` with the repository's required toolchain. The integration test exercises deduplication and redelivery before successful acknowledgment. Upstream review requires contributor sign-off, prior discussion as applicable and human review of the code.
