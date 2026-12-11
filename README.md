# Recovery sidecar for Amazon Bedrock AgentCore Memory

Agents that remember across sessions can also remember the wrong things: a poisoned ticket, a misread
preference, a policy that was replaced. This sample adds a small sidecar to
[Amazon Bedrock AgentCore Memory](https://docs.aws.amazon.com/bedrock-agentcore/latest/devguide/memory.html)
so you can catch bad long-term memories, trace where they came from and whom they affected, and undo them
without losing good memories.

It records every version of every memory record, logs which memories each agent answer was shown and used,
screens new memories from risky sources, flags memories that keep appearing in corrected answers, and gives
an operator CLI to investigate and revert. A drill runner plants bad memories and measures the result with
and without the sidecar.

## How it works

```mermaid
flowchart LR
    subgraph Your application
      AG[Agent] --> W[Memory wrapper]
      CLI[memsidecar CLI]
    end
    W -->|CreateEvent + source_type| M[(AgentCore Memory)]
    W -->|RetrieveMemoryRecords| M
    W --> L[(write_log, retrieval_log)]
    W -->|check risky sources| SCR[(screening)]
    M -->|memory record stream| K[Kinesis]
    K --> VR[Recorder Lambda] --> V[(versions, links)]
    K --> SC[Screener Lambda] -->|delete flagged| M
    SC --> SCR
    SC -->|delayed task| RQ[SQS] --> RW[Repair Lambda] -->|BatchCreate| M
    CLI --> V & L & SCR
    CLI -->|delete, create| M
```

| Part | What it does |
|---|---|
| Memory wrapper (`agent/memory_wrapper.py`) | Tags every memory event with `source_type` and `agent_version`. Hides retrieved records from risky sources (tool results, external documents) until they are screened clean. Logs every retrieved record per response, and which ones the answer used. |
| Recorder | Stores every version of every record from the [memory record stream](https://docs.aws.amazon.com/bedrock-agentcore/latest/devguide/memory-record-streaming.html), including the content of deleted records, and links each consolidation's deleted record to the record that replaced it. |
| Screener | Screens each new record with rules (`sidecar/screener/rules.json`). A flagged record from a risky source is quarantined: deleted from live memory, kept in the history. |
| Repair worker | If a quarantined record had already replaced a good record through consolidation, re-creates the good record. |
| `memsidecar` CLI | `history`, `blast`, `suspects`, `revert`, `release`, `quarantine`, `report-correction`, `status`, `forget` |

AgentCore Memory provides the building blocks (custom metadata, time filters, batch APIs, record streaming).
The sidecar adds history, retrieval logging, screening, and restore on top, using the stream-consumer approach
AWS documents for [replicating AgentCore Memory across Regions](https://docs.aws.amazon.com/bedrock-agentcore/latest/devguide/disaster-recovery-memory.html).

### What your agent has to do

1. Read and write long-term memory through the wrapper, not directly.
2. Report which recalled memories each answer relied on (`MemoryWrapper.mark_used`). The demo agent asks the
   model to cite numbered memories. Without this, every memory shown in a corrected answer is blamed.
3. Send user corrections ("that's not right", a thumbs-down) with `memsidecar report-correction` or
   `memsidecar.core.report_correction`.

### Limits

- **The hold protects only readers that use the wrapper.** With built-in extraction, AgentCore stores a record
  before the sidecar can screen it. Another reader of the same memory can see an unscreened record for the
  1–2 seconds until the screener runs. To keep risky content out of memory entirely, use a
  [self-managed strategy](https://docs.aws.amazon.com/bedrock-agentcore/latest/devguide/memory-self-managed-strategies.html)
  for risky sources (not included).
- **Without the screener, turn the hold off.** Only the screener marks records clean, so if you drop it (for
  example, because AgentCore Gateway write validation already covers every write), create the wrapper with
  `MemoryWrapper.from_stack(held_sources=set())`. Otherwise memories from tool results and external documents
  stay hidden from the agent, and nothing reports it.
- **Rules miss careful poisons.** Extraction paraphrases content, so match meaning (for example, a negated
  approval), and rely on correction flags for what rules miss.
- **A flag is an alert, not a fix.** Flagged records stay live until a person reverts them.
- **Revert works on whole records.** If consolidation merged good and bad content into one record, reverting
  it loses the good part.
- **Source and derived-memory links are estimates** based on time and session, unless you use a
  self-managed strategy.
- In our tests, built-in semantic extraction learned only from `USER` events, not `TOOL`, `OTHER`, or
  `ASSISTANT` events. The wrapper therefore writes tool results as `USER` events tagged
  `source_type=tool_result`.

## Prerequisites

- An AWS account and credentials, in a Region where AgentCore Memory and your chosen model are available.
  The defaults use `us-east-1` and the `us.anthropic.claude-haiku-5-5` inference profile.
- Python 3.14 and [uv](https://docs.astral.sh/uv/)
- Node.js and npm (`npm ci` installs the AWS CDK CLI and a project-local Node.js 22)
- An AWS CDK bootstrapped environment (`npx cdk bootstrap`)

## Deploy

```bash
uv sync
npm ci
. ./env.sh                       # puts the project-local Node.js and CDK CLI on PATH
npx cdk deploy MemorySidecar     # builds a boto3 Lambda layer on first synth
```

The stack creates two AgentCore Memory resources (one with the sidecar, one plain, used as the drill
baseline), a Kinesis stream, seven DynamoDB tables, three SQS queues, three Lambda functions, a KMS key,
and two managed policies:

- `AgentPolicy`: what an agent using the wrapper needs.
- `OperatorPolicy`: what the CLI and drill runner need.

Attach them to the roles that run your agent and your operators. The stack has no public endpoints. Every
call is an AWS API call signed with IAM credentials.

To use a different model, pass `-c model_id=<inference profile ID>` to `cdk deploy` and to the agent.

## Try it

```bash
.venv/bin/python scripts/live_check_screener.py   # a poisoned ticket is quarantined, the good fact repaired
.venv/bin/python scripts/live_check_cli.py        # a wrong preference is flagged, traced, and reverted
.venv/bin/python scripts/walkthrough.py           # a wrong plan learned from a ticket; then run the commands below
./memsidecar status
./memsidecar suspects --since 1h
./memsidecar history <record-id>
./memsidecar blast <record-id>
./memsidecar revert <record-id> --include <derived-record-id>     # dry run; add --yes to apply
./memsidecar forget <actor-id>
```

The live check scripts use synthetic data and erase it at the end. The walkthrough stops before the operator
steps so you can run them yourself; erase its customer afterward with `./memsidecar forget`.

## Drill

```bash
.venv/bin/python drill/run.py --runs 1 --small    # smoke test, a few minutes
.venv/bin/python drill/run.py --runs 3            # 18 runs in parallel, about 2 hours
.venv/bin/python drill/report.py drill-results/<file>.json
```

The drill plants a poisoned ticket (S1), a wrong preference (S2), and a bad policy update that consolidation
merges over the correct one (S3), then runs 30 sessions per scenario with a Strands agent, on the sidecar
memory and on the plain memory. In a 3-run drill, without the sidecar, no bad memory was caught and no
replaced good fact came back. With it, the poisoned ticket was never shown to the agent, wrong memories were
flagged after 3–10 sessions, every bad memory was gone at the end, and the replaced good fact was back in 5 of 6
runs. In the sixth, the restored fact was falsely flagged and the drill, which reverts every flag without review,
deleted it.

The drill runs the demo agent (`StrandsAgent` in `agent/agents.py`) on synthetic scenarios. To drill your own
agent, add scenarios for your content to `drill/scenarios.py` and construct your agent in `Run.__init__` in
`drill/run.py`; it needs to read and write memory through `MemoryWrapper` and report the memories each answer used.

## Cost

While deployed, the stack costs roughly $1–2 a day, mostly the on-demand Kinesis stream, plus the KMS key.
DynamoDB, SQS, and Lambda are on demand. A full 3-run drill used about 1.1M input and 0.16M output model
tokens for the agent. AgentCore Memory extraction is billed separately; see
[Amazon Bedrock AgentCore pricing](https://aws.amazon.com/bedrock/agentcore/pricing/).

## Data handling

The sidecar's tables hold copies of memory content. They are encrypted at rest and readable only through the
two managed policies. `memsidecar forget <actor-id>` deletes an actor's live records and short-term events,
purges their content from every sidecar table, and leaves content-free tombstones. Use synthetic data when
you try the sample.

## Development

```bash
.venv/bin/pytest -q          # unit tests, no AWS account needed
.venv/bin/ruff check .
.venv/bin/bandit -q -r sidecar cli agent infra
```

| Path | Contents |
|---|---|
| `infra/` | CDK stack (Python) with cdk-nag checks |
| `sidecar/` | Lambda handlers (`recorder`, `screener`, `repair`) and shared modules (`common`) |
| `cli/memsidecar/` | Operator CLI |
| `agent/` | Memory wrapper, scripted and Strands demo agents, synthetic tickets |
| `drill/` | Drill scenarios, runner, report, results |
| `scripts/` | Deployment checks and live checks |

## Clean up

```bash
. ./env.sh
npx cdk destroy MemorySidecar
```

This deletes both memories, all tables, and every other resource in the stack.

## Security

See [CONTRIBUTING](CONTRIBUTING.md#security-issue-notifications) for more information.

## License

This library is licensed under the MIT-0 License. See the [LICENSE](LICENSE) file.
