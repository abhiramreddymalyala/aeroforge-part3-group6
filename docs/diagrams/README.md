# AeroForge Diagram Pack (MIS 612, Fall 2026)

Seven **sample patterns** and two **blank starters** for your Part 1 and Part 2 diagrams.
Every sample uses a different, fictional company (PedalPoint bike-share) or a generic workload on purpose.
They show *how to draw and label* a pattern. They are not the AeroForge answer. Your diagrams must use
the AeroForge data sources, requirements and constraints from your project documents.

| File | Use it for | Course link |
|---|---|---|
| 01_medallion_pattern | Lake zones, ingestion paths, catalog | DE 3, 6, 8 |
| 02_vpc_two_az_pattern | Public and private subnets across two AZs, endpoints | CF 3, 4, 5 |
| 03_streaming_pattern | Stream, delivery service, alarms, scaling | DE 7, CF 10 |
| 04_star_schema_pattern | Fact table with a stated grain, dimensions, keys | CF 8, DE 8 |
| 05_orchestration_pattern | Parallel branch, retry, quality gate, failure path | DE 12 |
| 06_ontology_pattern | Entities, bindings, rules, actions, multi-hop question | Part 2 |
| 07_agent_pattern | Supervisor and specialist agents, guardrails, human approval | Part 1 and 2 |
| T1_part1_architecture_starter | Blank layered canvas for the Part 1 logical diagram | Part 1 |
| T2_part2_ontology_starter | Blank canvas for the Part 2 ontology | Part 2 |

PNG for slides and documents, SVG for editing (draw.io can import SVG). The `src/` folder holds the Graphviz
source if you want to change a diagram with text. Using the AWS and Azure architecture icon sets in draw.io
is expected for your final diagrams.

## Diagram quality checklist (graders use the same list)
- [ ] Title says what the diagram shows and which part of the project it covers.
- [ ] Every box names a real service **and** says what it does here (for example "Kinesis Data Streams: plant telemetry").
- [ ] Every arrow has a direction and, where it matters, a label (batch, stream, SQL, encrypted).
- [ ] Flows are **numbered** and match your written walkthrough.
- [ ] Zones, accounts, VPCs, subnets and AZs are drawn as containers, not just listed.
- [ ] Security shows up: identity boundary, encryption, private paths, who can read what.
- [ ] Failure is visible: retries, alarms, a place where bad records go.
- [ ] Cost or scaling decisions are noted where they drive the design.
- [ ] Legend for colors and line styles (solid = data, dashed = control or metadata).
- [ ] A teammate who did not draw it can explain it back to you in two minutes.

## ADR template (one page maximum)
**Title:** short, decision-shaped (for example "Use a stream instead of batch for plant sensors")
**Status:** Proposed / Accepted / Superseded  **Date:**  **Author:**
**Context:** the forces at play: requirement, constraint, numbers.
**Options considered:** 2 to 4, each with one line of pros and cons.
**Decision:** the option chosen, in one sentence, and the main reason.
**Consequences:** what gets easier, what gets harder, what you will monitor, when to revisit.
Rule: an ADR with only one option is a description, not a decision.

## Numbered walkthrough template
1. *(Source)* ... produces ... at ... frequency.
2. *(Ingest)* ... receives it and writes to ...
3. *(Store)* ... keeps it as ... in zone ...
Write one sentence per number. Keep the numbers identical to the diagram.
