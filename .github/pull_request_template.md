### Description

What changed and why. Roadmap item advanced. Risk tier on its own line:

Risk tier: Tier N

### Quick checks

- [ ] Tier 1 (record flow, ack, serialized formats): design doc linked, failure-mode analysis, `// guard:` markers, human sign-off
- [ ] Tests cover the error paths; every bug fix has the test that would have caught it
- [ ] `make test lint` clean; guardmut kills every guard
- [ ] No closing keywords in this description ("Addresses #N")
