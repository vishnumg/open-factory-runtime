---
name: Implementation Code Quality
description: Evaluates whether implementation runs produce merge-ready diffs with test evidence.
stages:
  - implement
labels:
  - value: approve
    score: 1.0
    description: Diff is focused, follows repository conventions, and includes passing test output.
  - value: insufficient_evidence
    score: 0.5
    description: Code change looks plausible, but verification output or edge-case tests are incomplete.
  - value: block
    score: 0.0
    description: Introduces a correctness bug, skips required checks, or modifies out-of-scope files.
passingScore: 0.8
samplingRate: 100
---
# Rubric

Evaluate the completed `implement` stage run as a strict maintainer.
