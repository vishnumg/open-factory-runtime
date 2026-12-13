---
displayName: Ready Issue Intake
triggers:
  - provider: github
    event: issue_labeled
    filter:
      repos:
        - acme-eng/storefront
        - acme-eng/payments-api
      labels:
        in:
          - factory-ready
---
Pick up the labeled GitHub issue and guide it through the Factory blueprint.
Link any resulting specification or pull request back to the issue.
