# Repository rulesets

Exported rulesets for this repository. Import them in Settings → Rules → Rulesets → New ruleset → Import a ruleset, and keep these files in sync when a ruleset changes.

- `main.json`: protects the default branch. Pull requests only, rebase merge (every commit lands as is), `CI result` must pass (it includes the Conventional Commit check on every commit), linear history, no force pushes or deletion.
- `release-tags.json`: only the release automation may create, move, or delete `v*` tags. Before importing it, add the release GitHub App (the one behind `RELEASE_APP_ID`) as a bypass actor, otherwise releases cannot tag.

When a second maintainer joins, raise `required_approving_review_count` to 1, and turn on `require_code_owner_review` and `require_last_push_approval`.
