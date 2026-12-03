# Repository rulesets

Exported rulesets for this repository. Import them in Settings → Rules → Rulesets → New ruleset → Import a ruleset, and keep these files in sync when a ruleset changes.

- `main.json`: protects the default branch. Pull requests only, merge commits only (`Merge pull request #N` on `main`, every commit underneath lands as is), `CI result` must pass (it includes the Conventional Commit check on every commit), no force pushes or deletion. Linear history is not required, because it forbids merge commits.

Repository settings that go with it (Settings, General, Pull Requests): allow merge commits only, with the default message ("Default message": title `Merge pull request #N from …`, body the pull request title); squash and rebase may stay enabled, because the ruleset allows only merge commits on `main`; turn on "Automatically delete head branches".
- `release-tags.json`: only the release automation may create, move, or delete `v*` tags. Before importing it, add the release GitHub App (the one behind `RELEASE_APP_ID`) as a bypass actor, otherwise releases cannot tag.

When a second maintainer joins, raise `required_approving_review_count` to 1, and turn on `require_code_owner_review` and `require_last_push_approval`.
