# Issue tracker

Use GitHub Issues in `AutidFlow/auditflow-platform`. Verify the target with `gh repo view --json nameWithOwner` before writing. Use `--repo AutidFlow/auditflow-platform` for issue commands.

This repository is public. Publish only approved requirements and sanitized acceptance criteria. Keep private findings, customer data, secrets and diagnostics local.

- Find existing work with `gh issue list --state all --search "<topic>"`. Read it with `gh issue view <number> --comments`.
- Publish a spec with `gh issue create --title "<title>" --body-file <approved-file> --label ready-for-agent`. Verify the issue and label afterward.
- Use `--parent` for sub-issues and `--blocked-by` for dependencies. A ticket is unblocked when all blockers are closed.
- Use `gh issue edit` for labels. When closing, post the reason with `gh issue comment` before `gh issue close`.

**PRs as a request surface: no.**
