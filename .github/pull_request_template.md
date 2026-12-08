## What and why

<!-- What this changes, and the problem it solves. Link the issue if there is one. -->

## Checklist

- [ ] Fixes come with a test that fails without the fix (I checked that it fails).
- [ ] `cargo fmt --all --check` and `cargo clippy --workspace --all-targets --all-features -- -D warnings` pass.
- [ ] **PostgreSQL and MySQL tests pass locally** (CI runs only unit and SQLite tests):
      `docker compose up -d --wait`, then `cargo test --workspace --all-features` with the
      variables from "Contributing" in the README.
- [ ] Public items are documented, and `CHANGELOG.md` has a line for user-visible changes.
