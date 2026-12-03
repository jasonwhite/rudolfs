# Repository workflow

- This checkout is maintained in `evolvent-ai/rudolfs`.
- Use `origin` (`https://github.com/evolvent-ai/rudolfs.git`) for feature branches and pushes.
- Target pull requests at `evolvent-ai/rudolfs`, base branch `master`.
- `upstream` (`https://github.com/jasonwhite/rudolfs.git`) is for reading and syncing upstream changes. Open upstream pull requests only when explicitly requested.
- Use the `codex/` prefix for new branches.
- If `git config codex.githubAccount` is set, use that existing GitHub login for repository operations. Retrieve its token into the child process environment; do not print it or switch the global active login.
- Keep cloud credentials, local `.env` files, object caches, generated binaries, and test payloads out of Git.
- Validate S3 compatibility changes with `cargo test --locked --lib oss_startup_tests`; these tests bind a temporary localhost port.
- OSS deployment examples live in `deploy/oss/`. Use placeholder values in committed files.
