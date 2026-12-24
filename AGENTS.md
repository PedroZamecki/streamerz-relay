# Repository rules

One of the Streamerz repositories: `streamerz` (the program), `streamerz-extension` (the browser part),
`streamerz-obs` (the OBS module), `streamerz-relay` and `streamerz-web`. The commit, pull request and writing
rules are the same in all of them.

- `main` is protected: branch, pull request, green `ci-ok`, merge commit. Never squash or rebase. Every merge
  releases by itself from the commit types (`type!:` major, `feat` minor, `fix` and `perf` patch), so nobody
  tags or uploads by hand.
- Turn the commit check on once per clone: `git config core.hooksPath .githooks`.
- Every bug fixed gets a test.
- Everything recovers by itself. For every change ask what happens when it drops halfway, never answers, is refused, crashes right there or starts before what it needs. A failure that passes is tried again with growing waits, one that needs a person says what to do, nothing gives up silently, every wait has an end, and nothing is done twice. Each way of failing gets a test. The full rules: `docs/RECOVERY.md` in `streamerz`.
- Commits: conventional commits, one line, max 72 characters: `type(scope)?: subject`. No body, no footer, no trailers. Releases come from the types: `type!:` major, `feat` minor, `fix` and `perf` patch.
- Before every commit: `cargo fmt --check`, `cargo clippy --all-targets --features bench -- -D warnings` and `cargo test --features bench`.
- The wire format is the Node relay's (`streamerz-web/vps-relay`): routes, status codes, error codes and the envelope stay compatible, with a test for each.
- Least RAM and CPU possible: no new dependency, thread, timer or poll where the existing code covers it. Run `relay-bench` before and after a change that touches the hot path, and put the numbers in the pull request.
- Never log or store a token, secret or webhook body outside `DATA_DIR`'s event files.
- English everywhere, plain and short. No em or en dashes.
