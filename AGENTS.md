# Repository rules

- Commits: conventional commits, one line, max 72 characters: `type(scope)?: subject`. No body, no footer, no trailers. Releases come from the types: `type!:` major, `feat` minor, `fix` and `perf` patch.
- Before every commit: `cargo fmt --check`, `cargo clippy --all-targets --features bench -- -D warnings` and `cargo test --features bench`.
- The wire format is the Node relay's (`streamerz-web/vps-relay`): routes, status codes, error codes and the envelope stay compatible, with a test for each.
- Least RAM and CPU possible: no new dependency, thread, timer or poll where the existing code covers it. Run `relay-bench` before and after a change that touches the hot path, and put the numbers in the pull request.
- Never log or store a token, secret or webhook body outside `DATA_DIR`'s event files.
- English everywhere, plain and short. No em or en dashes.
