# Pull-request checks as work units

A repository declares its pull-request checks in `config/borg/pr-checks.toml`.
Each check is one command that runs from a plain checkout of the head's tree,
as a [work unit](../README.md) on a drone.

```toml
[[check]]
id = "fmt"
argv = ["cargo", "fmt", "--check"]
class = "light"            # light | medium | heavy
paths = ["rust/**"]        # globs; empty or absent = always
needs = []                 # ids that must pass first
timeout_secs = 600         # absent = the queen's default unit time limit
required = true            # absent = true
```

## Rules

- **A file that does not parse fails the head.** Unknown keys, a missing
  `argv`, a duplicate id, a need that is not declared, a cycle and a file with
  no check are all refused, with every problem listed. Nothing in the file
  runs. A head without the file declares no checks; that is reported as such
  and is not a pass.
- **Selection.** A check is selected when it has no `paths` or one of its
  globs matches a path that differs between the head and its merge base with
  the target branch. `*` and `?` stay inside one path component, `**` crosses
  components, and a glob ending in `/` covers everything below it. Selecting a
  check selects what it `needs`. If the changed paths cannot be read, every
  check is selected.
- **Order.** A check is submitted once everything it needs has passed. If a
  need failed, errored or was blocked, the check is `blocked` and never runs.
- **Command.** The unit runs
  `env BORG_CHECK_BASE=<merge base> BORG_CHECK_HEAD=<head commit> [BORG_CHECK_PR=<n>] <argv...>`
  in a checkout of the head's tree. The base and head commits are in the
  drone's git mirror, which the checkout borrows objects from, so a check may
  diff against `$BORG_CHECK_BASE`. The variables are part of the unit's key: a
  result is reused only for the same head, base and pull request.
- **States.** `skipped` (not selected), `waiting`, `queued`, `running`,
  `passed` (exit 0), `failed` (nonzero exit), `errored` (no verdict from the
  command: not submitted, timed out, cancelled, or its drone was lost too
  often), `blocked`, `superseded`.
- **Verdict.** `pass` needs every selected check with `required = true` to
  pass. A required check that failed, errored or was blocked makes it `fail`.
  Otherwise it is `pending`.

## Run a head's checks by hand

```sh
borg checks plan                      # what HEAD declares and what the change selects
borg checks plan --head my-branch --base origin/main --json
borg checks run --pr 123              # submit the selected checks and print each result
```

`borg checks run` uses the queen and client token of `borg run` (`BORG_QUEEN`,
`~/.config/borg/client-token`). The head must be pushed, because drones read
it from their git mirror. It prints one line per check with its state, the
drone that ran it, its duration and its unit id (`borg explain` and the unit
log endpoints take that id), then the verdict.

| Exit | Meaning |
| --- | --- |
| 0 | The verdict is `pass`. |
| 1 | A required check's command failed. |
| 2 | The check file is invalid, or the head could not be read. |
| 125 | No required check failed, but one produced no verdict (queen or drone). |
