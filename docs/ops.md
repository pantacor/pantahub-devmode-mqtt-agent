# Hub commands and vibe-ops ops

The ops a device implements for devmode are specified by vibe-ops, in the
`SPEC.md` of its repository: the socket protocol, the paths, the session
guarantees, every op and its error codes. This connector implements none of
them. It turns each Pantahub command into calls of those ops and the answers
into the shapes the Hub reads.

Try the ops on the device without the connector:

```sh
vibe-ops call describe
vibe-ops call ls '{"path": "etc"}'
```

## Mapping

| Hub command | vibe-ops ops | What the connector adds |
|-------------|-----------------|-------------------------|
| `DEVMODE_STATUS` | `describe` | `base` is `VERSION_ID`, else `BUILD_ID`, else `0`; `sdk` gets `kind: image` |
| `DESCRIBE` | `describe` | `{"sdk", "instructions", "instructions_truncated"}`: `sdk` with `kind: image`, or null without an SDK file; `instructions` cut at 32 KiB at a character, or null; the flag is true when cut here or by vibe-ops. Needs no devmode |
| `DEV_BEGIN` | `describe`, `begin {resume}` | `base` must be the image version or `0`; `DEV_MODE_NOT_ALLOWED` when `devmode.enabled` is false |
| `DEV_END` | `describe`, `end {mode}` | `keep_running` is `keep` |
| `LIST_REVISIONS` | `describe` | one revision, the image |
| `LS` | `ls`, once per folder when `recursive` | paths, RFC 3339 `mtime`, `origin` (`changed` is `inlay`), `uid`, `gid`, `max_entries` and `page` |
| `STAT` | `stat` per path | `exists: false` for `NOT_FOUND`; `origin`, `uid` and `gid` as in `LS` |
| `HASH` | `ls`, `stat`, `hash` | the sha256 of each file; `max_bytes` and `page` |
| `GET_FILE` | `get`, `hash` | `sha256` and `hash_only` over `hash` |
| `PUT_FILE`, `GET_FILE` with `put_url` | `get` | the file is read in 1 MiB chunks and uploaded to the Hub's link; another sha256 is `CHANGED_DURING_READ` |
| `GET_TREE` | `tree {path, file}` | the tar goes to a temp file in `<state_dir>/tmp`; without `put_url` the answer is `size`, `sha256` and `skipped`, with it the file is uploaded like `PUT_FILE` (the sha256 and size must be the measured ones) and removed |
| `APPLY_CHANGES` | `reset` (with `reset`), `apply {ops, restart}` | every `source` and the `bundle` are downloaded from the Hub into `<state_dir>/tmp` and checked first, then passed as `put {file}` and `untar {file}` and removed after; `rmdir` is `rm`; `mv`, `chmod`, `symlink`, `uid`, `gid`, `mode` of `mkdir` and `strip` of `untar` pass through; each `rm` is a `stat` first, and a missing path is a warning, else `rm {missing_ok}` |
| `RESET` | `reset`, `apply {ops: [], restart}` | |
| `CONTAINER_STATUS` | `service_status` | `started` is `STARTED`, `stopped` `STOPPED`, `failed` `ERROR`, else `UNKNOWN`; also `description`, `active_state`, `sub_state`, `main_pid`, `n_restarts` and `exec_main_start_timestamp` (`since`) |
| `CONTAINER_CTL` | `service_ctl` | the connector's own service may not be stopped; vibe-ops' refusal to stop itself is `AGENT_SELF` |
| `EXEC` | `exec` | `stdin_b64` goes as `stdin_base64`; output is `text` or `base64` as the bytes are; `max_output` is applied here |
| `READ_LOGS` | `logs` | the Hub's cursor wraps vibe-ops' cursor; `grep`, `level`, `max_lines`; without `container` the connector's own service, whose lines read `[time] pid LEVEL text` |
| `JOB_PROGRESS` | none | always `running: false` |

Answers that carry a log cursor (`DEV_BEGIN`, `DEV_END`, `APPLY_CHANGES`,
`RESET`, `CONTAINER_CTL`, `EXEC`) take it from `logs {tail: 1}`. Device-meta
comes from `describe`; the log upload reads `logs {cursor}`.

Error codes: `NOT_IN_DEVMODE` is the Hub's `NOT_IN_DEV_MODE`, `NOT_ALLOWED` is
`DEV_MODE_NOT_ALLOWED`, `FAILED` is `INTERNAL`, the others keep their names. A failed `apply` op is
`APPLY_FAILED` with `op_index`, unless its code is `INVALID_PATH`, `INVALID_ARGUMENT`,
`PERMISSION_DENIED`, `NO_SPACE` or `NOT_ALLOWED`. A socket that cannot be reached is `BUSY` with
`retryable: true`.

Device-meta: `pantavisor.devmode.allowed` is `devmode.enabled`; the revision is `VERSION_ID`, else
`BUILD_ID`, else `0`; the services list holds the ones that are not stopped, or all when
`services_allowlist` is true, and its `count` is `services_total`.

Log upload: the line's `service` is the `plat` (the connector's own service is `pantavisor`, `src`
`/pantavisor.log`), `src` is `/journal` or `/syslog`, and the saved cursor is the last line's `cursor`
of each batch.
