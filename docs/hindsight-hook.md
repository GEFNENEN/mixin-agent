# Hindsight hooks (Rust bridge)

The Rust build does not load the JavaScript extension host, so the Hindsight
plugin's `before_agent_start` / `agent_end` hooks no longer run. This bridge
restores the same two behaviors without Node:

- **prompt**: one reflection per session, injected as the last block of the
  system prompt (`<hindsight_memory>…</hindsight_memory>`), plus a periodic
  knowledge-page roster.
- **stop**: writes the run's new turns back into the session document.

The prompt and stop commands are hidden `prime-agent` subcommands that
speak the existing `turnHook` / `stopHook` stdin/stdout contracts. No
session-engine change is needed.

A third hidden command, `prime-agent hindsight-hook seed <cwd>`, is the
detached cold-start worker. The prompt hook starts it at most once per session
and seed trigger version when `autoSeed` is enabled; it reads no stdin, writes
no stdout, and exits 0 on every failure. The worker is deliberately outside the user
turn: a cold repository can spend minutes on its first Git seed and survey,
and the prompt hook must still return inside its normal budget.

The roster names pages only. This bridge registers no Hindsight MCP tools, so
opening a roster page requires a separately configured Hindsight MCP server.
The default cadence stays at 10 turns; `0` disables the roster.

## Wiring

Add both hooks to the agent `settings.json` (use the absolute path of the
binary that runs the session; on Windows quote it inside the JSON string):

```json
"turnHook": {
  "command": "\"C:\\path\\to\\prime-agent.exe\" hindsight-hook prompt",
  "timeoutMs": 30000
},
"stopHook": {
  "command": "\"C:\\path\\to\\prime-agent.exe\" hindsight-hook stop",
  "timeoutMs": 70000
},
```

Do not keep the JavaScript Hindsight hooks wired for the same harness: two
producers would reflect and retain twice.

All three commands are fail-open: a missing server, a malformed payload, a
timeout, or a non-2xx response leaves the turn unchanged and the hook exits
0. The prompt command prints nothing when it has no context.

## Cold-start initialization

Each session starts the detached worker at most once per seed trigger version
when `autoSeed` is true and the directory is a Git repository. The session
cache records `seedTriggerVersion` only after the child process starts; a
failed spawn leaves it unset and the next prompt retries. Caches written
before the versioned trigger existed have no value, so an already-running
session backfills on its next prompt. Raising `SEED_TRIGGER_VERSION` (currently
1) deliberately repeats the pass for every session. The worker takes a
per-bank lease under `<agent dir>/hindsight/seed/<bank>.lock` (stale after
30 minutes), so concurrent sessions and processes run one pass instead of
several. Before any write it resolves the bank exactly as the hooks do, so
`bankId`, `dynamicBankId`, `bankIdTemplate`, `mapPathToBank`, worktree
resolution, and the `{harness}` placeholder all apply.

The worker performs these steps, each fail-open and bounded:

1. **Bank template.** With `manageBankConfig` true it POSTs the coding-bank
   template to `/import`. The template is the JS `CODING_BANK_TEMPLATE`
   (missions, retain strategies, entity labels); it is static Rust data, not
   a JavaScript runtime load. The server treats import as additive, so an
   existing bank's own values are not overwritten.
2. **Knowledge pages.** It lists the knowledge-base tree and creates the five
   JS page names at the tree root (`Component map`, `Core concepts`,
   `Conventions and patterns`, `Key decisions and rationale`, `Initiatives
   and enhancements`) only when a name is missing. Page creation is skipped
   when the server answers 404/405/501.
3. **Git seed.** It lists `source:git` documents. A cold bank gets the
   aggregated `gitlog:<repo>` document (the newest `seedLimit` commit
   messages, newest first). A hot bank with a new HEAD gets the same document
   replaced, plus, for `gitIngest=full`, up to 300 recent per-commit diffs
   (`git:<sha>`). An unchanged HEAD writes nothing.
4. **Codebase survey.** With `codebaseSurvey` true it writes the four
   `SURVEY_DOC_IDS` documents under `source:upload`/`source:survey`, then a
   `survey-baseline:<sha>` marker. A cold bank always gets the first survey;
   a hot bank refreshes only when the marker is missing or at least
   `surveyRefreshCommits` commits have landed since the oldest marker.

The Rust survey is a deterministic structural survey built from the checkout
(directory layout, manifests, README headings, build files). The JS plugin's
survey delegates to an external coding agent with an LLM and MCP tools; this
bridge does not install or launch an external agent, so the survey content is
less analytical while keeping the same document ids, tags, strategy, and
baseline lifecycle. The JS hashed page-refresh cron (`H * * * *`) is also
reduced to a fixed hourly `0 * * * *` trigger; the page taxonomy itself is
identical. These are the two known parity limits of this implementation.

The lock and the fixed document ids make repeated or concurrent starts
idempotent. The worker never deletes a bank, document, or page, never runs a
Git command that mutates the checkout, and never touches Docker or the
user's settings. A failed service lookup stops before any write; a failed
one-off step is logged and the remaining steps continue.

These settings are intentionally **not** honored by the seed worker; they
are listed here so the boundary is explicit rather than silently missing:

- `pageTriggerType` and `pageTriggerCron`: pages always use the fixed hourly
  `0 * * * *` trigger described above; the JS `H` hashed-cron expansion is not
  ported.
- `surveyModel` and `surveyBudgetUsd`: the Rust survey never launches an
  external agent, so there is no model or budget to select.
- `retainTags`, `retainMetadata`, and `observationScopes`: seed documents use
  the fixed source/harness tags and `shared` observation scopes shown in
  their requests; custom retain stamps apply only to the existing session
  write-back path.
- `harnesses.<harness>` layered config: the bridge continues to read the flat
  config plus `banks.<id>` overrides; per-harness layers are not merged.
- `maxParallelRetains`: full-diff deepening is sequential, not pooled.

## Configuration

The bridge reads the same file as the JS plugin: `HINDSIGHT_CONFIG`, or
`~/.hindsight/coding-agent.json`. Unknown keys are ignored. Honored fields:

| field | default | meaning |
| --- | --- | --- |
| `apiUrl` | `http://127.0.0.1:8888` | server base URL; set it for cloud |
| `apiToken` | none | bearer token |
| `serverMode` / `apiPort` | `self-hosted` / `9077` | `daemon` maps to `http://127.0.0.1:<port>` |
| `bankId`, `dynamicBankId`, `bankIdTemplate` | — | fixed or templated bank |
| `mapPathToBank` | `{}` | longest path prefix → bank |
| `banks.<id>` | `{}` | `disabled`, `autoReflect`, `retainSessions`, timeouts, cadence, seed switches, `bank` rename |
| `autoReflect` | `true` | `false` injects only the roster |
| `reflectTimeoutMs` | `120000` (capped at 20s in the hook) | reflect budget |
| `retainSessions` | `true` | enable stop write-back |
| `resolveWorktrees` | `true` | a worktree uses the main repo's bank |
| `pageRefreshEveryTurns` | `10` | roster cadence; `0` disables |
| `optInOnly`, `optInPaths` | `false`, `[]` | restrict which directories get a bank |
| `harness` | `prime-agent` | value for the `{harness}` placeholder |
| `autoSeed` | `true` | enable the detached cold-start worker |
| `seedLimit` | `300` | commit messages in the aggregated Git log |
| `codebaseSurvey` | `true` | write the structural survey on cold/refresh |
| `surveyRefreshCommits` | `20` | commits before a hot bank re-surveys; `0` disables refresh |
| `gitIngest` | `message` | `none`, `message` (Git log), or `full` (log plus recent diffs) |
| `manageBankConfig` | `true` | POST the coding-bank template before seeding |

Environment overrides: `HINDSIGHT_API_URL`, `HINDSIGHT_API_TOKEN`,
`HINDSIGHT_SERVER_MODE`, `HINDSIGHT_API_PORT`, `HINDSIGHT_BANK_ID`,
`HINDSIGHT_DYNAMIC_BANK_ID`, `HINDSIGHT_BANK_ID_TEMPLATE`,
`HINDSIGHT_AUTO_REFLECT`, `HINDSIGHT_REFLECT_TIMEOUT_MS`,
`HINDSIGHT_RETAIN_SESSIONS`, `HINDSIGHT_RESOLVE_WORKTREES`,
`HINDSIGHT_PAGE_REFRESH_EVERY_TURNS`, `HINDSIGHT_HARNESS`,
`HINDSIGHT_AUTO_SEED`, `HINDSIGHT_SEED_LIMIT`, `HINDSIGHT_CODEBASE_SURVEY`,
`HINDSIGHT_SURVEY_REFRESH_COMMITS`, `HINDSIGHT_GIT_INGEST`,
`HINDSIGHT_MANAGE_BANK_CONFIG`, `HINDSIGHT_DISABLED`,
`HINDSIGHT_DISABLE_HOOKS`. The default server is
local; set `apiUrl` (or `HINDSIGHT_API_URL`) for a hosted deployment.
The `harness` field (or `HINDSIGHT_HARNESS`) fills the `{harness}` bank
placeholder.

Banks are `coding-agent::<repo>` from the main worktree's directory name.
`mapPathToBank` wins over the template; a git probe failure falls back to the
working directory's name rather than guessing another repository.

## Session state

Session state lives under `<agent dir>/hindsight/sessions/<session id>/`;
cold-start leases live under `<agent dir>/hindsight/seed/` and are deleted
when the worker exits:

- `prompt.json`: `turns`, `reflectAnswer` (present even when empty, which
  means "already attempted"), the roster (`atTurn`, page titles), and
  `seedTriggerVersion` (the last cold-start trigger this session started).
- `retain.json`: retained turn count, prefix fingerprint, bank.

The cache is per `session_id`, so a worker restart resumes it instead of
reflecting again. Later turns do no network work unless the roster cadence
elapsed.

When reflection fails, the hook tries page search, then consolidated
observations, inside a 7s fallback budget. If all three fail it injects
nothing and caches the failed attempt (the JS semantics).

Write-back uses `document_id = conversation:<session id>` and an idempotent
`operation_id` (UUID v5 of bank + ref + mode + content). A transcript prefix
that still matches the cursor appends only the new turns; a rewritten or
truncated prefix replaces the whole document. The request is `async: true`,
so the hook returns after the server enqueues extraction.

## Disabling

Remove the two settings entries, or set `"disabled": true` in the config
file / `HINDSIGHT_DISABLE_HOOKS=1` in the environment. Set `"autoSeed":
false` (or `HINDSIGHT_AUTO_SEED=0`) to keep reaction and write-back while
skipping cold-start initialization.

## Verification

```bash
cargo test -p pa-core hindsight
cargo test -p pa-cli --test hindsight_hook_e2e
```

The cold-start tests in `crates/pa-core/src/hindsight/tests.rs` use temp state
roots; the worker tests add a temp Git repository and the same fake server.
They pin cold initialization, hot no-repeat, existing-session backfill, the
failed-spawn retry, survey refresh, config switches, fail-open on 5xx, and the
per-bank lease. They never touch a real bank or Docker.

The tests use an in-process fake HTTP server and a temp agent directory;
they never read the user's settings or touch a real bank.
