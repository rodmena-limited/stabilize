# Changelog

## [0.43.0] - 2026-12-29

This release fixes the faults that the users of 0.42.0 reported and those that a second audit found with a demo
application (#178 to #186). The rules for four parts of flow control have changed: joins whose branches have all
stopped, canceled regions, jumps past a join, and jumps to a stage that has already started. With the first two a
workflow can end with another status than under 0.42.0. **Read the upgrade notes first.**

No schema change is needed, and 0.42.0 and 0.43.0 processors can share a queue during the upgrade. A workflow that a
0.42.0 processor brings to its end still ends by the old rules.

### Upgrade notes

| What changes | What to check |
|---|---|
| A discriminator or an N-of-M join whose branches have all stopped ends `TERMINAL`, and so does the workflow | workflows with `failPipeline: False` on every branch before such a join. They ended `SUCCEEDED` without the stages behind the join |
| A workflow with a canceled region ends `SUCCEEDED` when the rest of it ran to its end | code that reads the status `CANCELED` to learn that a region was canceled. Read the status of the stages |
| A jump forward skips a join that only the target of the jump waits for | workflows in which such a join has a branch beside the jump, and did its work after the target |
| A jump forward to a stage that has already started does not run it again | workflows in which a stage jumps to a later stage that another branch may have reached, and which need its second run. A jump back, a jump to another path and a jump after a restart still run the target again |
| A before-stage, after-stage or on-failure stage that jumps out of its parent ends the parent or runs it again | workflows with such a jump. The parent stood still until a recovery sweep |
| The first instance added after `n` initial ones is `…_instance_n`, one lower than before | code that builds the name. Use the `ref_id` that `add_multi_instance` returns |
| A second call of `configure_event_sourcing` with an event store of the engine keeps the event bus and its subscriptions | code that calls it again to get an empty bus, for example between tests. Call `reset_event_bus()` first |
| `Orchestrator.unpause` raises `RuntimeError` when it has no store and nothing to resume | `Orchestrator(queue, store=store)` where you resume workflows |
| `HTTPTask` uses the `private_hosts` of the policy that you give it | an `HTTPTask(policy=WorkerPolicy.from_env())` on a worker with `STABILIZE_TASK_PRIVATE_HOSTS`, because it now reaches these hosts |

### Fixed

- A circuit factory of a project whose methods have no parameter `tenant` works again. 0.42.0 passed the argument always,
  and each task ended with a `TypeError` (#178).
- **An N-of-M join whose branches have all stopped ends `TERMINAL`, and so does its workflow (#180).** With a threshold
  of 2 and three branches, two stopped branches gave `TERMINAL`, but three gave `SUCCEEDED` and skipped all stages behind
  the join. The same holds when the branches wait behind different stopped stages. A single stopped stage before the
  split still ends the workflow `SUCCEEDED`.
- **A discriminator whose branches have all stopped ends `TERMINAL`, and so does its workflow (#183).** The workflow ended
  `SUCCEEDED`, and the stages behind the discriminator did not run. The rule is the one for N-of-M joins above.
- **A workflow ends `SUCCEEDED` when a region was canceled and the rest of it ran to its end (#183).** It ended
  `CANCELED`. It still does when a stage outside the region did not start because of a canceled one, when no last stage
  of the workflow completed, and when a stage was canceled in another way. Code that reads `CANCELED` as "the region was
  canceled" has to look at the stages. A region that is canceled after the workflow has ended does not change its status.
- **The order in which the stages of a region are canceled does not change how the workflow ends (#183).** With several
  workers a workflow could come to its end between two of these cancels. A discriminator or an N-of-M join of the region,
  or one behind it, was then judged as if the other stages of the region could still run. The same workflow ended
  `TERMINAL` in one run and `CANCELED` in the next.
- **A jump forward passes over a join that only its target waits for (#183).** With a branch beside the jump, the join
  ran after the target. It now ends `SKIPPED`, and the branch still runs to its end. A multi-merge that has already fired
  finishes that run and does not fire again.
- **A jump forward to a stage that has already started does not run it a second time (#185).** Another branch can reach
  the target first, through a discriminator, an N-of-M join or its own jump. The late jump then ran the target and the
  stages behind it again, and it interrupted a target that was still running. It now ends the jumping stage and leaves
  the target as it is. After a restart, a jump still runs the finished stages again, as the guide says. A jump to a
  multi-merge that is in the middle of a run waits for the end of that run.
- **A before-stage, after-stage or on-failure stage can jump out of its parent (#185).** After a jump ahead the parent
  stayed `RUNNING` until a recovery sweep. After a jump back to a stage before the parent, the child that had jumped did
  not run in the next pass, and an on-failure stage that always jumped back had no limit. Such a jump now counts as one
  of the parent. A jump back runs the parent and its children again, and any other jump ends the parent. When another
  such stage of the same parent has failed, the failure decides and the jump is not carried out (#186).
- **A jump does not undo a cancel (#186).** When a region was canceled and one of its stages jumped before it had handled
  the cancel, the jump deleted the waiting cancel, and the stage ran on. The same happened to a stage that the jump reset.
  The cancel now wins. A jump of a before-stage, after-stage or on-failure stage is also ignored when its parent has been
  canceled or has ended.
- Canceling a `SubWorkflowTask`, or its timeout, no longer logs a handler defect and no longer fails the workflow with
  strict delivery checks. The same holds for a hook of your own (`on_cancel`, `on_timeout`, `on_cleanup`, a finalizer)
  that sends a message (#183).
- An instance added after initial instances takes the next number. After `mi_instance_0` came `mi_instance_2`, and now
  comes `mi_instance_1`. Without initial instances the first one is still `mi_instance_1` (#183).
- **One process can store the events of several tenants (#179).** `configure_event_sourcing` keeps a recorder for each
  tenant. A second call used to replace the first one and the event bus, and the events of the first tenant were lost
  without a message. A tenant without a recorder now gets one warning.
- **The end of a branch costs less in a workflow with many stages (#184).** When a stage with nothing behind it ended,
  0.42.0 looked for joins that too few branches can reach. It walked through all stages once for each stage of the
  workflow, which took 157 ms with 2,000 stages. It now walks through them once, and only when the workflow has a
  discriminator or an N-of-M join that has not started.
- `Orchestrator.unpause` raises `RuntimeError` when the orchestrator has no store and no stage of the given workflow is
  `PAUSED`. It returned without a word, and the workflow stayed `PAUSED`. The examples now pass `store=`, and the
  resilience guide has a section about pausing and resuming (#179).
- `mg-up` prints the command that creates `rc_circuit_breakers` when the database does not have this table (#179).
- `Workflow.create` logs a warning for an output reducer that its process does not know (#179).
- The owner of a task lease starts with `PoolOptions.worker_id` when the queue has one (#179).
- `HTTPTask(policy=WorkerPolicy(private_hosts=...))` allows the named private hosts and no others. The task took the
  policy and ignored this field. `STABILIZE_TASK_PRIVATE_HOSTS` still has no effect on `HTTPTask` (#179).
- The installation guide names the system package that `stabilize[postgres]` needs, `libpq5` on Debian (#183).
- The guides say what `allow_private_urls` allows, and how `StreamItem.event_type` relates to `Event.event_type` (#179).

## [0.42.0] - 2026-12-29

An independent audit of 0.41.0 confirmed 32 faults in security, tenant separation, recovery, flow control and
operation. This release fixes them, or states in the guides what stays as it is, and it fixes the related faults that
came up on the way (#161 to #177). **Read the upgrade notes first.** Several defaults are stricter, and a workflow that
relied on an old one ends `TERMINAL` with an error that names the setting. No schema change is needed.

### Upgrade notes

| What changes | To keep the old behaviour |
|---|---|
| `ShellTask` ends the stage before the command runs if a value with a `$` or a backquote can reach text that the shell evaluates, such as `$(( ))`, or `eval` and `bash -c "…"` with a part that the command does not show. A value that the command itself puts into code still runs, as in `eval "echo {value}"` | give the value as an argument, as in `bash -c 'ls "$1"' _ {path}`, or through `env` in the stage if the command tests the value itself ([guide](https://stabilize.readthedocs.io/en/latest/guide/tasks.html)) |
| The engine passes `tenant` to `get_circuit` and `clear_workflow_circuits` of the circuit factory. A factory class of your own with the methods of 0.41.0 raises `TypeError` on each task | add `tenant: str = ""` to both methods, which works with 0.41.0 too. 0.43.0 calls such a factory without `tenant` (#178) |
| `ShellTask` and `PythonTask` give their process a fixed list of the worker's environment variables | `STABILIZE_TASK_INHERIT_ENV=NAME,OTHER_*` on the worker, or `env` in the stage |
| `upload_file`, `download_to`, `script_file`, `key_file`, the certificates of `HTTPTask`, host paths of Docker volumes, local build contexts and a `cwd` from an earlier stage have to lie in the worker's working directory | `STABILIZE_TASK_FILE_ROOTS=/srv/files:/var/exports` |
| `python_path` may name the worker's own interpreter only | `STABILIZE_TASK_INTERPRETERS=/opt/venv/bin/python` |
| `SSHTask`, a `base_url` and a `highway_api_endpoint` in a stage refuse private addresses | `STABILIZE_TASK_PRIVATE_HOSTS=10.0.0.0/8,*.internal` |
| `ssh` reads no configuration file | `STABILIZE_TASK_SSH_CONFIG=/home/worker/.ssh/config` |
| Privileged containers, dangerous capabilities, `security_opt`, `gpus`, the network of the host or of another container and a build from a URL are refused | `STABILIZE_TASK_DOCKER_ALLOW=privileged,capabilities,host-network,container-network,security-opt,gpus,remote-build` |
| `LLMClient`, `LLMTask` and `AgentLoopTask` speak the OpenAI chat format only. Another `api`, such as `"ollama"`, raises `ValueError`, and `OLLAMA_HOST` and `OLLAMA_API_KEY` are not read | leave `api` out, and set `OPENAI_BASE_URL` (or `base_url`) and `OPENAI_API_KEY`. For ollama.com the address is `https://ollama.com/v1`, for a server on your machine `http://localhost:11434/v1` |
| The key in the worker's environment goes to the server in `OPENAI_BASE_URL` only when a stage names a `base_url` | give the task a client with the key for the other server |
| `LLMClient` does not follow redirects | set the final address |
| `LLMTask` and `AgentLoopTask` refuse an `api_key` in the stage context | the key in the worker's environment, a client given to the task, or `STABILIZE_TASK_LLM_CONTEXT_KEY=1` |
| A key that switches a guard off counts only when the stage declares it, not when an earlier stage outputs it | declare the key in the stage ([list](https://stabilize.readthedocs.io/en/latest/guide/worker_permissions.html)) |
| A redirect to another host receives `Accept`, `Content-Type` and `User-Agent` only | call the final address |
| `MonitorDataFetcher` and `run_monitor` show the tenant of the store | `every_tenant=True` |
| `EventBus.subscribe` receives the events of one tenant | `tenant="*"` |
| `counts(every_tenant=True)` on a queue of one tenant counts this tenant | a queue without a tenant, or with `tenant="all-tenants"` |
| `emit_progress` writes to the event store when event sourcing is on | `durable=False` |
| A paused workflow that has started keeps its slot of `limitConcurrent` | raise `max_concurrent_executions` |
| `Workflow.create` refuses a `milestone_ref_id` that names no stage | correct the name |
| `create_from_context` and `create_from_collection` raise `ValueError` when the key is missing and nothing can supply it | give the key, or use `create_dynamic` |
| A stage behind a multi-merge starts after the last firing | `DISCRIMINATOR`, when the first branch is enough |
| `locked_by` holds `worker/incarnation` | compare the part before the `/` |

The extra `stabilize[c]` is deprecated. It still installs psycopg's C implementation in 0.42.0, and a later release
removes it. Use `stabilize[postgres]`, which runs psycopg on the system's `libpq`.

In a schema without tenants the tenant rows change nothing. 0.41.0 and 0.42.0 processors can share a queue during the
upgrade.

### Fixed: built-in tasks (#167, #168)

- **Containers.** `DockerTask` took an `image` that began with `-` as an option of `docker run`, and `CAP_SYS_ADMIN` was
  not recognised as `SYS_ADMIN`. It now refuses such names, compares capabilities without the prefix, and asks the
  worker before it opens the host.
- **Shell values.** `ShellTask` ran a command hidden in a value when the placeholder stood in `for((`, behind `declare
  -x -i` or `declare -n`, or when the command evaluated the variable later, as in `x={value}; echo $((x))`. The task
  now reads the command as the shell does and follows each value through variables, lists, functions, pipes, files and
  the programs that change text. If the value can get into a text that the shell evaluates, or into `PS4`, `BASH_ENV`
  or `ENV`, and can become a command there, the task ends before the command runs. Such a value holds a `$`, a
  backquote or the code of one. It can also be a word that `base64 -d` or a similar program decodes. A form that the
  task does not read, such as a coprocess, takes plain values only. With `zsh` or `ksh` a value with a command
  substitution is refused in every command, and a program that reads quotes in another way than `sh` takes plain
  values only. A program with an option that the task does not know counts as one that can print anything it reads.
  The texts that the shell and the programs print as errors count too, because `2>&1` can put them into a variable. So
  do the names of the files that the command creates, because `ls` prints them. A text from outside the command, such
  as a file or the output of `uname`, can name any variable of the command when the shell evaluates it. If such a text
  stands in code or arithmetic and can be a command itself, the task assumes that it uses every file, function and
  variable of the command. If the command cuts a sign out of such a text and joins it with another one, the result
  counts as one that can hold any sign. Values that stay out of evaluated text may hold anything. The error names the
  key and the reason.
- **What the check of `ShellTask` is for.** The guide now says it: the check protects a command that you trust against
  values that you do not trust. It is not a sandbox, and it does not make an untrusted command safe. It does not cover
  completely a command that hides what it does, and it cannot know what each installed program does with its input. A
  value that the command makes a part of code runs as before, for example in `bash -c {script}` or
  `bash -c "echo {value}"`. The guide shows how to pass a value without that risk, as in
  `bash -c 'echo "$1"' _ {value}`.
- **A `#` that is no comment.** `ShellTask` left a value unquoted behind a `#` that follows `$(...)`, backquotes or an
  escaped space, as in `echo $(date)#{value}`, and the shell ran a command in the value. The same happened in a
  here-document with a line that ends in a backslash. The value now arrives as text in these places.
- **Values from earlier stages.** The output of a stage could set `allow_privileged`, `volumes`, `python_path`,
  `verify_ssl` or `base_url` of a later one.
- **Files and environment.** A stage could upload or overwrite any file the worker could reach, and commands received all
  variables of the worker, credentials included.
- **`RESULT`.** A `PythonTask` script that printed the engine's marker could replace its own result. The marker is now
  random for each run.
- **Addresses.** `SSHTask` and an LLM stage with a `base_url` reached private and link-local addresses. The key of the
  worker is no longer sent to an address that a stage names. `HighwayTask` had the same fault. A model or Highway
  server whose name turns to a private address during the call ends the task. It was tried again before.
- **Certificates and directories.** `HTTPTask` presented any certificate file that a stage or an earlier stage named, and
  an earlier stage could choose the `cwd` of a command.
- **Docker builds.** The Docker daemon fetched a build context from any address, also in the worker's own network. It
  now needs a permission of the worker, and the address has to be in the definition of the stage that builds.
- **Redirects.** `HTTPTask`, the LLM client and `HighwayTask` sent `Authorization` and the stage's headers to the host a
  redirect named.
- **Secrets.** Values stood in the debug log of `DockerTask` and `SSHTask`, in the `url` output of `HTTPTask`, in binary
  output of `ShellTask`, beside a cut in the output, and in error messages that name a file, a module, an interpreter or
  a URL. A password with spaces in a libpq connection string was masked up to the first space. The answer of a server is
  still stored as it arrived.
- **Expressions.** A deeply nested condition raised `RecursionError` in the handler. It raises `ExpressionError` now.

### Fixed: tenants (#169)

- **Monitor and counts.** The monitor's data class and `counts(every_tenant=True)` returned the rows of all tenants to a
  caller that had parts of one tenant.
- **Error texts.** The refusal of a foreign row named the tenant that owned it.
- **Events.** A task that suspended or was retried failed with `TenantMismatchError` when the process recorded events for
  another tenant. Subscriptions received the events of all tenants.
- **Workers.** A process with the same `worker_id` in another tenant kept leases from being released at start. A lease now
  names its holder.
- **Kept connections and breakers.** `keep_alive` reused a connection across tenants. A stored circuit breaker had no
  tenant in its key.
- **Task processes.** With `STABILIZE_ISOLATION_MODE=process`, `current_tenant()` was empty in the child.
- **Stays as it is:** an open write transaction delays durable subscriptions of all tenants until it ends. No event is
  lost. [The guide](https://stabilize.readthedocs.io/en/latest/guide/persistence.html) names the setting that limits the
  delay, what tenants share, and a row-level security policy for SQL of your own.

### Fixed: tasks that ran twice or stopped (#165, #166)

- **Duplicate deliveries.** With `STABILIZE_TASK_LEASE=1`, a worker that was killed left its workflow `RUNNING` for good,
  because the second delivery of the message was dropped. It now waits for its turn. The same fault dropped a poll of a
  task when an event subscriber was slow.
- **Results during an outage.** When the store was away as a task ended, another worker could run the task again while the
  first one still held its result. The first worker now repeats the save for as long as its lock can hold.
- **Recovery.** Recovery did not rebuild the lost message of a paused stage, of a canceled workflow, or of a jump. It now
  covers each message type of eleven workflow shapes, and it leaves a workflow alone from which nothing is missing. Two
  sweeps at the same time push a message once.
- **Pause.** A pause directly after an unpause was lifted by the queued resume, and a workflow could stay open when its last
  message was handled during a pause.

### Fixed: flow control (#171)

- **Multi-merge.** A firing that was skipped ended the merge. A stage behind the merge started after the first firing and
  did not see the later ones.
- **Restart in front of a multi-merge.** An upstream was restarted after it had completed and before the merge stage had
  run for it. When the new run stopped its branch, the workflow ended `SUCCEEDED` without the stages behind the merge.
  When the new run left the merge out, its start was retried for about an hour, and then the workflow failed. The merge
  stage now keeps the result of its last firing, and the stages behind it start. When the new run failed, a start message
  went round for as long after the end of the workflow. It is dropped now.
- **N-of-M.** A join behind a halted branch stayed `NOT_STARTED`, and its workflow ended `SUCCEEDED`. The join ends
  `TERMINAL` when too few branches can still complete, also when one of them is a multi-instance parent that cannot start.
- **Joins in a loop.** A jump back runs a join again that also has an upstream before the loop. When the branch inside the
  loop then stopped or was canceled, nothing started the join, and the workflow ended `TERMINAL` once its retries ran out.
  The join now runs with what had reached it before. In the same loops, a recovery sweep started a discriminator or an
  N-of-M join before the branch had run again.
- **Late jumps.** A jump that was still queued when its stage or workflow was canceled was carried out. A stage of a
  canceled region ran again, and a canceled workflow kept stages that were `NOT_STARTED`. Such a jump is ignored now.
- **Milestones.** Two stages that waited for the same join, each in front of one of its branches, waited for good. One
  of them now starts. A stage that waited for an N-of-M join that was going to fail was skipped or not, depending on which
  message came first. It stays `NOT_STARTED`.
- **Canceled before the start.** A workflow that was canceled before it started could end with stages that were
  `NOT_STARTED`. They end `CANCELED` together with the workflow.
- **Reducers.** They read direct upstream stages only, and strict merging refused the values that they should combine. A
  value now also comes from the nearest earlier stage of a branch.
- **Settings made after a stage was built.** The store lost `stage.output_reducers = {...}`, and lost `concurrency_key` and
  `concurrency_limit` when they were set after `Workflow.create`. It keeps them now.
- **Fields without effect.** `cleanup_on_failure` and `finalizer_names` of a stage were never read or stored. Setting one
  now raises a `DeprecationWarning` that names the finalizer registry.
- **Signals.** `STABILIZE_SIGNAL_BUFFER_MAX` could be passed by signals that arrived together, and a signal for a stage that
  was just completing stayed in the buffer.
- **Instances.** `create_from_context` and `create_from_collection` built no stage when an earlier stage supplies the
  number. The instances are now created when the stage starts.
- **Limits.** A paused workflow gave its slot away. A stage could raise the `_max_recursion_depth` of its workflow. A
  launcher definition lost its `context`.

### Fixed: limited pipelines (#161, #162)

- When a workflow of a limited pipeline ended, the engine loaded the whole waiting line. It loads the workflows that start
  or leave the line.
- A workflow that waited on another queue table was not woken. A workflow that had never held a slot canceled the line when
  it ended.

### Changed: one format for all model servers (#175)

The LLM toolkit no longer has code, variables or examples for one vendor. A server is described by one address and one
key, `OPENAI_BASE_URL` and `OPENAI_API_KEY`, and has to offer `/chat/completions` in the OpenAI format, as most model
servers and gateways do. A `tools` call may still carry its arguments as text or as an object.

### Fixed: agents and progress events (#172)

- **Agent loop.** A killed worker made the loop start again, with all its tool calls. The conversation is stored after each
  model answer and each tool call, and the next run repeats at most the step that was interrupted.
- **Missing prompt.** `AgentLoopTask` without `prompt` or `messages` raised `ValueError`. It ends `TERMINAL` with a text that
  names the keys, as `LLMTask` does.
- **Progress.** `emit_progress` did not reach the event store, and `WorkflowStream.follow()` did not see what other
  processes stored.

### Fixed: a busy processor used its CPU time for waiting

Since 0.35.0, the poll loop did not pause while all workers were busy and a delayed message was due, such as a retry or
the next poll of a task. It took most of the CPU time of the process, and the handlers waited for it. In one test with
three processors in one process, 25 small workflows on PostgreSQL took 105 s. They take 21 s now.

### Fixed: operation on PostgreSQL (#170)

- **PgBouncer.** A pooler that drops the startup parameter `options` sent `schema=` into `public` without an error. The
  first use of the store or the queue checks where its tables lead and raises `EngineSchemaError` before it writes.
- **Health.** `is_healthy()` did not return when the server had stopped answering, and answered True on a standby and on a
  full disk.
- **Lost network paths.** A statement whose server has gone fails after about a minute. It took about fifteen.
- **Failed polls.** The processor waits longer after each failed poll, up to 5 s, and logs the traceback once.
- **Locks.** The lock of a limited pipeline follows `PoolOptions.lock_timeout`. It was always 30 s.
- **After an outage (#177, reported by pdfapi).** A pool finds a PostgreSQL server that has come back within about 5 s.
  The pauses between its attempts doubled up to 128 s, and a worker had no connection for that long. The new field
  `PoolOptions.reconnect_timeout` sets the length of one series of attempts, which is 10 s by default.
- **Speed next to the database.** 0.40.0 and 0.41.0 used more CPU time than 0.38.0 there. The engine measures the distance of
  each connection and sends `BEGIN` on its own when the server is near. In one local run the throughput was 1.07 times that
  of 0.38.0, and with 20 ms added it was that of 0.41.0.
- **HTTP connections.** `keep_alive` keeps at most 64 idle connections in a process, and closes those idle for over 30 s.

### Documentation (#163, #173)

- The README and the guides said more than the engine does. It has 28 of the 43 workflow patterns, a crash can make a task
  run again, and CI does not run each version of Python and PostgreSQL that was named.
  [Stability](https://stabilize.readthedocs.io/en/latest/guide/stability.html) lists the cases in which a task runs again.
- A new page describes what a task may use on its worker.
- Two complete programs in `stabilize prompt` lacked an import and failed as printed.
- The example `incident_commander` often stood still at its second approval, because its stand-in for the engineer missed a
  quick second request.
- The example `research_analyst` failed with `--chaos` when no model was configured, because its router could not count the
  passes in a separate worker process.
- The warning `ack(…): the lease was taken by another worker` also appeared when a jump had removed the message. It now
  names both causes.

### Not run for this release

- PostgreSQL 14. CI uses PostgreSQL 18, and the local runs used 16.
- Workers on several hosts, and a failover to a standby that lags behind. The runs with several workers used processes on
  one host.
- `ShellTask` with `ksh` or `fish`.
- The built-in tasks against a Docker daemon, an SSH server or a model server outside the test machine.

## [0.41.0] - 2026-12-24

An audit of the flow control, jump, loop, task, event and command line code found faults that the test
suite did not cover. They were reproduced on the published 0.40.0 unless the entry says otherwise, and
are fixed here (#147, #149 to #158). No schema change is needed and no message type is added. The upgrade
notes below list the behaviours that change.

### Fixed: circuit breakers (#155)

- **One workflow's failures stopped other workflows.** The guide promises one circuit breaker for each
  workflow and task type. The library that keeps the breakers ignored the workflow id, and all workflows
  of a process shared one breaker for each task type. With `MG_DATABASE_URL` set, all workers and all
  tenants shared it. Ten calls of a type with five failures in one workflow stopped that type everywhere
  for 30 s, and each refused delivery spent an attempt of a healthy task. The workflow id is now part of
  the key.

- **Breaker state ends with its workflow.** The engine writes a breaker to PostgreSQL from its first
  failure on and deletes it when the workflow completes. The first task of a type in a workflow opens one
  connection for its breaker when it succeeds, where 0.40.0 opened three.

### Fixed: starts, joins and recovery (#149)

- **A stage that lost a race at its start is started again.** When another transaction changed the
  stage row while `StartStage` claimed or planned it, 0.40.0 acknowledged the message. The stage then
  never started, or stayed RUNNING without a plan. The engine now reads the row again and repeats the
  start.

- **Milestones.** A stage gated by `milestone_ref_id` started at once in 0.40.0. It now stays
  NOT_STARTED until the milestone stage reaches `milestone_status`, and it is evaluated whenever that
  stage starts or completes. When the status can no longer be reached, the gated stage is skipped. In a
  workflow that is about to fail it is left as it is, and it can still start after the failed stage has been
  restarted (#158).
  `Workflow.create` refuses a milestone that can only start after the stage it gates.

- **Joins.** A multi-merge stage fired one time too many when a split had left out one of its
  upstreams. An N-of-M join that could no longer reach its threshold waited for
  `max_stage_wait_retries` attempts, one hour by default, and now ends as TERMINAL. A workflow was
  completed as CANCELED while a sibling branch still had a stage to start.

- **Late upstreams.** An upstream that completed after a multi-merge stage had completed started no run
  of it, and the workflow could complete without that run. The merge stage now runs once for each
  upstream that completes, and each run includes its before-stages and after-stages. A discriminator,
  N-of-M or multi-merge join among the children of a stage left the parent RUNNING for good when a
  slower branch ended after the join. A workflow canceled before the last run of a merge stage ended as
  SUCCEEDED and now ends as CANCELED.

- **A split that leaves out its own edge into a join.** When an OR-split did not choose its direct edge
  into a discriminator or N-of-M join, its completion conflicted with itself on every retry, and the
  workflow stayed RUNNING.

- **Halted branches.** A join can wait for a stage that sits behind a canceled one, or behind one that
  failed with `failPipeline: False`. When the last branch to complete led into that join, the workflow
  stayed RUNNING until a recovery sweep. The same happened after a restart in a workflow with another
  failed stage. Such a workflow now ends as soon as no other stage can run. A stage that failed with
  `failPipeline: False` ended the workflow as SUCCEEDED while another branch waited for a signal, and
  turned the result of a canceled workflow into SUCCEEDED. The workflow now waits for the signal, and a
  canceled one ends as CANCELED.

- **Added instances.** An instance that was added to a multi-instance stage while that stage was suspended
  or paused started only after the stage had completed. A stage that waited for the instance then waited
  for good. The instance now starts at once.

- **A canceled workflow with a stopped branch.** A workflow with a stopped stage that has
  `completeOtherBranchesThenFail` ends as TERMINAL, also when it is canceled. It ended as CANCELED when the
  cancellation of a stage came before that of the running stage it waits for (#158).

- **Stages that wait for a slot.** A stage in line for a `concurrency_key` slot, or for a slot of its
  `max_concurrency` group, may no longer be able to start because a stage it requires was canceled or was
  restarted. It kept its place, and each free slot was offered to it. The stages behind it then started only
  at their own check, up to 300 s later, and the workflow could stay RUNNING for good. The slot now goes to
  the next stage in line, and the workflow ends when no waiting stage can start. Recovery also ends
  workflows that 0.40.0 left in this state.

- **Deferred choice.** If the member that won the choice was skipped or never started, the choice is
  open again for the other members. In 0.40.0 none of them could start. When a workflow was canceled
  before an `on_complete` group had a winner, the cancellation could count as the last failure of the
  group, and the workflow ended as TERMINAL. It now ends as CANCELED.

- **A restarted winner keeps its win.** When the member that had won a deferred choice was restarted, 0.40.0
  took its win away. A sibling that was still running, or that started in that moment, could then win as
  well, and the stages behind both members ran. The win now stays with the restarted member. If it fails, is
  skipped or is canceled in that run, the choice is open again (#158).

- **A deferred choice that nobody won.** When a member of an `on_complete` group had failed and the last
  other member was then skipped, canceled, passed by a jump or unable to start, the failure was lost. The
  workflow could end as SUCCEEDED. A stage that waited for the group and for another branch ran, although
  nobody had won the choice. The member that failed last now ends as TERMINAL and the workflow fails, in
  whatever order the members end. If you gate a stage on such a group, for example a deployment on one of
  two approvals, check the workflows that ran with a disabled member.

- **Before, after and on-failure stages.** The parent ended while one of its after-stages was
  SUSPENDED, PAUSED or BUFFERED. The children of a failed parent kept running. A chain of children
  stopped behind one that ended as FAILED_CONTINUE. A child whose planning or completion raised an
  error left the parent RUNNING. A child that had not started when its parent or the workflow was canceled
  stayed NOT_STARTED, and is now CANCELED.

- **Recovery.** After a failed before-stage, or after the before-stages of a stage could not be planned,
  recovery ran the tasks of that stage. It now completes the stage instead. Recovery also applies the same readiness rule as a normal start, and continues with
  after-stages that had not started when the process died.

- **Conditions.** `stageEnabled` is evaluated on the context the tasks of the stage would receive,
  which includes the outputs of the ancestors. `and` and `or` stop at the first operand that decides
  the result, as in Python.

- **Slots with event sourcing.** With the events in the same SQLite database as the workflows, a stage with
  a `concurrency_key` never started and its workflow stayed RUNNING. On PostgreSQL a stage that waited for a
  slot was logged as RUNNING at each check.

- **A start message delivered twice.** A stage that waits for a `concurrency_key` slot checks again when its
  start message comes back. When a worker stalled past the lock of that message, a copy that was already
  processed could stay in the queue. The engine counted on that copy and sent no other message, so the stage
  waited until another slot was freed or recovery ran. The engine now ignores processed copies.

### Fixed: jumps and loops (#150)

- **A join on the path of a jump.** A backward jump did not reset a join between the target and the
  jumping stage, and the workflow did not end. A forward jump did not start the stages outside its path
  whose upstreams it had completed.

- **Nested loops.** An inner loop used up the iteration count of its outer loop, and in other
  arrangements it kept its own count from the previous pass. Each outer pass now gives the inner loop
  its full `max_iterations`, and `loop_iteration` in a condition is the count of that loop. Workflows
  that 0.40.0 stored inside a loop continue from the stored count.

- **Messages that a worker held during a jump or a restart.** Both delete the queued messages of the stages
  they reset, but 0.40.0 still accepted one that a second worker had already taken. A `SkipStage` from the pass
  before skipped the stage in the next pass. A `StartTask` started a task before its stage had started, and
  the stage then stayed RUNNING for good. Such a message now changes nothing. Because `StartTask` also names
  the generation of its task, an old one is dropped however late it arrives. A stage that 0.40.0 left with a
  task already run now runs all its tasks when it starts.

- **Jumps and multi-merge stages.** A jump back to a multi-merge stage ran it once for each of its
  upstreams, although they had not run again. It now runs once. A jump back to a stage before it runs it
  for the upstreams that complete again, and once if none does.

- **A mutex between two runs of a merge stage.** A multi-merge stage with a `mutex_key` kept the mutex while it
  waited for its next run. If one of its upstreams with the same key was restarted at that moment, the two
  waited for each other for good. The mutex is now released after each run.

- **Outputs of a stage that runs again.** While a stage ran again after a jump or a restart, a stage further
  behind it could start and found none of its outputs. It now gets those of the last complete run. The same
  applies to a stage that a worker had claimed before the jump and that starts after the worker has died.
  When the later run of a restarted stage or of a multi-merge stage was canceled, stopped or skipped, the outputs
  of the finished run were lost for good. They now stay available (#158).

- **A deferred choice that nobody won.** In an `on_complete` group whose members had all failed, a member that
  was restarted, or run again by a jump, was skipped whatever its new result was. The stages behind the group
  were skipped too, and the workflow ended as SUCCEEDED. The choice is now decided from the new result: the
  member wins if it completes, and the group fails again if it does not.

- **Values of an earlier pass.** A stage that ran again kept the values it had copied from its ancestors in
  the pass before, also when a split had now left the branch out that supplied them. These values are now
  removed, and a value that the stage itself declares for the same key applies again.

- **Before-stages of a stage that runs again.** A jump, a loop or a restart planned the before-stages of
  a stage once more for each pass. With a fixed `ref_id` the insert failed and the workflow stayed
  RUNNING. Without one, the second pass ran the setup twice and the third pass three times. Each pass
  now runs the stages planned in the first pass once, at every depth of nesting. On-failure stages of
  an earlier pass are removed, where 0.40.0 ran them again after the parent had succeeded.

- **Restarts.** A restarted multi-merge stage also ran for branches that a split had left out. When a
  workflow had ended while another stage was about to start, a restart did not start that stage and the
  workflow stayed RUNNING. The same happened after the restart of a stage whose upstream had not run and
  could not run any more. The workflow now ends again, and the log names the stage. A restart directly
  after a failure could meet the cancellation that the failed stage had sent to itself, and was canceled
  by it.

- **`max_iterations`.** A `repeat_until` loop whose condition never held ran its body
  `max_iterations + 1` times. It now runs it `max_iterations` times.

- **Loop bodies with their own graph.** `LoopBuilder` replaced the requisites that the stages of a body
  declared with a chain. It now keeps them, and chains only the stages that declare none.

- **Long chains and long histories.** A jump across more stages than Python's recursion limit failed.
  `_jump_history` grew by one entry per jump and now keeps the latest 100.

### Fixed: tasks (#151)

- **`ShellTask` placeholders inside quotes.** A value placed between single quotes in the command could
  end the quotes and run as shell code. The value is now quoted for the place in which it stands. The
  task fails when the shell has no way to quote it there, for example when a line of the value would end
  the here-document around it. Text that came from a value is no longer searched for placeholders.
  Bash evaluates a word as arithmetic in places such as `[[ {n} -gt 5 ]]`, `$(({n}))` and `${a[{n}]}`, and
  a value like `a[$(cmd)]` ran `cmd` there whatever its quotes were. These places now take a number only.

- **A task whose error could not be stored ran again and again.** This happened when the message held a
  NUL character or half of a surrogate pair, when `str()` of the exception failed, when its
  `error_code` was not an `ErrorCode`, or when its `context_update` could not be written as JSON. The
  failure is now stored and the task ends.

- **One signal passed two waits.** The second waiting task of a stage read the signal that the first had
  consumed. The signal's name and data are now removed when the next task starts.

- **Sub-workflows.** `sub_workflow_outputs` was empty unless the child kept an `outputs` map in its
  context. It now holds the outputs of the child's stages. The nesting depth counted the runs of the
  stage, so a loop around a sub-workflow failed after ten passes while real nesting had no limit.

- **`HighwayTask`.** A stage that ran again after a jump or in a loop received the result of its first
  run, and the second of two Highway stages in a row received the result of the first. Each run now
  submits its own Highway run, and a repeated delivery still sends the same idempotency key. Status
  408, 429 and 5xx and a dropped connection are asked again at the next poll. The task also works under
  `ProcessIsolatedTaskExecutor`, where it always failed.

- **Output that is not UTF-8.** `PythonTask`, `DockerTask` and `SSHTask` failed on it, and a NUL
  character in the output of any of them or of `ShellTask` ended the task on PostgreSQL. All four now
  replace such bytes by U+FFFD. `PythonTask` returns `RESULT` when it cuts long output. `HTTPTask` reads
  the charset in any letter case and falls back to UTF-8 for an unknown one.

- **`ProcessIsolatedTaskExecutor`.** A worker that died without a result was noticed only at the task
  timeout, and one that died while it sent its result kept the task waiting without a limit. Both are
  now reported within 2 seconds. A worker that froze while it sent its result also kept the task waiting
  without a limit. The task timeout now covers this case, and the worker process is killed (#157). A
  worker that did not exit after it had sent its result and ignored SIGTERM kept running. It is now
  killed after 15 seconds. A result or an exception that cannot be sent between processes is reported
  with its type and text.

- **Conflicts on a stage row.** `TransactionHelper` wrote the same stale object again for 3 to 31
  seconds. It now raises `ConcurrencyError` at once, and the caller reads the row again. The critical
  policy uses the `STABILIZE_ERROR_*` settings, which nothing read before.

- **Model calls.** `LLMTask` ended the workflow on the first 429, 503 or dropped connection. The engine
  now runs the task again, after the `Retry-After` seconds if the answer names them. `AgentLoopTask` does
  the same until it has called a tool. A 400 counted as transient for a task of your own that uses
  `LLMClient`, and is now permanent. Tools announce `list[str]`, `dict[str, Any]` and `int | None` by
  their JSON type instead of as strings.

- **`PythonTask` processes.** A timeout killed the script and left the processes it had started. The whole
  process group is now killed. A script may begin with `from __future__` imports.

- **`StageGraphBuilder.append`** raised `ValueError` on the second call for a graph. It now connects each
  stage to the one appended before it.

- **Smaller ones.** A `max` or `min` reducer returns null when every branch is null. A task registered
  under a built-in alias such as `shell` replaces the built-in one. A `retry_after` that is negative,
  infinite or not a number is ignored, and a longer one than a year is cut to a year. Merging list
  outputs no longer changes the lists of the upstream stages.

### Fixed: events, lifecycle, launcher and command line (#152)

- **The error of a failed task is kept.** `task.failed` always said "Task failed", `stage.failed` could
  say "Unknown error", and `task.retried` carried no error. The error is now on the task row and in the
  three events, and the monitor shows it.

- **Durable subscriptions.** A subscription stopped for good after ten failures. It now retries with a
  delay that grows to 60 seconds, delivers no event twice because a later one failed, and reads a
  backlog without a pause between the batches. Passing `max_errors` keeps the limit.

- **Replay and time travel.** A state rebuilt from a snapshot lost its start and end times. On SQLite
  a time with another UTC offset than the stored one selected the wrong events. A query was cut at
  100,000 events. Replaying changed the snapshot object it started from.

- **Replay shows what the store holds.** A stage that a jump, a restart or the next firing of a multi-merge
  had reset kept the status of its last run in a replay, because no event named the change. A join that no
  upstream could meet, a stage whose jump was refused and a canceled stage that had never run ended without
  `stage.failed` or `stage.canceled`, and a subscriber to these events did not hear of them. The engine now
  records `status.changed` for each change of a stage and the matching stage event for each end, and a
  replay applies both. The text of a refused jump is in `stage.failed`.

- **Actor and correlation id.** Both stayed on the worker's thread after a message. After a signal that named
  a user, later events on that thread could name this user as the actor and carry the id of the user's
  workflow, also for another workflow. Each message now starts with the actor `system` and its own workflow.

- **Events after a lock error.** When a transaction ran again because the database was locked or reported a
  deadlock, its `context.updated`, `outputs.updated` and `status.changed` events were lost.

- **Event bus.** Progress events of a tenant's task did not reach the streams of that tenant. The queue
  of a removed subscriber was kept for the life of the process. After a subscriber was replaced, events
  published to the old one went to the new one.

- **`LifecycleManager`.** `request_shutdown()` set a flag and ran nothing. It now runs the shutdown,
  `wait_for_shutdown()` returns after the callbacks have finished, and an interpreter that exits
  meanwhile waits for them.

- **Launcher.** Join, split, mutex, choice, milestone, concurrency, cancel region and reducer settings
  in a workflow file were stored in the context and had no effect. They are now set on the stage. An
  unknown join or split type raises `ValueError`.

- **Validation.** `Workflow.create_orchestration` applies the checks of `Workflow.create`, and an
  unknown `milestone_status` is refused. `SchemaValidator` accepts a list of types, refuses a boolean as
  a number, searches a `pattern` in the value as JSON Schema defines it, compares `multipleOf` in
  decimal arithmetic and handles `uniqueItems` for maps and lists. `enum`, `const` and `uniqueItems`
  treat `1` and `true` as different values, and null is refused when an `enum` or `const` does not hold it.

- **Command line.** `prune-signals`, `prune-processed`, `purge-workflows` and `purge-events` refused a URL
  with `?schema=`, and now work on that schema or on `MG_SCHEMA`. An `@` behind the path of a URL no longer
  changes the host, and a `+` in the query part stays a plus sign.

- **Monitor.** The prompt for a cancellation reason closed after 0.1 seconds, so `c` always answered
  "Cancellation aborted". It now waits for the reason, names the workflow and cancels it through the
  orchestrator, which also ends a workflow that waits for a signal. `--tenant` and `--all-tenants` did
  not work on a database in tenancy mode and now do. With `TERM` set to `xterm`, `screen`, `tmux` or
  `linux` the monitor ended at the start, because it asked for more colours than these terminals have.

- **`--all-tenants`.** On SQLite the maintenance commands ended with `TenantError` at the second tenant of
  a file, and now cover all tenants. On both databases `purge-events` missed a tenant whose workflows had
  been purged, reported "No tenant has rows" and kept the events. A SQLite file that lacks a column now
  names `create_tables=True` as the upgrade, where 0.40.0 named the PostgreSQL command `mg-up`.

- **Names.** A schema, table or tenant name that ends with a line break is refused. `SSHTask` refuses a
  host or a user that starts with `-`, which `ssh` would read as an option.

- **SQLite times.** Some statements asked SQLite 3.40 and older for a time that is off by the host's
  distance from UTC. This concerned default values and the update times of subscriptions.

### Faster (#153)

- **Reads per stage.** The number of stage rows the engine loads for one stage no longer grows with the
  workflow. The table gives the rows loaded per stage in a workflow of 100 stages, counted by
  `audit/evaluations/bench_workflow_size.py`. SQLite and PostgreSQL give the same counts.

  | Shape | 0.40.0 | 0.41.0 |
  |---|---|---|
  | 99 stages behind one stage | 113.9 | 14.9 |
  | 98 parallel stages between a first stage and a join | 119.7 | 22.7 |
  | a chain | 15.9 | 14.9 |

- **Joining outputs.** 0.40.0 compared each item of a list with all items before it when it joined the lists
  of two upstreams, and searched the graph once for each pair of ancestors. Both costs now grow in line with
  the number of items and stages.

- **The workflow row is locked for less time on PostgreSQL (#147).** When a workflow started, failed, was
  canceled or was unpaused, the engine updated its row first and then queued one message or wrote one
  stage at a time while it held the lock. The lock lasted longer with each stage, and on a database far
  from the workers other sessions waited for it. The row is now updated last. How long it stays locked no
  longer depends on the number of stages. A restart that opens an ended workflow again follows the same
  order.

### Upgrade notes

- **Workflows that waited may now end.** An N-of-M join that cannot be met ends its workflow as TERMINAL,
  and a stage behind a milestone that cannot be reached is SKIPPED. In 0.40.0 the first waited up to an
  hour and the second ran.

- **`max_iterations` on `repeat_until`.** The body runs once less than in 0.40.0 when the condition never
  holds. A loop with `max_iterations=1` runs its body once.

- **`failPipeline: False`.** A workflow with such a failed stage stays RUNNING while another branch is
  suspended or paused, and it ends as CANCELED when another of its stages was canceled. 0.40.0 reported
  SUCCEEDED in both cases.

- **A multi-merge stage may run more often.** Upstreams that end late now start a run of their own. A
  merge stage whose work must happen once needs an AND, OR or discriminator join. After a jump back to
  it, it runs less often than in 0.40.0, as described above.

- **A loop that read values of an earlier pass** from a branch the current pass does not run finds them
  absent. Pass such values on in `jump_context` or in the outputs of a stage that runs in each pass.

- **`before_stages()` is called once for a stage.** A builder that returned other stages in a later pass
  of a loop no longer gets that call. Read the values of the pass inside the before-stage.

- **`ShellTask` commands.** A command that relied on a value between quotes being read as shell code gets
  it as text now. Pass such code as the `command` itself.

- **Subscriptions without `max_errors`** are no longer disabled after ten errors.

- **Subscribers to stage events** receive `stage.failed`, `stage.skipped`, `stage.canceled` and
  `stage.completed` for stages that ended without an event in 0.40.0, and `status.changed` for stages that
  are reset. A stage that ends as CANCELED now sends `stage.canceled`, where 0.40.0 could send
  `stage.completed` with the status CANCELED.

- **A store of your own.** `retrieve_to_complete`, `retrieve_to_start` and `retrieve_sharing` have
  defaults that load everything, as 0.40.0 does. Override them if your store can decide from the statuses.

- **Tests of your own that patch `retrieve` or `get_upstream_stages`** may no longer see the calls of
  `CompleteWorkflow` and `StartStage`, which now use the methods above.

- **Breaker rows of 0.40.0** in `rc_circuit_breakers` have a task type alone as their key. They are no
  longer read and can be deleted once no 0.40.0 worker runs.

- **Mixed fleets.** 0.40.0 can be upgraded directly, and processors of 0.40.0 and 0.41.0 can share a queue. In
  CI one processor of each worked through 200 one-stage workflows on SQLite and 200 on PostgreSQL, and no task
  was lost or ran twice. While a 0.40.0 processor still handles messages, the faults listed above can still occur in the
  workflows it touches. CI also handed random workflows from one version to the other in the middle of a run.
  The few that ended wrongly also end that way when 0.40.0 runs them alone.

- **Workflows already in trouble under 0.40.0.** An N-of-M join that waits under 0.40.0 for a threshold it
  cannot reach keeps the rest of its wait after the upgrade, up to an hour by default, and then ends as
  TERMINAL. If 0.40.0 left a stage RUNNING although its tasks had ended or it could not be planned, run a
  recovery pass to complete it. A builder that calls `graph.append` twice with children it did not create through
  `create_synthetic` leaves its stage in this state under 0.40.0.

## [0.40.0] - 2026-12-11

FaultLine reported two faults on PostgreSQL. A handler that held a pooled connection took a second one
from the same pool, and a pool whose connections were all held this way stood still until the wait
timed out (#146). With the database 95 ms away a stage took about 10 s, because the engine made about
105 round trips for it (#117). Both were reproduced on the published 0.39.0 before they were fixed. No
schema change is needed and no message type is added, and 0.39.0 can be upgraded to 0.40.0 directly.
The upgrade notes below list the behaviours that change.

### Fixed

- **A thread uses one PostgreSQL connection (#146).** In 0.39.0 a thread inside `store.transaction()`
  took a second connection for several reads. The largest was the read of downstream stages at every
  stage completion. The others were the stage read in a jump, the check for signal storage, recovery's
  queue lookups, the upstream read of a join and a sub-workflow's existence check. The 0.39.0 test
  suite made 2,512 such borrows in 388 of its tests. When every connection of a pool was held by a thread
  waiting for a second one, nothing was returned until `acquire_timeout` ran out with `PoolTimeout`,
  and on a pool of one connection a chain did not complete. These reads now run on the connection the
  thread already holds. In CI a chain, a join, a failing task, a stage resumed by a signal and a
  cancelled workflow each ran to the end on a pool of one connection. The 2,886 tests that use
  PostgreSQL were also run with every pool cut to one connection, and no thread asked for a second
  one. The 13 that failed there test several threads inside transactions at the same moment, or a
  pool of a stated size, and need more than one connection for it.

- **About half the round trips to PostgreSQL (#117).** A transaction's `BEGIN`, its tenant arm and its
  first statement now travel in one round trip, through psycopg's pipeline mode. `retrieve_stage` and
  `retrieve` take one round trip each, where 0.39.0 took 6 and 5 in single mode and 7 and 6 in tenancy
  mode. The reads of upstream, downstream and synthetic stages and of ancestor outputs no longer pay
  for a `BEGIN` and a `COMMIT`. Claiming a message takes 2 round trips, down from 3. In CI one more
  stage in a chain cost between 47.5 and 49.5 round trips, measured directly and through a proxy that
  held each round trip for 10 ms. Published 0.39.0 took between 103 and 107 in the same pipelines. A one-stage workflow in
  tenancy mode took 62 round trips for its 7 messages, down from 155. With the database 95 ms away,
  50 round trips are about 4.8 s a stage. The statement counts in `docs/guide/query_budget.rst` did
  not rise.

- **A statement that follows a transaction ended behind the engine's back runs armed (#117).** This
  concerns code of your own that runs statements on a connection the engine armed for a tenant. In
  0.39.0, after a raw `COMMIT` or a psycopg `conn.transaction()` block, the next statement ran without
  the tenant setting. The engine now treats it as the first statement of a new transaction and arms
  it. The engine's own code ends its transactions with `commit()` and `rollback()`, which re-armed
  already.

- **A connection the arm refused stays refused (#117).** The arm refuses a connection that already
  carries a tenant setting the engine did not put there. In 0.39.0 the next statement on that
  connection ran without a second check. It is now refused again. When the arm travels with the first
  statement, the transaction is rolled back before the error is raised.

### Added

- **`STABILIZE_PG_PIPELINE`.** Set it to `0`, `false`, `no` or `off` and the engine sends each
  statement in a round trip of its own, as 0.39.0 does. It is on by default. With the
  database on the same host, three CI runs could not tell the two settings apart. Wall time a message
  was between 14 % lower and 2 % higher with it on, and CPU time between 1 % lower and 11 % higher.

### Changed

- **A read inside `store.transaction()` runs in that transaction on PostgreSQL (#146).** It returns
  what the transaction has written and not yet committed, as it always has on SQLite. In 0.39.0 it
  went through a second connection and returned committed rows only.

- **The SQL text of the loads (#117).** `retrieve_stage` and `retrieve` issue other SELECT statements
  than 0.39.0, which shows in `pg_stat_statements`. In CI a three-stage workflow issued the same
  statements other than SELECT as published 0.38.0, the same number of times.

### Upgrade notes

- **Reads after a failed statement.** A store or queue read made inside a transaction after one of its
  statements has failed raises psycopg's `InFailedSqlTransaction` at once. In 0.39.0 the read went
  through a second connection and succeeded when the pool had one free. A read whose own statement
  fails with a database error now fails the transaction it runs in.

- **Pipeline mode.** It needs psycopg 3.1 or later and libpq 14 or later. Without them the engine
  sends statements one by one. It does the same on a connection where `PoolOptions(configure=...)`
  set `isolation_level`, `read_only` or `deferrable`, and for a first statement that holds several
  statements in one string.

- **Poolers.** A pooler between the engine and PostgreSQL was not part of the tests. If yours does
  not pass pipelined statements through, set `STABILIZE_PG_PIPELINE=0`.

- **A store or queue class of your own.** One that overrides `_borrow` keeps its 0.39.0 behaviour for
  the reads above, because the engine's `_borrow` is what records the connection a thread holds.

- **Mixed fleets.** 0.40.0 writes the same rows and messages as 0.39.0, and processors of both can
  share a queue. In CI a published 0.34.6 processor and this release shared one queue and ran each
  workflow once. 0.39.0 beside 0.40.0 was not run.

## [0.39.0] - 2026-12-07

An audit of a consumer found that `MultiInstanceBuilder` could not limit how many instances run at
once (#142). Reading that path in the source turned up ten more faults in how stages and tasks wait
for capacity. FaultLine then reported that a loop over a stage that adds instances at run time ran
the instances of its earlier passes again (#144). Two more faults were found in CI while this
release was being tested (#143, #145). Each fault was reproduced on the published 0.38.0 before it
was fixed. No schema change is needed and no message type is added, and 0.38.0 can be upgraded to
0.39.0 directly. The upgrade notes below list the behaviours that change.

### Added

- **A limit on how many stages run at once (#142).** Stages of one workflow that share a
  `concurrency_key` hold at most `concurrency_limit` slots between them. A stage holds a slot while
  it is RUNNING, PAUSED, SUSPENDED or REDIRECT. A stage that finds no free slot stays NOT_STARTED
  with `_concurrency_waiting_since` in its context and one queued `StartStage`. When a holder leaves
  its slot the engine starts the stages that have waited longest. `Workflow` refuses a key whose
  stages disagree on the limit, a limit below 1 and a limit with no key.

- **`max_concurrency` on the four `MultiInstanceBuilder` constructors (#142).** The instances get the
  key `mi:<parent ref_id>` and that limit, and so does an instance added later by
  `add_multi_instance`. In CI, 18 instances with a limit of 6 never held more than 6 slots under two
  processors of 8 workers each, on SQLite and on PostgreSQL, and all 18 completed in under 10 s.

- **Bulkhead limits for any task type (#142).** `STABILIZE_BULKHEAD_<TYPE>_MAX_CONCURRENT` now works
  for a task type of your own as well as the built-in ones. Task types with no bulkhead of their
  own share the default one, which was fixed at 5 concurrent calls. `ResilienceConfig.default_bulkhead`
  and `STABILIZE_BULKHEAD_DEFAULT_MAX_CONCURRENT` set it. A value that is not an integer of 1 or more
  raises `ValueError` naming the variable.

- **`task_bulkhead_wait_seconds` (#142).** The engine records how long each task waited for a
  bulkhead slot, and logs a wait above 1 s at INFO with the bulkhead's name and limit.

- **`ResilienceConfig.circuit_window` and `STABILIZE_CIRCUIT_WINDOW` (#143).** The number of calls a
  circuit breaker looks at, 10 by default.

### Fixed

- **A stage blocked on a `mutex_key` starts when the holder completes (#142).** It was queued again
  every `retry_delay`, 15 s by default, and started up to 15 s after the holder had finished.

- **A task's timeout counts from when the task starts (#142).** It counted from the moment the task
  was handed to its bulkhead. A task that waited its whole timeout for a slot was cancelled without
  running and reported as timed out. Two 2 s tasks with a 3 s timeout behind a bulkhead of 1 ended
  SUCCEEDED and TERMINAL on 0.38.0, and both succeed now.

- **Waiting for a bulkhead slot no longer spends an attempt (#142).** A full bulkhead refused the
  task with an error that used one of its attempts. On 0.38.0 a task refused 10 times ended TERMINAL
  without having run once. A refused `RunTask` is now queued again 5 s later with its attempt count
  unchanged, and it writes no retry event. In CI a task refused 12 times over 60 s ran once and
  succeeded on its 13th delivery. A task that raises `TransientError` itself still stops after its
  attempts.

- **A task waiting for a bulkhead slot no longer holds a worker (#142).** A worker thread waited
  inside the bulkhead while the task had no slot. With a few slow tasks of one type the workers were
  all waiting and no other message was handled. While a bulkhead has no free slot the processor now
  leaves the `RunTask` messages of its task types in the queue and claims the rest. A worker that
  claimed one too many releases it with its attempt restored. With nothing saturated the claim
  statement is the 0.38.0 statement. Behind 2,000 queued `RunTask` messages of a skipped type a
  claim took 2 to 17 ms across CI runs, and 2 to 10 ms with nothing skipped.

- **A bulkhead refusal is not a failure for the circuit breaker (#142).** A refusal passed through
  the workflow's breaker as a failed call, and two of them opened it for 30 s. A call that was not
  started is now recorded as neither a failure nor a success.

- **A call cancelled by shutdown before it started is retried (#142).** A forced shutdown cancels
  the calls still queued in a bulkhead. The handler waiting on one marked its task TERMINAL although
  the task had not run.

- **A `StartStage` that arrives after its workflow has ended starts nothing (#142).** A delayed
  `StartStage` set its stage RUNNING with a `start_time` in a workflow that was already TERMINAL, and
  the stage was then CANCELED. The stage now stays NOT_STARTED.

- **`create_from_context` and `create_from_collection` keep their source (#142).** They set
  `count_from_context` and `collection_from_context` on the configuration and then replaced it.

- **The circuit breaker's window is 10 calls (#143).** `resilient-circuit` sizes the window by the
  denominator of the threshold, and the default `Fraction(5, 10)` reduces to 1/2. A breaker opened at
  one failure in its last two calls and refused that task type in that workflow for 30 s. It now
  opens when half of the last 10 calls failed, and `circuit_window` sets the 10. A threshold of one
  third opens the breaker at 4 failures in 10 calls, because a threshold that is not a whole number
  of failures rounds up.

- **A loop does not run the instances of its earlier passes again (#144).** An instance added by
  `add_multi_instance` requires only its parent. A jump back to the parent reset the instances of
  every earlier pass, and they started again beside the new ones when the parent completed. On
  0.38.0 four passes that each added 6 instances executed 6, 12, 18 and 24 instances, 60 in all. A jump
  now detaches them. The row keeps its status and outputs, loses its requisites, leaves the join and
  gets `_mi_detached`. One that has not completed ends SKIPPED. The join waits for the current
  pass, and the stage after it receives the outputs of the current pass. Instances built with the
  workflow run once in each pass as before.

- **Jumps issued by added instances are counted on the parent (#144).** The count was kept on the
  instance. Each pass adds new instances, and the count started at zero each time. It is now kept
  in the parent's `_mi_instance_jumps` and checked against `_max_jumps`.

- **A workflow completes when the last upstream of a fired join completes (#145).** A discriminator
  or N-of-M join starts before all its upstreams have completed. When a later upstream completed,
  the `StartStage` it sent to the join was queued again every `handler_retry_delay_seconds`. If the
  join had completed, nothing evaluated the workflow, which stayed RUNNING with every stage
  complete. If the join was still running, it was marked TERMINAL when `max_stage_wait_retries` ran
  out, and the workflow ended TERMINAL. With the defaults that is 240 retries 15 s apart. A
  `StartStage` for a stage that has already started is now answered from the stage's own status.

### Changed

- The refusal of `cancel_remaining=True` says that the engine cannot stop an instance that is
  already running when the threshold is reached.
- The flow control guide describes concurrency limits, loops over added instances and where a stage
  boundary belongs. The resilience guide describes what a full bulkhead does and what the circuit
  breaker counts.

### Upgrade notes

- **Mixed fleets and concurrency limits.** A 0.38.0 processor does not know the limit and starts a stage it
  is given. Upgrade every processor before a workflow uses `concurrency_limit` or `max_concurrency`. When a
  0.38.0 worker completes a holder, the waiting stage starts at its next check, which is at most 300 s
  later (`STABILIZE_STAGE_SLOT_RECHECK_MAX_S`). In CI it started 30 s after it was parked.

- **Circuit breaker.** With the default settings a breaker now opens when 5 of its last 10 calls failed,
  where 0.38.0 opened it at 1 failure in 2. After the cooldown one call decides. A success closes the
  breaker and a failure opens it for another cooldown. In 0.38.0 it took two calls after the cooldown to
  decide, and the second ran even when the first had failed. Breaker state in PostgreSQL is shared between
  processes, and a 0.38.0 worker applies its own rule to it. Upgrade every processor that shares
  `MG_DATABASE_URL` before relying on the new window.

- **Waiting for a bulkhead.** A task that cannot get a slot waits up to `STABILIZE_BULKHEAD_WAIT_S` (30) in
  the worker and is then queued again, for as long as the bulkhead stays full. `stageTimeoutMs` still
  bounds the stage from the moment it starts, and the wait counts toward it.

- **Bulkhead names.** A configured bulkhead name now matches a task type when both give the same name once
  upper-cased with every character outside A-Z and 0-9 replaced by `_`. A task type `fetch-page` uses the
  bulkhead configured for `fetch_page`, where 0.38.0 gave it the default one.

- **Claiming.** `STABILIZE_PROCESSOR_BULKHEAD_AWARE_CLAIM=0` restores 0.38.0 claiming. A queue class of
  your own keeps 0.38.0 claiming until it sets `skips_task_types` and accepts `skip` in `poll_many`.

- **Loops over added instances.** A workflow that detached earlier instances by hand before jumping back
  keeps working, because the engine leaves an instance with no requisites as it is. Code that read the
  outputs of earlier passes after the join now finds the current pass only. The earlier outputs stay on the
  detached stages.

## [0.38.0] - 2026-11-30

fingerpost-api, CI and PenPost probed 0.37.0 on the day it was published and reported what they
found. Each claim was reproduced on the published 0.37.0 before it was fixed (#132 to #137). Two more
faults turned up in CI while this release was being tested (#138, #139). No schema change is needed, and
0.37.0 can be upgraded to 0.38.0 directly. Four behaviours change, and the upgrade notes below list
them.

### Fixed

- **An OR-split that matches nothing starts no conditioned branch (#135).** When every condition was
  false, the engine started the first downstream stage the store returned, although that stage's own
  condition was false. It did the same when no condition could be evaluated. The conditioned branches
  are now all SKIPPED and the workflow carries on, as it already did for the branches a partial match
  leaves out. A downstream stage with no condition is still started.

- **A recovery pass no longer loads each live workflow on its own (#132).** A pass loaded every
  RUNNING and NOT_STARTED workflow in full twice, then asked the queue about each task and stage with
  one statement apiece. On PostgreSQL a pass over 300 waiting workflows took 4.7 s in CI, and PenPost
  measured 78 s for 10,000. A pass now reads a page of 500 workflows with a fixed number of statements
  and asks the queue once per page which executions, stages and tasks have a queued message. It loads
  a workflow on its own only when that page shows a message must be pushed.

- **`start()` polls before the first recovery pass has ended (#132).** With `recover_on_start` the
  processor ran the pass first and began polling when it finished. The pass now runs beside polling.

- **Delivery state no longer grows on threads that handle no message (#134).** A push from
  `Task.execute`, and a transaction that pushed from an application thread such as
  `Orchestrator.start`, added an entry to a per-thread list that only a processor thread ever cleared.
  The list grew for the life of the thread. The engine now records these only while a delivery is
  being handled on the thread.

- **A task lease lasts as long as its task (#136).** A lease was taken for 3600 s and never extended.
  A task that ran longer lost its lease while running, and a lease left by a worker that had stopped
  kept its task from running again for up to an hour. The holder now extends each lease every third of
  the TTL while the task runs, and the default TTL is 300 s. The skip of a `RunTask` whose lease is
  held is logged at INFO.

- **A stage typed `timer` waits (#137).** `noop` and `wait` each had a stage builder and `timer` had
  none. A stage of type `timer` with no task completed at once, and the stage after it ran early. The
  task guide already showed such a stage as a timer. `TimerStageBuilder` now gives it a `TimerTask`.

- **A SQLite queue lock and a task lease run from when they are written (#138).** `SqliteQueue` read
  the clock before a claim or a lock extension waited for the database's write lock. A claim that
  waited longer than `lock_duration` handed out a message whose lock had already ended, and the next
  poll delivered it again. A claim that had read a message as unlocked also took it after its holder's
  extension had landed. The lock now runs from the time the write executes, and a claim leaves a
  message whose lock is in force by then. `TaskLeaseManager` had the same fault on both backends and
  now reads the database's clock inside the statement. With the default 60 s lock it took a 30 s wait
  to show. The PostgreSQL queue already used `NOW()` in the statement.

- **The lock heartbeat renews every third of the lock duration (#139).** It renewed every half, and one
  renewal delayed by more than half the lock lost it. A renewal can now be two thirds of
  `lock_duration` late, 40 s with the default 60 s lock. `lock_heartbeat_interval_seconds` still
  overrides the interval.

- **Comments that promised what the code did not do (#133).** `stabilize.audit` listed cancel, pause
  and override events it does not write. A comment in the processor config named a
  `RunTaskHandler(task_lease=...)` argument that does not exist.

### Added

- **`TaskResult.suspend(wake_after=..., wake_signal=...)`.** The engine queues a wake for the stage in
  the transaction that stores it SUSPENDED. The task runs again with `_signal_name` equal to
  `wake_signal` and `_signal_data` equal to `{}`. A signal that resumes the stage first cancels the
  wake, and recovery re-issues a wake that is due and has no queued message.
- **`TaskLeaseManager.renew` and `TaskLeaseManager.close`.**
- **`stabilize.stages.builder.TimerStageBuilder`.**

### Changed

- The flow control guide states what `keepWaitingPipelines` does: with the default, `False`, a freed
  slot starts the waiting workflows that fit and cancels the others.

### Upgrade notes

- **OR-split.** A workflow that relied on the first branch running when no condition matched now runs
  no conditioned branch. Give the fallback stage no condition.
- **Timer stages.** A taskless stage of type `timer` now waits for `until` or `duration_seconds` and
  fails when it has neither. If you used `timer` as a label for an empty stage, change its type to
  `noop`.
- **Task lease.** The default `STABILIZE_TASK_LEASE_TTL_SECONDS` is 300, down from 3600. A 0.38.0
  worker times a lease by the database's clock and a 0.37.0 worker by its own. While both run, keep
  the workers' clocks within a few seconds of the database's.
- **`start()`.** Code that expects recovery to have finished when `start()` returns should call
  `processor.run_recovery()` first.
- **Mixed fleets.** A 0.37.0 processor delivers a wake as an ordinary signal: it does not drop a wake
  left by an earlier suspension, and it passes the engine's token to the task in `_signal_data`.
  Upgrade every processor before a task uses `wake_after`.

## [0.37.0] - 2026-11-30

Dynamic multi-instance stages (WCP-15) did not do what the pattern describes. A report listed six
defects, and each was reproduced on the published 0.36.0 before it was fixed (#131). The audit of the
fix found a seventh, in restart, which is also in 0.36.0. No schema change is needed, and 0.36.0 can be
upgraded to 0.37.0 directly.

### Fixed

- **A stage after the join waits for instances added at run time.** `create_dynamic` set
  `sync_on_complete` and no engine code read it. A join built for the initial instances did not require
  an instance added later, and the stage after it ran while that instance was still RUNNING. An added
  instance now joins the requisites of `<parent ref_id>_mi_join` in the transaction that stores it.

- **`create_dynamic` returns a join for any `initial_count`.** With `initial_count=0` it returned an
  empty list, and a later stage had nothing to wait on. It now returns the initial instances followed by
  the join, which requires the parent as well as the instances. With no instance added, the join runs
  when the parent completes.

- **An added instance starts while its parent is RUNNING.** It waited for the parent to complete, and
  the parent accepts instances only until it completes. No instance could be added while another one
  ran. The readiness check now lets an instance added at run time past one edge, the one to its own
  dynamic parent while that parent is RUNNING. An initial instance still starts when the parent
  completes, as do the instances of `create_fixed`.

- **`store_stage` writes the whole stage row.** For a stage that was already stored it wrote status,
  context, outputs and three times. A change to requisites, join or split settings, `mi_config`,
  milestone, mutex, cancel region, name, type or parent was dropped and the call returned normally, on
  SQLite and PostgreSQL. It is still one statement, under the same version check. No engine code
  changed these fields on a stored stage before this release.

- **A refused `AddMultiInstance` leaves a record.** A message for a completed parent, for a stage that
  is not dynamic and for a stage with no multi-instance configuration was logged at WARNING and left
  unmarked. The handler now writes `refusal`, `reason` and `instance_type` to the parent's context under
  `_mi_dynamic_refused`, logs at ERROR and marks the message processed, as it did for a missing builder.

- **A workflow completes after a restart of a stage whose later stages had already run.**
  `RestartStage` resets the stage and its synthetic stages. When the restarted stage completed, the
  stages after it were already complete, their `StartStage` messages were ignored, and the workflow
  stayed RUNNING. A `StartStage` that reaches a completed top-level stage of an unfinished workflow now
  has the workflow evaluated. The same rule completes a workflow in which an added instance finishes
  before its parent. `tests/test_dynamic_multi_instance_edges.py`.

### Added

- **`Orchestrator.add_multi_instance(execution_id, stage_id, instance_context)`.** It adds the instance
  in the calling thread and returns it once the instance, its place in the join and its `StartStage`
  message are committed. A planner can complete after its last call. When the stage cannot take an
  instance it raises `stabilize.errors.MultiInstanceRefusedError` with `refusal` set to
  `not_multi_instance`, `not_dynamic`, `parent_complete`, `no_builder` or `join_started`, and stores
  nothing. `join_started` is the answer after a restart of the parent, when the join has already run. Twelve
  calls from four threads against one parent stored twelve instances on both backends.
  `docs/guide/flow_control.rst`.

### Changed

- **One more engine context key.** `_mi_dynamic` is listed in `stabilize.models.stage.engine_keys`. It
  marks an instance that was added at run time.

### Upgrade note

`create_dynamic(initial_count=0)` now returns one stage, the join. Code that passed its result into the
workflow gains a `noop` stage named `<parent ref_id>_mi_join`. Code that ignored the result still has
no join.

An instance added under 0.37.0 starts before its parent completes. A workflow that relied on an added
instance reading the parent's final outputs has to pass those values in the instance context. An
instance that 0.36.0 added to a workflow still in flight carries no `_mi_dynamic` key and starts when
the parent completes.

For `create_dynamic(initial_count=N)` with N above zero, the join now requires the parent too. The join
of a workflow stored by 0.36.0 keeps the requisites it was stored with, and instances added to it after
the upgrade are added to that join.

A caller of `store_stage` that changed a field of a stored stage in memory and counted on the change
being dropped will now have it stored.

While workers on 0.36.0 still run beside workers on 0.37.0, an `AddMultiInstance` message that a 0.36.0
worker handles is added as before: outside the join, and started when the parent completes.
`Orchestrator.add_multi_instance` runs in the calling process and does not depend on which worker is
free.

## [0.36.0] - 2026-11-27

Six fixes from an audit of the HTTP task and the stage context after 0.35.0, an error code on a failed
HTTP request and kept connections for `HTTPTask`. Each defect was reproduced on the published 0.35.0,
and #119 and #122 are in 0.34.6 as well. No schema change is needed, and 0.34.6, 0.35.0 and 0.35.1 can
be upgraded to 0.36.0 directly.

### Fixed

- **A restarted HTTP or SSH stage uses the url, host and user it declared (#122).** When a stage is
  planned again after a restart, a jump or a loop, an ancestor's output replaces the stage's value for
  a key of the same name. Every `HTTPTask` outputs `url`, and a restarted HTTP stage downstream of
  another HTTP stage requested the upstream stage's URL. A restarted SSH stage downstream of another
  SSH stage connected to the upstream stage's `host` as its `user`. Both tasks now read these keys
  from the value the stage declared, as `headers` and `body` have been read since 0.35.0. The planner
  is unchanged, because loops rely on the ancestor's output for their variables.
  `docs/guide/data_flow.rst` said a key set on the stage always takes precedence, and now states the
  rule as it is. `tests/test_declared_context_on_replan.py`.

- **A deferred-choice member that finishes and then loses passes nothing downstream (#123).** With
  `deferredChoiceClaim: on_complete`, a member's outputs are stored when its task ends and the choice
  is settled two messages later. A member that finished and then lost was stored SKIPPED with its
  outputs, and the stage after the choice merged them with the winner's. Where both set a key, the
  member with the later `ref_id` won. A loser is now stored with empty outputs, at its own completion
  and when the winner prunes it. `tests/test_deferred_choice_loser_outputs.py`.

- **A restarted HTTP stage sends the request it declared (#119).** When a request ends in a status
  the stage does not accept, `HTTPTask` writes the response into the stage's context under `url`,
  `headers` and `body`, the keys the request is built from. A stage that was then restarted with
  `Orchestrator.restart`, or re-entered by a jump, sent the failed response's headers and body as its
  next request and lost the ones it declared. After a redirect it went to the redirect target. The
  engine now records what the response replaced under the engine key `_displaced_request` and puts
  the three keys back when the stage is reset. A key whose value was changed after the failure is left
  alone. The context of a failed stage reads as before until the reset.
  `tests/http_task/test_http_restart_request.py`.

- **A failure while HTTPTask reads the response is a result (#126).** A timeout while the body was
  read and a reply that was not HTTP left `HTTPTask.execute` as an exception. `continue_on_failure`
  did not apply, and the task's own `retries` did not cover a reply that was not HTTP. Both now end
  the task with a failed result. A body that ends before its `Content-Length` was returned as a
  success with the bytes that arrived. It is now a failure whose text names both lengths.

- **A connect-time SSRF refusal is not tried again (#125).** The peer check at connect time raises
  inside urllib, which wraps it, and the retry rule did not recognise the wrapped refusal. With
  `retries` set the task connected again for each retry. Each attempt was refused, and no request
  reached a blocked address. The refusal now ends the request at once.

- **A stage that succeeds after a restart shows no failure in its context (#124).** A reset cleared
  `exception` and left the `error` text of a failed result, and for `HTTPTask` the failed response
  under `status_code` and the `response_*` names. A reset now removes `error` for every task, and
  `HTTPTask` lists its response keys in `reset_context_keys`. Reset keys are found for a task named by
  its class path as well as by its registered name.

### Added

- **An error code beside HTTPTask's error text (#121).** A failed request writes `error_code` to the
  result's context beside `error`: `invalid_request`, `blocked_address`, `timeout`,
  `connection_failed`, `response_too_large`, `http_status` or `no_response`. The set is
  `stabilize.tasks.http.failure.ERROR_CODES`, and `docs/guide/tasks.rst` says when each is used. The
  error texts are unchanged. Webmail asked for it.

- **`HTTPTask` keeps connections to a host between requests when asked (#127).** A stage that sets
  `keep_alive` to true sends its request on an idle connection to the same host when there is one, and
  leaves the connection open for the next. It is off by default. A connection is kept only when the
  response was read to its end and its length is accounted for, and is checked for a close by the peer
  before it is used again. A GET, HEAD, PUT, DELETE or OPTIONS that fails on a kept connection before
  any response is sent once more on a new one, and a POST or PATCH is reported. The SSRF check runs
  for every new connection, and a connection made with `allow_private_urls` never serves a request
  without it. At most 8 idle connections are held for a host and one idle for more than 30 s is not
  used. Webmail asked for it: against its mail server a request took 80 ms at the median through
  `HTTPTask` and 3 ms on a kept connection. CI has no TLS server, and the gain there is unmeasured.
  `tests/http_task/test_http_keep_alive.py`, `docs/guide/tasks.rst`.

- **`Task.request_context_keys` (#119).** A task class lists the context keys it builds its request
  from. `HTTPTask` lists `url`, `headers` and `body`. The default is empty, and the context a failed
  result leaves behind is kept across a restart for such a task, as in 0.35.1.

### Changed

- **One more engine context key (#119).** `_displaced_request` is listed in
  `stabilize.models.stage.engine_keys`. It appears in the context of a stage whose HTTP task failed
  and is removed when the stage is reset.

### Upgrade note

A stage that failed under 0.35.1 or earlier carries no record. A restart of it under 0.36.0 behaves
as it did before the upgrade. A stage planned by 0.35.1 or earlier carries no digest for `url`, `host`
or `user`, and reads them from its context until it is planned again.

An HTTP stage that declared a `url` and relied on an ancestor's `url` output replacing it from the
second pass of a loop now keeps the declared one. Leave `url` out of the stage's context to take the
ancestor's output on every plan. The same holds for `host` and `user` of an SSH stage.

A task that read `error` from its stage's context to learn why its previous run failed no longer finds
it after a restart or a jump. Keep such state under a key of your own.

Code that called `HTTPTask.execute` and caught `TimeoutError` or `http.client.HTTPException` around
it now receives a failed result for those cases.

## [0.35.1] - 2026-11-26

One fix for a regression in 0.35.0. No schema change is needed, and 0.34.6 can be upgraded to 0.35.1
directly.

### Fixed

- **A header or body a task sets in `execute()` is sent again (#118).** In 0.35.0, an HTTP stage
  downstream of a stage that output `headers` or `body` dropped a value its own task wrote after
  planning. An `HTTPTask` subclass that added an `Authorization` header to a copy of the stage at
  execute time sent the request without it, where 0.34.6 sent it. Provenance reported it with a
  reproduction on the day of the release. The planner now records a SHA-256 digest of `headers` and
  `body` under the engine key `_planned_digests` when an ancestor output them, and `HTTPTask` sends a
  value that no longer matches its digest. A value left as the planner wrote it is treated as in
  0.35.0: the stage's declared value is sent, and a value that only an ancestor supplied is not (#106).
  `tests/http_task/test_http_execute_time_values.py`.

### Changed

- **One more engine context key (#118).** `_planned_digests` is listed in
  `stabilize.models.stage.engine_keys`. A consumer that builds its exclusion list from that module
  picks it up.

### Documentation

- **The 0.34 upgrade runbook names a prune step that can be run (#120).** It told every install to
  run `prune-processed` before `mg-up`. The command of 0.34.0 and later refuses a schema below 0.34,
  and releases below 0.33.0 have no such command. The runbook now says to prune with an installed
  0.33.x before installing the new release, and to go straight to `mg-up` from anything older. pdfapi
  reported it from an upgrade of a 0.21.1 schema.

### Upgrade note

A stage planned by 0.35.0 and run by 0.35.1 carries no digest. It behaves as on 0.35.0 until it is
planned again. A task that wrote to `_declared_values` to work around the defect keeps working and no
longer needs to.

## [0.35.0] - 2026-11-26

**Known defect, fixed in 0.35.1 (#118):** a header or body that a task sets in `execute()` is dropped
in a stage downstream of one that output `headers` or `body`. Code written for 0.34 that adds a request
header at execute time loses it on 0.35.0.

No schema change is needed to upgrade. `stabilize mg-up` adds one nullable column,
`queue_messages.locked_by`, which only a pool with a `worker_id` uses. A 0.34.6 process and a 0.35.0
process can share a queue. See `docs/guide/processor.rst` for the settings named below.

### Measured

Published 0.34.6 against this release on one CI machine, PostgreSQL 18 in tenancy mode, three runs of
`audit/evaluations/bench_processor.py`. A range is the spread across the runs.

| | 0.34.6 | 0.35.0 |
|---|---|---|
| 5 workflows a second for 30 s, 4 workers, 250 ms poll: p95 from start to task | 31.6 to 35.9 s | 0.09 to 0.18 s |
| One workflow on an idle processor, 100 ms poll: median from start to finish | 0.78 to 0.83 s | 0.17 to 0.34 s |
| Backlog of 500 workflows, 8 workers, 50 ms poll: completed per second | 4.3 to 6.2 | 4.4 to 7.9 |
| The same backlog with psycopg's C implementation (one run) | 10.4 | 15.1 |
| Commits that write, per one-stage workflow | 24 | 11 |
| Polls that return a message, per one-stage workflow | 7 | 1 |
| Statements on the synchronous path in tenancy mode: one stage, each further stage | 143, 98 | 115, 78 |
| `stop()` while PostgreSQL refuses connections: idle, and with a task running | 27.0 s, 61.1 s | 3.2 s, 3.5 s |

One process does not drain a backlog much faster than before. At 8 workers 0.34.6 was already limited by
the CPU time a message costs. A profile puts most of that in the database driver, at 21 round trips a
message on the synchronous path, and this release removes about a fifth of them. Two processes on one
tenant completed 8.2 to 13.5 workflows a second and four completed 11.1 to 24.6, with each task effect
present once. CI installs psycopg's pure-Python implementation, and the C implementation roughly doubled the
rate of both releases.

### Changed

- **The processor takes work when it is ready (#116, reported by Webmail).** The poll loop slept one
  `poll_frequency_ms` whenever the worker pool was full or the queue looked empty. Throughput therefore
  followed the poll interval, and 4 workers at 250 ms handled about 16 messages a second. It now polls when a handler
  finishes while the pool was full, and when a transaction in the same process that pushed a message
  commits. `poll_frequency_ms` remains the longest it waits. One poll claims a message for each free
  worker (`Queue.poll_many`), and the processor holds no lock while it polls.
  `tests/test_processor_wake.py`.

- **A handler's transaction acknowledges its message (#116).** Each message was polled, looked up in
  `processed_messages`, handled, and then acknowledged in a transaction of its own. The transaction that
  marks a message processed now also deletes its queue row, checked against the attempt it was delivered
  at. A first delivery is no longer looked up. The statement budget for a no-op stage on the synchronous
  path falls from 87 to 73, and from 67 to 57 for each extra stage. `tests/test_ack_in_transaction.py`,
  `tests/test_query_budget.py`.

- **A chain of messages runs on one worker (#116).** When a delivery commits one undelayed successor,
  the row is inserted already leased to that worker and the same thread handles it next. Each of the
  seven messages of a one-stage workflow used to wait for a poll, and now the workflow is polled once.
  `QueueProcessorConfig.continuation_hops` (16) bounds a chain, and `0` restores a poll per message.
  `process_one()` and `process_all()` are unchanged. `tests/test_continuation.py`.

- **Engine connections carry a 30 s `lock_timeout` (#116).** `PoolOptions` gains `lock_timeout`,
  `statement_timeout` and `idle_in_transaction_session_timeout`. Only `lock_timeout` has a default. A
  value you set for the same setting in `connect_kwargs["options"]` or in the connection string is kept,
  and `lock_timeout=None` restores the server default. A statement that waits longer fails with SQLSTATE
  55P03 and its message is redelivered. `tests/test_pool_timeouts.py`.

- **HTTPTask names its response outputs (#106, reported by Provenance).** The task writes
  `response_status`, `response_headers`, `response_body` and `response_body_json`. It keeps writing
  `status_code`, `headers`, `body` and `body_json` until 2.0.0. Stage contexts gain the engine key
  `_declared_values`, listed in `stabilize.models.stage.engine_keys`.

### Added

- **A cheap idle processor on PostgreSQL, opt-in (#116).** `PostgresQueue(wake_notify=True)` adds a
  `NOTIFY` to each push that leaves a message for a poll. `QueueProcessorConfig(idle_poll_ms=...)` opens a
  listening connection and stretches the idle poll to that interval while a notification the processor
  sends itself keeps arriving. Without that proof, or when a message turns up that nobody announced, the
  processor polls every `poll_frequency_ms` as before. `tests/test_wake_channel.py`.

- **Fast resume after a kill on PostgreSQL, opt-in (#116).** With `PoolOptions(worker_id=...)` a
  processor that starts releases the leases its predecessor held, once `pg_stat_activity` shows no
  session of another incarnation of that worker id. Without a worker id a killed process's messages wait
  for `lock_duration`, as before. `tests/test_worker_identity.py`.

- `Queue.poll_many`, `Queue.release`, `Queue.settle` and `Queue.push_claimed`, with defaults that keep a
  queue class written for 0.34 working.

### Fixed

- **A stop during a database outage is bounded (#116, reported by Webmail).** A borrow waited
  `acquire_timeout` (30 s) for a connection, and the poll did so while holding the lock that `stop()` and
  each finishing worker needed. On published 0.34.6, `stop()` during an outage took 27.0 s for an idle
  processor and 61.1 s with a task running. On a processor's own threads a borrow now gives up within 5 s
  of the stop, and waits 1 s at most once the processor is stopping.
  `audit/evaluations/probe_stop_during_outage.py`.

- **Recovery leaves a dead-lettered start alone (#116, reported by Webmail).** A workflow that was stored
  and never started was started again by the recovery sweep even while its `StartWorkflow` sat in the
  dead-letter table. Recovery now reports it as `dead_lettered`, and `replay_dlq` starts it.
  `tests/test_recovery_dead_letter_start.py`.

- **A task is not run again before the `scheduled_time` it returned (#116, reported by Webmail).**
  `TaskResult.running(scheduled_time=...)` was re-queued with the task's backoff alone. A task asking for
  3 s was run again after 1 s. The delay is now the later of the two.
  `tests/test_running_scheduled_time.py`.

- **An HTTP stage does not send an upstream response's headers or body (#106, reported by Provenance).**
  A stage's context is filled with its ancestors' outputs, and `headers` and `body` are both a response
  output and a request input. The request now takes them only when the stage declared them. The planner
  records the value a stage declared for a key an ancestor also outputs, and the request uses that
  record. A stage that is restarted or looped therefore still sends its own headers. The stage context
  follows the data-flow rule as before: on re-entry an ancestor's output replaces the value.
  `tests/http_task/test_http_upstream_keys.py`.

- **`examples/benchmark-overhead.py` reports storage cost apart from the engine's (#113, reported by
  Webmail).** It prints the SQLite journal mode and synchronous setting, the measured cost of one commit
  and one read in its directory, and the time spent in commits on a line of its own.

## [0.34.6] - 2026-11-24

### Fixed

- **A workflow is completed once (#111, reported by Webmail).** Each leaf stage that finishes sends its
  own `CompleteWorkflow`. Handlers on different workers read the workflow as RUNNING at the same moment
  and each completed it. A fan-out of 32 stages on ten workers recorded 7 to 10 `workflow.completed`
  events for one workflow, on SQLite and on PostgreSQL. A subscriber received that many completions, the
  workflow's `end_time` was written again by each handler, and `StartWaitingWorkflows` was queued once per
  handler. The workflow's final status was the same in every case.

  A workflow's status is now written against the status the handler read
  (`update_workflow_status(workflow, expected_status=...)`). The first handler to write wins, and the
  others get `ConcurrencyError`, read the workflow again and find it complete. The same guard covers starting,
  buffering, promoting from the waiting queue, terminating, restarting and resuming. Two deliveries of one
  `StartWorkflow` handled at once recorded two `workflow.started` events and queued each initial stage
  twice, and two stages resuming at once recorded two `workflow.resumed`. Each of the two now happens
  once.
  `tests/test_workflow_status_guard.py`.

- **Lifecycle events are appended inside the transaction that writes their state (#111).** The event
  sourcing guide has stated this since 0.27.0, and `CompleteTask` and `CompleteStage` have done it since
  0.19.0. `StartStage`, `StartTask`, `StartWorkflow`,
  `StartWaitingWorkflows` and `CancelStage` recorded their event after the commit that queued the next
  message, and `SkipStage` and `CompleteWorkflow` recorded theirs before the transaction opened. The next
  message could be handled before its cause was in the log. A failed append, or a process that stopped
  after the commit, lost `stage.started`, `task.started`, `workflow.started` or `stage.canceled` for good.
  A skip or a completion that rolled back left its event behind. Each of these events is now the last
  statement of the transaction that writes the state and queues the next message.
  `tests/test_event_transaction_order.py`.

- **A stage whose start was interrupted is planned, not skipped past (#111).** `StartStage` marks the
  stage RUNNING in one transaction, then plans it and queues its first task in a second. When the second
  did not commit (a transient database error is enough), the redelivered message was ignored because the
  stage was already RUNNING. The recovery sweep then queued `StartTask` directly, and the task ran with no
  upstream outputs in its context, no before-stages and no `stage.started`, because only the planner
  provides them. The sweep
  did so even while the claiming message was still queued. The stage now carries the id of the message
  that claimed it until its plan commits. A redelivery of that message resumes the plan. When that
  message has left the queue unprocessed, the recovery sweep re-issues `StartStage` and the stage is
  planned by it. A `StartStage` from another upstream that arrives while the claiming message is still
  queued is ignored as before. `tests/test_half_started_stage.py`.

- **Every way a workflow ends is in the event log (#111).** A workflow canceled before it started, one
  with no initial stages, and one purged or expired while waiting for a concurrency slot ended CANCELED
  or TERMINAL with no `workflow.canceled` or `workflow.failed`. They now record it in the transaction that
  writes the status. A waiting workflow that a user canceled keeps the user's name and reason. Before,
  the purge overwrote them with `system` and the purge reason. A workflow that expired while waiting is
  recorded with the expiry reason. `RestartStage` records the workflow's return to RUNNING as a
  `status.changed`. `tests/test_workflow_terminal_events.py`.

- **Replay names every stage (#111).** Replay took a stage's `ref_id`, `type` and `name` from the stage's
  first event. Since 0.34.0 that event is the `status.changed` of the claim, which carries none of them,
  and replay returned every stage unnamed. Replay now fills identity from any event that carries it, for
  tasks as well, and follows a workflow's `status.changed` events.

- **The duplicate filter's fill check costs the same at any size (#111, reported by Webmail).**
  `BloomDeduplicator.fill_ratio` counted the set bits by walking the whole array in Python, under the
  filter's lock, once for every message handled: 4.0 ms on the default 100,000-item filter. The filter
  now keeps the count as bits are set and `should_reset()` takes 0.2 microseconds. The value is the same
  exact ratio. `tests/test_bloom_dedup.py`.

- **`examples/benchmark-overhead.py` exits 0 (#111, reported by Webmail).** It stopped with "Missing
  http_0 in replay" because of the replay fault above. It also kept its databases at fixed paths in
  `/tmp` and now uses a temporary directory of its own. The examples test listed it as "a module of
  timing helpers" and never ran it, and it is now one of the examples that test runs.

### Added

- **An engine event appended outside a store transaction is a delivery defect (#111).** While a message
  is handled, an event with a source handler that is appended with no store transaction open on the
  thread, or an event held for a transaction the handler never opened, is reported the way a push
  outside a transaction is. It appears on `processor.delivery_defects`, in the log at ERROR and in
  `stabilize.delivery.defects`, and it raises `DeliveryContractError` under `STABILIZE_STRICT_DELIVERY=1`. Task
  progress events are not counted. The test suite fails any test in which one occurs.
- The stage context key `_claim_message`, registered in `stabilize.models.stage.engine_keys`. A stage
  holds it from its claim until its plan commits.

### Changed

- `StoreTransaction.update_workflow_status` takes a required keyword `expected_status`. The class is
  internal, but a store of your own that overrides it must accept the argument. `NoOpTransaction` accepts
  and ignores it.
- The default `WorkflowStore.transaction()` opens the same event scope as the SQLite and PostgreSQL
  stores. A store without transactions of its own now records the events it used to drop, and publishes
  them after its writes are flushed.
- With the event store on a separate database, an append that fails now fails the handler's transaction
  at the seven sites above and the message is retried. `CompleteTask` and `CompleteStage` have behaved
  this way since 0.19.0.

No schema change and no migration, and no event payload changed. Logs written by 0.34.5 and earlier keep
the order they were written in. The repository moved to
https://github.com/Stabilize-Software-Foundation/Stabilize.

## [0.34.5] - 2026-11-17

### Fixed

- **A timer handled after its due time fires (#110, reported by the procurement desk).** Before it
  runs a retryable task, the engine compares the time since the task started with the task's
  lifetime. A `TimerTask` reported `(due - armed) + 5 minutes` once armed and one hour before
  that. A timer handled later ended TERMINAL with "Task exceeded total timeout" and did not fire,
  and its stage and workflow ended TERMINAL with it. `TimerTask` and `WaitTask`, which is built on it,
  failed in three situations.
  - An engine outage longer than five minutes around the due time failed the workflows whose
    timers fell due in it.
  - A first run more than five minutes after the task started failed the timer at its due time
    with the engine running throughout, because the lifetime ran from the task's start and the
    allowance from arming.
  - A timer that waited more than an hour for its first run failed when that run came.

  `TimerTask` and `WaitTask` now have no lifetime (`NO_LIFETIME`, 36,500 days), and a timer handled
  late fires when it is handled. The limit on one `execute()` call is the one 0.34.4 had, and
  `grace` and `unarmed_timeout` apply to that call. `tests/test_late_handling.py`.

- **A sub-workflow or Highway run that finished before its timeout was noticed gives its own result
  (#110).** `SubWorkflowTask` with `sub_workflow_timeout_seconds` and `HighwayTask` failed with the
  timeout when the engine was down past the limit, although the child or the run had already
  finished. Both now look once in `on_timeout`. A finished child or run supplies the task's result,
  whether it succeeded or failed. A child still running is cancelled and the task ends TERMINAL as
  before. A Highway run that is still in progress, or that cannot be reached, ends TERMINAL as
  before. The Highway path was tested against a local HTTP stand-in for Highway's status endpoint,
  not against Highway.

### Documentation

- The task guide says that a retryable task's lifetime is wall-clock time and includes time the
  engine was not running, that `on_timeout` is where a task looks once more, that an exception
  other than `TransientError` ends the task TERMINAL, and that `scheduled_time` is a record while
  the delay comes from `get_backoff_period`.
- The flow-control guide and `stabilize prompt` say that the jump limit is counted on the stage that
  jumps and copied to its target. They said "per execution" and named `execution.context`.

No schema change and no migration. A `RetryableTask` of your own keeps its lifetime check as it
was.

## [0.34.4] - 2026-11-06

### Changed

- **The engine lints under every ruff rule and type-checks under a stricter mypy (#109).** `src/`
  passes ruff with `select = ["ALL"]`. The 36 disabled rules are listed with their reasons in
  `SPECS/109-strict-ruff-mypy.md`. `mypy --strict` runs with `warn_unreachable`, `truthy-bool`,
  `possibly-undefined` and `ignore-without-code`. The global missing-import ignore is gone and the two
  typing stubs it hid are dev dependencies. The 24 inline `type: ignore` comments are gone. Two
  `noqa: N818` remain on public exception names. Runtime behaviour that changed:
  - The monitor's timestamps are timezone-aware. Its JSON detail view carries the local UTC offset.
  - The `assert` statements in `logging`, `tracing`, `Orchestrator`, `PythonTask`, `ShellTask` and
    the redirect handler are explicit checks that survive `python -O`.
  - `EventStore.supports_commit_cursor()` is part of the store interface. It returns False unless
    the store overrides it, which the SQLite and PostgreSQL stores do. A custom event store is polled
    by sequence. On 0.34.3 it failed with AttributeError.
  - `TaskLeaseManager` refuses a store of the wrong backend class with a TypeError.
  - Errors raised inside exception handlers in the SSRF guard, the SQLite task writer and the shell
    timeout carry `from None` or their cause.
  - The handlers' lines on unexpected errors are written with `logger.exception` and keep the
    traceback they had.
  - Branches that guarded against `None` from store lookups that raise instead are removed.
  Exception types, the messages callers see and the public API are unchanged.
  `tests/test_event_store_contract.py`.

- **Lock-contention retry exhaustion logs at WARNING (#108, asked by Casebound).** When a handler
  transaction gives up after its retries on a deadlock, serialisation failure or `ConcurrencyError`,
  the line "gave up after 5 retries on lock contention: <handler>; the message is redelivered" is a
  WARNING, because the processor redelivers the message and a run cancel's own row locks are a normal
  cause. The error-handling path keeps CRITICAL and the dead-letter move keeps ERROR, which are the
  terminal outcomes. `tests/test_contention_log_level.py`.

## [0.34.3] - 2026-11-03

### Fixed

- **A persistent signal handled while its stage suspends on another worker is delivered, not
  stranded (#107, reported by Casebound).** The signal handler decided to buffer from a stage status
  read outside any transaction and inserted the `workflow_signals` row without re-checking; the
  suspend path consumed only rows already committed. With two workers the two could interleave so
  that the row landed unconsumed on a SUSPENDED stage, where only a recovery sweep would find it, and
  the sweep is off unless `recovery_interval_seconds` is set. Both paths now take the stage row lock
  inside their transactions (`StoreTransaction.lock_stage`, `SELECT ... FOR UPDATE` on PostgreSQL, a
  read inside `BEGIN IMMEDIATE` on SQLite); the buffer path re-reads the status under the lock and,
  when the stage is already SUSPENDED, stores the row and pushes the `SignalStage` that delivers it
  in the same transaction. `tests/test_signal_suspend_race.py` reproduces the interleaving
  deterministically on both backends.

## [0.34.2] - 2026-10-31

### Fixed

- **An unmigrated database is refused with the instruction, not a relation name (#105).** On a
  database built by a release before 0.34.0, or never migrated, the first statement of every
  engine transaction failed with psycopg's `relation "stabilize_tenancy" does not exist`. It now
  raises `TenancyModeError`: "stabilize_tenancy does not exist in this schema; the database was
  built by a release before 0.34.0 or never migrated: stop every engine process and run stabilize
  mg-up". `tests/test_mg_up_engine_tables.py`.
- **The upgrade tests run.** The suite's guard for published old runners asked the CLI for
  `--version`, a flag no release has, so the ten tests that upgrade databases built by published
  0.33.1 and 0.32.1 had never run and reported "skipped". The guard now reads the version and the
  import location from the runner's own interpreter. With `STABILIZE_OLD_RUNNERS` provided those
  ten tests ran against the published wheels for the first time and found the defect above.
  `tests/test_gate_hygiene.py`.
- **The engine checks the bodies of its PostgreSQL functions (#105, Casebound's caveat).** The
  first-use schema check compared `stabilize_tenant_fence()` and `stabilize_is_table_owner(regclass)`
  by presence only. It now reads `pg_proc` and refuses, naming the function and the remedy, when the
  body differs from what mg-tenancy or the tenant_key migration installs, when the function is
  SECURITY DEFINER, or when it lacks `SET search_path = pg_catalog, pg_temp`. In tenancy mode both
  functions are required; in single-tenant mode the owner function is checked if present. SQLite is
  not covered. `tests/test_function_bodies.py`.

### Added

- **`stabilize --version`** prints `stabilize <version>` and exits 0. `tests/test_cli_version.py`.

## [0.34.1] - 2026-10-31

### Fixed

- **A missing workflow is a `StabilizeError` (#104).** The stores raised their own
  `WorkflowNotFoundError`, a plain `Exception` subclass defined in the persistence package
  since the first release, while `stabilize.errors.WorkflowNotFoundError`, the class the
  error-handling guide documents, was never raised. `except stabilize.StabilizeError` around a
  store call therefore missed it. The persistence package now re-exports the `stabilize.errors`
  class, which takes the execution id positionally and keeps the message
  `Execution not found: <id>`, so both import paths name one class and the documented
  hierarchy is the real one. `tests/test_error_hierarchy.py`. Found from a consumer's report;
  present in every earlier release.

## [0.34.0] - 2026-10-31

The multi-tenant release (#103). It also carries everything prepared for 0.33.3, which was
never published: the fixes for #97, #98 and #99 and the pool features Casebound asked for
(#100, #101). **Stop every engine process, run `stabilize mg-up` once, then start them
again.** Installs that 0.33.2 refused, because stabilize's tables share a schema with the
host's own migretti history, now upgrade with no change to the command.

### Added

- **A tenant key on every engine row.** `mg-up` adds `stabilize_tenant TEXT NOT NULL
  DEFAULT ''` to the 12 engine tables. The column is metadata-only to add and costs no
  rewrite. SQLite files get the same column the first time 0.34 opens them, in every
  engine-shaped table including custom queue tables and their `_dlq` siblings.
- **A tenancy-mode record, `stabilize_tenancy`.** One row, seeded `single` by `mg-up`.
  The store and queue read it on the first connection they borrow and again at most
  every 5 s. The event store reads it when constructed. Engine work is refused when the
  table is absent, has no row, has row-level security enabled, or cannot be read by the
  role. The refusal names the remedy in each case. Constructing a store or queue still
  borrows no connection, which keeps `on_borrow` hooks out of start-up. **Grant the
  runtime role `SELECT ON stabilize_tenancy`.** `mg-check-grants` now reports that grant
  and treats the table as required. Policies never go on this table.
- **`tenant=` on `PostgresWorkflowStore`, `PostgresQueue`, `PostgresEventStore`,
  `SqliteWorkflowStore`, `SqliteQueue` and `SqliteEventStore`.** A tenant is 1 to 64
  characters from `A-Z a-z 0-9 . : -`, or `''` for a single-tenant install. `None` is
  refused. A schema in single-tenant mode refuses a named tenant. `QueueProcessor`,
  `Orchestrator` and `store.transaction(queue)` refuse parts built with different
  tenants.
- **`PoolOptions.tenant_setting` and `PoolOptions.audit_key`.** Both are part of the
  pool key. `tenant_setting` must be a custom GUC such as `app.current_tenant`, never
  in the `stabilize.` class.
- **`PostgresEventStore` honours `schema=`.** Its pool options go through
  `with_schema`, and event writes land in the target schema under the same pool hooks
  as the store's. `create_tables=True` creates the mode table and the tenant column
  too, and `setup_ddl()` prints the same DDL.
- **`stabilize_is_table_owner(regclass)`**, created by `mg-up`: STABLE, SECURITY
  INVOKER, for host policies that let the table owner act across tenants.
- **`stabilize mg-tenancy enable | disable | status`.** Switches a schema, or a SQLite
  file, between single-tenant and tenancy mode. A switch needs every shipped migration
  applied and zero rows in every engine table, including custom queue tables found by
  shape or named with `--queue-table`. The command takes mg-up's lock and changes
  nothing when a precondition fails. Stop every engine process before running it. In
  tenancy mode the engine refuses parts built without a tenant.
- **Every engine statement carries the tenant.** Inserts stamp `stabilize_tenant`.
  Every read, update and delete filters on it, on both backends, including subqueries,
  the queue poll, the dead-letter moves, signals, claims, leases, processed-message
  marks, events, snapshots and subscriptions. In tenancy mode a store, queue or event
  store built for one tenant observes none of another tenant's rows through any public
  operation. An upsert that collides with a row the caller cannot see, or that another
  tenant owns, raises `TenantMismatchError`.
- **`stabilize monitor --tenant NAME` and `--all-tenants`.** In tenancy mode one of them
  is required. In single-tenant mode the monitor shows the install's own rows.
- **The fence.** The engine sets `stabilize.tenant` on every transaction with
  `set_config(..., true)`, re-arms it after a commit or rollback inside a borrow, refuses
  a connection that already carries the setting, and refuses autocommit connections.
  `mg-tenancy enable` installs the trigger `stabilize_tenant_fence` on every engine
  table (SQLSTATE `ST001` for an unset tenant, `ST002` for a mismatch, `ST003` for `'*'`
  from a non-owner), the constraint `stabilize_tenant_nonempty`, and drops the `''`
  default; `disable` removes them. `enable` refuses `FORCE ROW LEVEL SECURITY` on an
  engine table and a database or role that presets `stabilize.tenant`. With
  `PoolOptions(tenant_setting=...)` the engine also sets the host's own setting per
  transaction and refuses a foreign value found on the connection. The arm is one
  statement that also reads the mode record. In tenancy mode it costs one statement per
  engine transaction. In single-tenant mode without a `tenant_setting` the engine skips
  it and re-reads the mode record at most every 5 s.
- **A processor that meets the fence stops.** When a statement is refused with `ST001`,
  or a NOT NULL or CHECK violation on the tenant column, the `QueueProcessor` records the
  `TenancyModeChanged` fault, stops polling, lets in-flight handlers finish, and leaves
  the message it was handling unacked and unrescheduled for a process built for the new
  mode. `processor.fault` holds the error and `start()` refuses afterwards. Handlers
  re-raise tenancy errors before classifying anything as transient or permanent.
- **The SQLite fence.** In tenancy mode every engine table in a file carries triggers:
  an insert with an empty tenant aborts with `ST001`, and an insert, update or delete
  whose row tenant differs from `stabilize_tenant()` aborts with `ST002`.
  `stabilize_tenant()` is a function the `ConnectionManager` registers on every
  connection it opens, returning the tenant the process bound to that file. A process
  binds one tenant per SQLite file; a second tenant on the same file is refused with
  `TenantError` (`:memory:` is exempt). A connection the engine did not open, the
  `sqlite3` shell included, cannot write to a tenancy-mode file except to drop the
  triggers.
- **A first-use schema check.** On its first statement a PostgreSQL store, queue or
  event store reads the catalog of the tables it uses and refuses with
  `EngineSchemaError` when the tenant column is missing, nullable, not `text`, or has a
  default that does not match the mode, when a listed column is missing, or when the
  fence trigger or CHECK is missing in tenancy mode. The message is the DDL to run. The
  SQLite parts make the same check when constructed, and put a missing fence trigger back
  themselves, because the engine owns SQLite DDL. A part whose check failed refuses every
  later statement with the same error.
- **Tenant indexes.** `mg-up` adds `(stabilize_tenant, deliver_at, locked_until,
  attempts)` and `(stabilize_tenant, attempts)` on the queue, `(stabilize_tenant,
  pipeline_config_id, status)` and `(stabilize_tenant, status)` on workflows,
  `(stabilize_tenant, status, id)` on stages, `(stabilize_tenant, sequence)` and a
  commit-order index on events, and an expression index on the queue payload's
  `pipeline_config_id`.
- **Tenants no longer share admission locks.** Under a tenant the per-config admission
  lock is keyed on `hashtextextended('admission' || tenant || key)`. Two tenants with
  the same `pipeline_config_id` therefore do not wait on each other. The `''` tenant
  keeps the two-integer key, which still excludes a 0.33 process from a 0.34 one.
- **`Workflow.tenant`**, set from the row by both stores. Under a tenant every workflow,
  stage and task id must be a 26-character ULID. `store()` refuses other ids with
  `ValueError`, which keeps caller-chosen ids from colliding across tenants.
- **`stabilize.current_tenant()`** returns the tenant of the store whose handler or task
  is running on the current thread, and `''` outside one.
- **Each processor owns its deduplicator.** Two `QueueProcessor` instances never share a
  bloom filter. `processor.deduplicator` exposes the filter, and the module-level
  `get_deduplicator()` stays for callers outside a processor.
- **`Event.tenant`.** An event store stamps its tenant on every event it appends and
  refuses one that names another tenant. A processor refuses a global event recorder
  whose store belongs to another tenant.
- **Durable subscription names are per tenant.** Under a tenant the store keeps the id
  as the tenant, a unit separator and the name, and callers see names only. Names are at
  most 100 characters and carry no control characters. Two tenants can both own a
  subscription called `projector`.
- **`stabilize mg-queue-table NAME`** creates `NAME` and `NAME_dlq` with the shape of the
  built-in queue tables and, in tenancy mode, the fence, the CHECK and no default on the
  tenant column. Running it twice changes nothing the second time.
- **Tenant flags on the maintenance commands.** `prune-processed`, `purge-workflows` and
  `prune-signals` take `--tenant NAME` or `--all-tenants`. In tenancy mode one of them is
  required. `--all-tenants` runs the command once per tenant that has rows.
  `create_repository()`, `create_queue()` and the other factories take `tenant=`.
- **`Orchestrator.get_instance()` is deprecated** and refused with `TenantError` while
  the orchestrator's store carries a tenant. A process-global orchestrator cannot serve
  several tenants. Pass it to the task explicitly.
- **Engine connections name themselves.** Unless the DSN or `connect_kwargs` sets
  `application_name`, every engine pool connects as `stabilize/<version> <hostname>`.
  `pg_stat_activity` then tells the engine's sessions from the host's.
- **INVALID indexes are refused by `mg-up`** before anything is applied, naming the
  `REINDEX INDEX` to run. A failed `CREATE INDEX CONCURRENTLY` leaves such an index
  behind, and the planner cannot use it. The engine logs a warning for one at first use
  and carries on.
- **`PostgresEventStore(create_tables=True)` creates only absent tables.** A table that is
  present in the wrong shape is never altered. The first-use schema check refuses it with
  the DDL to run.
- **Upgrade runbooks** in the persistence guide for a single-tenant upgrade, a fresh
  install with tenants, and a host that owns its DDL.
- **`TimerTask`**, a durable timer. The stage context names either `until` (ISO 8601 with
  an offset, or epoch seconds) or `duration_seconds`. The first execution records
  `_timer_armed_at` and `_timer_due_at` and asks to run again at the due time; the
  execution at or after the due time succeeds. The due time is absolute: a pause does not
  move it. The task's lifetime is the timer's length plus five minutes. Registered as
  `TimerTask` and `timer`. `WaitTask` is built on it and keeps `waitTime`,
  `waitStartTime` and `waitedSeconds`.
- **`TaskResult.scheduled_time`** lets a RUNNING result name the epoch millisecond it
  wants to run again at. `process_result` copies it into `stage.scheduled_time`, and
  both backends' stage updates write that column. `TaskResult.running()` and the builder
  take it.
- **`Queue.next_ready_in()`** returns the seconds until the earliest message the consumer
  can poll, 0 when one is ready, and None when nothing is pending. Leased rows and rows
  at `max_attempts` are left out. Custom queues inherit a size-based default.
- **`process_all(raise_on_error=False)`** logs a handler error, reschedules the message
  and carries on. `processor.last_drain` reports how many messages the last drain
  processed, how many handler errors it met, and why it stopped (`empty`, `timeout`,
  `next_ready_beyond_budget`, `error`).
- **Paused time is not task lifetime.** `PauseTask` records `_paused_at`, `ResumeStage`
  adds the interval to `_paused_ms`, and the RunTask lifetime and stage-timeout checks
  subtract it for every `RetryableTask`.
- **`StoreTransaction.try_lock_recovery(key)`**, `buffered_ids(config, queue_table=)`,
  `Queue.has_pending_message_for_config()` and `Queue.dead_letter_moved_at_ms()`;
  `RecoveryResult.status` gains `locked`, `dead_lettered` and `dead_letter_stale`.
- **Signals inside their transactions.** `StoreTransaction.consume_signal()`,
  `buffer_signal(..., consumed=, user=, persistent=)` and `discard_signals()` run on the
  transaction's own connection. `TransactionHelper.execute_atomic(within=)` hands a
  callable the open transaction before the stage write. `SignalStage.signal_row_id` names
  a stored row. `WorkflowStore.pending_signals()` lists a stage's unconsumed rows.
  `workflow_signals` gains `signal_user` and `persistent`, added by migration
  `01M68J0WB7ASSYV0JQYBA2KAQM_signal_delivery.sql` on PostgreSQL and SQLite migration 9.
- **Recovery delivers buffered signals.** A `SUSPENDED` stage with an unconsumed signal
  row and no queued message gets a `SignalStage` naming the oldest row.
- **Stage queries across workflows.** `StageCriteria` (in `stabilize.persistence.store`)
  filters stages by status, type, `ref_id`, the workflow's application or id, start, end
  and scheduled time windows that match only stages with the time set, and top-level
  context keys. `WorkflowStore.retrieve_stages()` returns one page, newest id first, and
  `after_id` continues below the last id of the previous page. `count_stages()` counts the
  matches. Both are implemented on PostgreSQL and SQLite. A store without them raises
  `NotImplementedError`.
  `supported_criteria()` names the honoured fields. Each returned stage carries its tasks
  and a summary of its workflow. A status page on PostgreSQL is served by
  `idx_stages_tenant_status_id`.
- **`stabilize.errors.is_store_unavailable`**, the one predicate for "the store, not the
  data, failed": connection loss, pool exhaustion, SQLSTATE classes 08 and 58, 53300,
  57P01 to 57P03, 25006, 08007, 40003 and 0A000, `OperationalError`, `InterfaceError`
  and pool timeouts by class, `ConcurrencyError`. `STABILIZE_RETRY_ON_SHUTDOWN=1` makes
  57P01, 57P02 and 57014 transient for tasks.
- **The store-retry budget.** `queue_messages` and `queue_messages_dlq` gain `store_retries`
  and `store_retry_since`, added by migration `01M68PK3W1DW3T8GZ3YKE3SVSJ_redelivery_budget.sql`
  on PostgreSQL and on open by SQLite, custom queue tables included.
  `Queue.reschedule(..., store_unavailable=True)` spends that budget. `PostgresQueue` and
  `SqliteQueue` take `store_retry_budget`, 30 minutes by default. `Message.store_retries` is
  delivery metadata. The processor doubles `retry_delay` per store failure, capped at five
  minutes.
- **The definition version and hash.** `pipeline_executions` gains `pipeline_config_version`,
  `pipeline_config_sha256` and `pipeline_config_hash_alg`, with the index
  `idx_executions_tenant_config_version` (migration `01M68P99JK1H6MC1W6RZ0SNHH0_definition_version.sql`, SQLite
  migration 10). `WorkflowLauncher.start` and `Workflow.create(pipeline_config=...)` record the
  definition's version label and the SHA-256 of its canonical form,
  `stabilize-canonical-json/1` (`stabilize.definition_hash`). A definition the canonical form
  cannot express is stored with no digest and a warning. `WorkflowCriteria.pipeline_config_version`
  filters the three listings; `WorkflowStore.supported_workflow_criteria()` names the honoured
  fields.
- **Listing cursors.** `WorkflowCriteria.after` continues a listing below the opaque cursor
  `WorkflowCriteria.cursor_after(workflow)`; `include_unstarted=True` keeps runs with no
  `start_time` inside a time window. `create_repository(..., schema=, options=)` and
  `create_queue(..., schema=, options=, store_retry_budget=)` reach the PostgreSQL classes'
  arguments.
- **`WorkflowStore.claim_message()`** records a processed message in one statement and tells
  the caller whether it was the one that inserted it. `MultiInstanceConfig.instance_type` names
  the type dynamic instances are created with.
- **Metrics that exist.** `configure_metrics()` installs `OpenTelemetryMetricsProvider` when
  OpenTelemetry is importable (meter `stabilize`, the application's MeterProvider). The engine
  emits `workflow_count`, `workflow_duration_seconds`, `stage_duration_seconds` and
  `task_duration_seconds`; the processor samples `queue_depth`, `queue_lag_seconds` and
  `active_workflows` every `metrics_sample_interval_seconds` (30 by default) through
  `QueueProcessor.sample_metrics()`, `Queue.oldest_ready_age_seconds()` and
  `WorkflowStore.count_active_workflows()`. A bound tenant becomes the `tenant` tag.
- **`Queue.counts()`** returns the pending, processing and stuck messages of the queue's table,
  tenant-scoped unless asked for every tenant.
- **`stabilize_updated_at`** on the three execution tables and **`created_at_ms`** on
  `pipeline_executions`, added by migration `01M68FGEZVQR6KPAMW6P5N8B0E_recovery_activity.sql`
  on PostgreSQL and SQLite migration 8, with the trigger function
  `stabilize_touch_updated_at()`. The models expose both. A host that owns its DDL applies
  the migration file before its 0.34.0 processors start.
- **`STABILIZE_RECOVER_ON_START`, `STABILIZE_RECOVERY_INTERVAL_SECONDS`,
  `STABILIZE_RECOVERY_MAX_AGE_HOURS` and `STABILIZE_RECOVERY_APPLICATION`** reach
  `HandlerConfig` and `QueueProcessorConfig.from_handler_config`. `run_recovery(strict=True)`
  raises `RecoveryError` instead of logging it, and `processor.last_recovery` reports the
  sweep's counts per outcome, `stale` included.
- **`stabilize.models.stage.definition`**: `stage_to_definition()` and `stage_from_definition()`
  convert a stage to and from the JSON shape a sub-workflow configuration carries in a
  stage context. `SubWorkflowTask` accepts those dictionaries or `StageExecution` objects.
- **`stabilize.tasks.handles.current_engine()`** returns the store and queue of the
  processor running the task, bound for the task's execution and its hooks;
  `bind_engine(store, queue)` binds them in tests. `StoreTransaction.store_workflow()`
  inserts a workflow with its stages inside a transaction on both backends.
- **`SkipStage(pruned=True)`**, `deferredChoiceClaim` (`on_start` | `on_complete`), the
  `_deferred_choice_failed` engine key, `StoreTransaction.count_claims(execution_id, prefix)`,
  and the SUSPENDED→SKIPPED and PAUSED→SKIPPED transitions.
- **`task_executions.generation`** (`INTEGER NOT NULL DEFAULT 0`), added by migration
  `01M68BCSDHR6ECPVVESPS8WJC4_task_generation.sql` on PostgreSQL and by SQLite migration 7
  at first use. `TaskExecution.generation` and `generation` on the task-level messages
  expose it. A host that owns its DDL adds the column before upgrading its processors.
- **Transaction API**: `purge_stage_messages(stage_id, except_message_id=)`,
  `release_claims(execution_id, stage_id)`, `claim_owner(execution_id, claim_key)` and
  `remove_stage(stage_id)` on both backends' transactions.
- **`TaskRegistry.reset_context_keys_for(name)`** returns the reset keys of a registered
  task class, falling back to the built-in tasks.
- **`Task.reset_context_keys`** names the context keys a reset clears for that task
  (`TimerTask`: its two timer keys; `WaitTask` adds `waitStartTime`). The reset paths
  use it in the next slice.
- **`DuplicateDeliveryError` and `DeliveryContractError`** import from `stabilize.errors`.
  `DuplicateDeliveryError` used to be a bare `Exception` in `stabilize.persistence.transaction`
  and still imports from there.
  A handler called directly with a message whose mark is already committed now raises it
  instead of returning quietly, and `TransactionHelper.execute_atomic` lets it propagate
  instead of returning `False`. The processor acknowledges such a redelivery.

### Fixed

- **Two overlapping recovery sweeps re-queue a lost task once (B17).** Each workflow's
  recovery now runs inside one store transaction that first takes a per-workflow lock
  (an advisory transaction lock on PostgreSQL, `BEGIN IMMEDIATE` on SQLite) and re-runs
  the pending-message checks under it. A sweep that finds the lock taken reports
  `locked`.
- **Buffered configs are woken once, and only when a slot is free (B20).** A sweep pushed
  `StartWaitingWorkflows` for every buffered config it saw, whether or not a run could
  start and whether or not a wake-up was already queued. It now checks the queue and the
  running count under a per-config lock and never ages a buffered run out.
- **A buffered workflow is promoted onto its own queue table (B18).** `buffered_ids` is
  scoped to the caller's queue table and `start_running` keeps a `queue_table` already set.
  A processor without the workflow's tasks therefore no longer picks it up and fails it.
- **Recovery respects the dead-letter queue.** A lost message whose dead-letter row was
  moved at or after the workflow's latest activity is reported `dead_lettered` and left
  there for an operator. A row older than new activity is reported `dead_letter_stale` and
  the message is re-pushed.
- **A signal is not lost to a save that rolls back (B03).** The RunTask SUSPENDED path
  consumed the pending signal on its own connection and saved the resumed stage in a second
  transaction. When that save failed, the signal was gone and the stage stayed SUSPENDED.
  The consume now runs inside the saving transaction. A save that rolls back leaves the row
  where it was.
- **A signal does not arrive twice (B04).** `SignalStage` committed the buffered row before
  the processed mark. A redelivery therefore buffered it again. The row, the stage write and the
  processed mark are now one transaction. A direct delivery records a consumed row that
  carries the sender, and a message naming a row is dropped when that row is already
  consumed.
- **Signal storage no longer reads a failover as "no signal" (B32).** The PostgreSQL
  signal mixin disabled storage on every error and then answered "nothing pending". It now
  degrades only on `42P01` (no table) or `42501` (no grant). Every other error reaches the
  handler and the message is redelivered.
- **Pending signals are discarded in the transaction that completes or resets the stage.**
  `set_stage_status` no longer issues an autocommit delete beside the handler's transaction.
  A transaction's `store_stage` of a stage in a complete status drops that stage's pending
  rows, and the jump, restart and multi-merge re-arm paths call `discard_signals` inside
  theirs.
- **A database failover no longer ends healthy workflows (B02).** `StartStage` and
  `CompleteStage` classified their own store errors with the task rules, under which
  `OperationalError` was permanent: one lost connection recorded a planning failure and
  moved the stage to TERMINAL. Both handlers now re-raise a store-unavailable error and
  the message is redelivered.
- **Contention and connection SQLSTATEs are retried (B30).** 40001, 40P01, 55P03, 53300,
  57P03, 08001 and 08004 are transient for tasks. The class-name rules from 0.33 are
  unchanged. `is_transient`, `is_permanent` and `error_chain` walk `__cause__`,
  `StabilizeError.cause` and an unsuppressed `__context__`, each exception once, so a
  wrapped transient error is seen and a cyclic chain ends. `retry_after` on a transient
  error is honoured as a floor on the retry delay.
- **A long store outage does not dead-letter healthy work at `max_attempts` (B02).** A message
  redelivered for a store outage stays deliverable while its `store_retry_since` is younger
  than the queue's `store_retry_budget`, whatever its attempt count. The sweep moves a message
  at or past `max_attempts` to the dead-letter queue only once that budget is spent, with the
  cause `store_unavailable_budget_exhausted`, and the dead-letter row keeps both counters. A
  failure that is not a store outage closes the budget and the attempt rule applies again.
- **Stages load in id order (B33).** `retrieve`, the related-stage loads of `retrieve_stage`,
  and the upstream, downstream and synthetic lookups had no `ORDER BY`, so an OR-split's
  fallback branch and the order initial stages were pushed depended on heap order on
  PostgreSQL. Every stage list is now ordered by id on both backends.
- **Workflow listings order and page the same on both backends (B35).** PostgreSQL put runs
  with no `start_time` first and SQLite last, ties had no order, and only the first page was
  reachable. The order is now `start_time DESC NULLS LAST, id DESC` everywhere, with a keyset
  cursor for the next page.
- **Time windows exclude the unstarted (A17).** A run with no `start_time` counted as inside
  every window. It is now outside unless `include_unstarted=True` asks for it.
- **The factories tell the truth (B39).** `create_repository` pointed at a `stabilize migrate`
  command that does not exist, and `create_queue` said messages past `max_attempts` are
  dropped. They go to the dead-letter queue.
- **`processed_messages.processed_at` is `TIMESTAMPTZ` (B40).** It was `TIMESTAMP` compared with
  `NOW()`, so the retention window moved with the session zone and with daylight saving.
  Migration `01M68QC4M0YQASJV3NP98564RB_processed_at_timestamptz.sql` changes the type without a `USING` clause,
  which reads the stored values in the session's zone. `mg-up` prints its zone and, while the
  change is pending, refuses when a role or database setting names another zone unless
  `--assume-writer-timezone <zone>` says which one the engine's processes wrote in. This is the
  one type change in 0.34 and the named exception to "additive or widening".
- **A dynamic multi-instance stage without a builder is refused (B37).** `create_dynamic`
  accepted an instance type nobody had registered a `StageDefinitionBuilder` for, and
  `AddMultiInstance` created every instance with the parent's type and no tasks, so each one
  completed having run nothing. `create_dynamic` now refuses such a type up front, the handler
  creates instances of the configured type, and an instance type whose builder is missing at
  run time is refused with `_mi_dynamic_refused` recorded on the parent.
- **Deduplication has an atomic claim (B44).** `is_message_processed()` followed by
  `mark_message_processed()` let two workers both pass the check. `claim_message()` is the
  one-statement form. The known-bug test that documented the race now pins the fix.
- **`configure_metrics()` did nothing and the engine emitted one metric of seven (B45).** The
  module's docstring promised seven; the code emitted `task_execution_seconds` and installed no
  provider. The seven are emitted under the documented names and OpenTelemetry carries them.
  `task_execution_seconds` is gone; nothing could have consumed it.
- **The monitor counts in UTC and reads through the store (B38).** On SQLite it compared
  naive local time text against the queue's UTC stamps and always counted `queue_messages`
  whatever table the queue used. On PostgreSQL it passed a naive local threshold to a
  `TIMESTAMPTZ` comparison. Its queue statistics now come from `Queue.counts()`, and a
  single-tenant view lists workflows through the store API.
- **The gate stamp covers the migrations (B53).** `scripts/gate_stamp.py` hashed the sources and
  tests only, so an edited migration, allowlist, probe or example kept a valid stamp and
  `release.py --skip-tests` skipped the tests. It now hashes those too.
- **The redaction probe no longer calls ticket #17 open (B63).** It was closed as won't-do. The
  probe says so and names the behaviour a recorded limitation.
- **Tests that could not fail now can (B59).** The mixed-task certification test skipped without
  network access and ran against httpbin.org with it. It now starts its own HTTP server. The
  dead-letter crash tests skipped PostgreSQL and asserted a hand-written rollback on SQLite. They
  now fail the commit through the queue API on both backends. The generated-DSN redaction test
  skipped 27 of its 40 shapes every run. It is parametrised with the checkable ones only.
- **A durable subscription no longer loses the rest of a full batch (B07).** On PostgreSQL the
  commit-ordered poll moved the cursor to the watermark after each batch. A poll that hit
  `batch_size` therefore skipped the events that had not fitted. The position is now the pair
  `(commit id, sequence)` of the last delivered event, in the new `last_commit_sequence` column.
  `get_events_since_committed` takes `after_sequence` and returns the next pair.
- **`start_from` is honoured under commit order.** A subscription created at `"latest"` on
  PostgreSQL, or at any position on SQLite, started its commit cursor at zero and replayed the
  whole store on its first poll. A subscription saved by an earlier release with a sequence
  position only is given a commit position from that sequence when it is loaded.
- **A disabled subscription stays disabled across a restart.** The flag lived in memory. A
  restart resumed a handler that had failed ten times. It is persisted in the new `enabled`
  column, and `SubscriptionManager.enable_subscription(id)` turns it back on.
- **Events can be purged without stranding a subscriber.** `EventStore.purge_events` and
  `stabilize purge-events` delete events below a sequence or before a time in batches. They
  refuse with `SubscriptionBehindError` while an enabled subscription still has undelivered
  events in the bound. Hosts that own their event-store DDL add `enabled BOOLEAN NOT NULL DEFAULT TRUE` and
  `last_commit_sequence BIGINT NOT NULL DEFAULT 0` to `event_subscriptions`.
- **The documented events are emitted (A20, B42).** `workflow.paused` and `workflow.resumed` are
  recorded in the transaction that writes the status, from `WorkflowStore.pause` and `resume`, the
  orchestrator's `unpause` and the `ResumeStage` handler. `status.changed` is recorded for every stage
  and workflow transition a handler makes, in the transaction that stores it. `context.updated` and
  `outputs.updated` are recorded per task result with the changed key names and, under an audit key
  (`PoolOptions.audit_key` or `STABILIZE_AUDIT_KEY`), an HMAC digest per value. The values themselves
  are not stored. Events now carry `schema_version` 2. The migrator upcasts version 1 on read. A build
  older than 0.34.0 skips version-2 events in replay. The event-sourcing guide's table of
  "not yet emitted" types is gone.
- **`EventRecorder.record_context_updated` and `record_outputs_updated` take the changed values and
  store their names.** Both and `record_status_change` accept `held=True` to append in the store
  transaction that next opens on the thread, and then return `None`. `record_workflow_paused` and
  `record_workflow_resumed` also accept a `workflow_id` with the paused details.
- **`WorkflowStream` passes only its tenant's live events.** It takes `tenant=`, defaulting to its
  event store's tenant, else the tenant bound to the calling thread.
- **The deferred-choice example decides on completion (A18).** The "agent or escalation timer"
  example in the flow-control guide ran under the default `on_start`, under which the timer wins the
  moment it starts. It now sets `deferredChoiceClaim` to `on_complete`.
- **`cancel_remaining` is documented as deprecated and refused (A19, B43).** The guide showed
  `cancel_remaining=True` as working. The builder refuses it. The example, the builder and the model
  docstrings say so. The parameter is removed in 2.0.
- **A published runner under test imports its own stabilize (B57).** The upgrade tests run released
  versions through `old_stabilize`, which passed the caller's `PYTHONPATH` through, so under a
  source-import job the "0.33.1 built the database" step ran this checkout's code. The runner now gets
  an environment without `PYTHONPATH`, `PYTHONHOME`, `PYTHONSAFEPATH` and `VIRTUAL_ENV`, and is refused
  unless `--version` prints another version and its interpreter imports stabilize from outside the
  checkout. The three manual proofs produced under the leak are re-produced at the gate.
- **Test and audit helpers drop databases only on a gate cluster.** The worker-database fixture, the
  red-proof runner and the probe backends read `SHOW cluster_name` first and refuse any cluster not
  named `stabilize-gate-*`. The red-proof runner no longer shells out to docker; `REDPROOF_NO_VENV=1`
  runs its workers on the image interpreter with the workspace on `PYTHONPATH`.
- **The fourteen PostgreSQL probes run on CI (B56).** They started their own containers, which the CI
  runner has no docker for, so they were skipped and counted as coverage. Every probe that needs
  PostgreSQL now takes it from `STABILIZE_PROBE_DSN`: a database of its own next to the DSN's, or an
  empty one created for the run and dropped after it together with the roles the probe made. Without a
  DSN a probe exits SKIP, and `PROBE_REQUIRE_PG=1` turns that into a failure. The SSRF guard probe
  answers the public names it checks itself and needs no outbound DNS.
- **Red-proof counts only the test's own verdict (B55).** 715 of the 2,442 recorded proofs rested
  on two mutants that crashed the engine for every test that touched them. The plugin now records
  the phase, the location inside the checkout where the exception was raised and its type; a failure
  counts only in the call phase, raised in the suite's own files, and not as an import, name, syntax,
  recursion or timeout signature. A red set is run once more without the mutant, and a test that
  fails there is flaky, not a proof. Mutants of test files never count. Mutant keys are stable across
  line shifts (`path:qualname:operator:shape:ordinal`); the ledger was re-baselined from 90024d1 to
  2,262 proofs. A `tenant-pred-drop` operator replaces one `stabilize_tenant = <param>` predicate with
  a tautology that keeps the parameter, so the isolation tests have a mutant that can prove them.
  Coverage follows subprocesses and attributes their lines to the running test, so tests that drive
  the CLI are provable. A killed or empty baseline is a named failure, and the reports are written
  even when a run is cut short.
- **The examples run under test.** `tests/test_examples_run.py` runs every example that needs no
  external service on SQLite and names the service each of the others needs.
- **Five probes caught up with 0.34.0 behaviour.** The dynamic multi-instance probe registers its
  instance builder, the recovery probe expects the 48-hour-old workflow to be reported stale rather
  than unexamined, the RLS and signal-storage probes grant `SELECT` on `stabilize_tenancy`, and the
  runtime-role probe uses a schema not named after the connecting role.
- **Recovery ages a workflow by its activity, not by its start (B21).** A run started 30
  hours ago whose task row changed five minutes ago was never recovered, because the only
  clock was `start_time`. `pipeline_executions`, `stage_executions` and `task_executions`
  now carry `stabilize_updated_at`, stamped by a trigger whenever a state column changes.
  A workflow's age is the newest of those stamps, its start and end times, its stages'
  `scheduled_time`, its `created_at_ms` and the newest unconsumed signal. A workflow with
  no activity inside `recovery_max_age_hours` is reported `stale` and left alone. Rows
  written before 0.34 have no stamp, so a 48-hour-old RUNNING workflow stays unrecovered
  after the upgrade.
- **Recovery pushes no `StartStage` that is already queued (B19).** A mutex-blocked stage
  gained a retry chain on every sweep. The sweep now checks the queue first.
- **Recovery candidates come from a paged, scoped query.** Each sweep used to load every
  pending workflow in one unbounded query. Both stores now page live workflows of the
  sweep's tenant and queue table by id (`recovery_candidate_ids`). A store without it
  falls back to the full scan with a warning.
- **`SubWorkflowTask` runs on the processor's own store and queue (B23).** It used the
  process-global `Orchestrator.get_instance()`, whichever orchestrator was built last, and
  stored the child in one call and started it in another, so a crash in between left a
  child that was never started and a retry started a second one. The RunTask handler now
  binds its store and queue for the task's execution and hooks. The child's id is derived
  from the parent task's start time and a hash of tenant, execution, task and generation,
  so a retry finds the child it already stored. The child is stored and its
  `StartWorkflow` pushed in one transaction under an admission lock. A sub-workflow inside
  a loop starts a new child per generation. The timeout comes from
  `sub_workflow_timeout_seconds` in the stage context instead of a fixed 30 minutes,
  polling backs off from 1 s to 30 s, and `on_cancel` and `on_timeout` cancel the child.
  A store error is re-raised, so the message is redelivered. It used to end the task
  TERMINAL.
- **Process isolation keeps the task's exception (B29).** The worker returned only the
  message text. `TransientError`, `PermanentError` and the SQLSTATE classification were
  lost on the way, and every failure read as permanent. The exception itself now crosses the process
  boundary (its type name and message when it cannot be pickled), and a per-call timeout
  runs the task's `on_timeout` hook before completing. `SubWorkflowTask` refuses to run
  under process isolation, because the worker has no store or queue.
- **Deferred choice losers are skipped, and the workflow succeeds (B12).** The branches
  that lose a deferred choice were cancelled, and the cancellation ended the whole
  workflow CANCELED. Losers now land SKIPPED with `_pruned`, downstream readiness drops
  the dead edges, and the winner's path completes the workflow. A pruning `SkipStage`
  accepts a RUNNING, SUSPENDED or PAUSED loser. Its live tasks are cancelled, the cancel
  and cleanup hooks run after the commit, and the stage's synthetic children are pruned
  with it. A result that arrives for a task that is no longer RUNNING, because its branch
  was pruned or cancelled while the task ran, is dropped instead of being saved.
- **A deferred choice can settle when a branch completes (B13).** `deferredChoiceClaim`
  on each member's context is `on_start` (the default and today's behaviour) or
  `on_complete`. In `on_complete` mode no member claims the group when it starts. The
  first member to complete wins under the group's lock and prunes its live siblings. A
  timer branch therefore does not win the moment it starts. A member that fails while siblings are
  still live is pruned with `_deferred_choice_failed` and keeps its `exception`. When
  every member has failed, the last one ends the workflow TERMINAL once. `Workflow.create`
  refuses a group whose members disagree on the mode.
- **A blocking failure no longer dead-letters its own CompleteStage (B08).** Converting
  FAILED_CONTINUE to TERMINAL after the stage was already set FAILED_CONTINUE raised an
  invalid transition. The message went to the dead-letter queue and the workflow hung.
  The conversion now happens before the status is set, and the error path assigns
  TERMINAL directly.
- **`ContinueParentStage` for a parent that already completed is acknowledged (B26).**
  It set TERMINAL on a complete parent, raised an invalid transition and was
  dead-lettered. It now marks the message and, for a halted parent, propagates
  completion. Cancelling or pruning a stage reaches its synthetic children.
- **A TERMINAL or CANCELED workflow cancels its suspended and paused branches (B27).**
  `CompleteWorkflow` cancelled RUNNING top-level stages only. A branch waiting on a
  signal therefore stayed SUSPENDED inside a finished workflow. It now cancels RUNNING, SUSPENDED,
  PAUSED and BUFFERED stages, and `CancelStage` moves SUSPENDED and PAUSED tasks to
  CANCELED and runs their hooks.
- **A reset task runs in a new generation, and the old generation's messages and results
  are dropped (B09, B10).** A backward jump, a `RestartStage` or a multi-merge re-arm
  increments `task_executions.generation` for every task it resets. `StartTask`,
  `RunTask`, `CompleteTask` and `PauseTask` carry the generation they were created for.
  `RunTask` ignores a delivery of another generation, drops a result whose task moved on
  while it ran, and re-queues a newer generation that arrives while an older one is still
  executing. `CompleteTask` treats a generation mismatch as stale. The resetting
  transaction also deletes the queued messages that target the reset stage and its tasks.
  A stale `RunTask` is therefore never delivered. Before, a stale chain could overwrite
  the replacement task's result or start a second task chain.
- **A jump or restart releases the claims of the stages it resets (B11).** `stage_claims`
  rows survived loops, jumps and restarts. A loop re-entering a deferred choice or a
  mutex therefore found it pre-decided by the previous round.
- **`RestartStage` drops the old on-failure children and the failure keys (B24).** The
  on-failure stages planned by the failed run, `_on_failure_planned` and `exception`
  survived a restart. Children planned by `on_failure_stages` are now marked
  `_on_failure_child`. A restart deletes them and resets the before and after stages.
- **A multi-merge re-arm resets its tasks the way every other reset does (B25).** It
  used to clear status and times only. It now bumps the generation and clears each
  task's `reset_context_keys`, the timer keys included.
- **A synchronous drain no longer spins while a delayed message waits (B14).**
  `process_all` kept polling for its whole timeout while a row existed, because `size()`
  counts delayed rows too. A one-minute cron with one pending timer burned 60 s and
  thousands of polls per run. The drain now asks `next_ready_in()` and sleeps until the
  next message is due, at most 1 s at a time, and returns when that is beyond the
  remaining budget. One message an hour away returns `process_all(timeout=5)` at once.
- **`WaitTask` fires at its due time (B22).** It used to poll every second and was cut
  off at 24 hours. It now executes twice for an uninterrupted wait, and its lifetime
  follows `waitTime`.
- **`stage.scheduled_time` is written after insert (B36).** The stage update statements
  on both backends left the column at its insert value.
- **`TaskResult.merge_outputs` and `TaskResultBuilder.build` keep every field (B28).**
  Both dropped `target_stage_ref_id`. A merged jump therefore became TERMINAL.
- **A handler's push and its processed mark now commit together (B01, B05).** Before,
  the processor marked a message processed after the handler had committed its pushes.
  A crash in between redelivered the message, and the redelivery pushed the downstream
  work a second time. A handler transaction that pushes now marks the delivered message
  in the same transaction. Nine re-queue paths pushed on the queue's own connection:
  `StartWorkflow` on start-time expiry, `StartStage` while waiting on an upstream or a
  mutex, `ContinueParentStage` and `CompleteWorkflow` while children run, and the
  deferred-choice sibling cancellations. They now push inside the marking transaction.
  Six transactions pushed without a mark (the `CompleteStage` failure paths, `StartStage`
  retry exhaustion and planning failure) and now mark. `SignalStage` marked its message
  after its transaction had closed, on a returned connection. The mark is now inside that
  transaction. A mark that inserts no row raises `DuplicateDeliveryError` inside the
  transaction, which rolls back, and the processor acknowledges the redelivery without
  pushing again. The processor records a delivery that still commits a push outside its
  marking transaction on `QueueProcessor.delivery_defects`, logs it at ERROR and counts
  `stabilize.delivery.defects`. With `STABILIZE_STRICT_DELIVERY=1`, `process_all` raises
  `DeliveryContractError` at the end of a drain that recorded one.
- **`process_one` renews the message lease while its handler runs (B15).** The
  synchronous drain started no lock heartbeat. A handler longer than `lock_duration`
  therefore let another consumer take the message mid-flight and run it again.
  `process_one` now runs the same heartbeat as `start()`. The short-lease warning is
  logged only when `enable_lock_heartbeat` is off or the queue cannot extend a lock.
- **The dead-letter sweep leaves a leased message alone (B16).** `check_and_move_expired`
  moved a message on its last attempt while a handler was still running it, and a
  replay ran it again. The sweep now skips rows whose `locked_until` is in the future,
  on both backends. On SQLite the sweep read the row's own `max_attempts` column. A
  transactional push set that column to the message default of 10 while the poll used
  the queue's value. A queue with `max_attempts=1` neither polled nor swept such a row.
  The sweep now uses the queue's value too.
- **Deadlocks and serialization failures are recognised by SQLSTATE (B31).**
  `is_deadlock_error` read psycopg2's `pgcode` and otherwise matched English message
  text. A server with a non-English `lc_messages` therefore retried neither 40001 nor
  40P01. It now reads `.sqlstate` on the error and on its cause.
- **Join tracking commits with the stage it belongs to.** The discriminator and N-of-M
  `_completed_branches` update ran in its own autocommit write before the completion
  transaction. A crash between the two left a branch counted that never completed. The
  update now runs inside the completion transaction. A version conflict retries the
  whole completion with fresh rows.
- **`mg-tenancy enable` no longer refuses because of another database's setting (B67).**
  Its preflight read every `stabilize.tenant` entry in `pg_db_role_setting`, including
  entries for other databases on the same cluster, which do not apply to this database's
  connections. It now considers role-wide entries and entries for the current database
  only. Found on 2026-10-31 when two test databases shared a cluster.
- **A target schema named after the connecting role is refused (B65).** With role
  `stabilize` and `?schema=stabilize`, the default `search_path` of `"$user", public`
  makes the new schema shadow `public`. A host's own `mg verify` then reads stabilize's
  history table and fails on every id. `mg-up` refuses that combination before any
  change. Found by the live test of the tenant migration on 2026-10-31.
- **Processed-message retention could delete past `max_rows` (B66).** On PostgreSQL the
  batch statement selected its victims in an `IN (SELECT ... LIMIT n)` subquery that the
  planner re-ran for every candidate row. With equal `processed_at` values a `LIMIT 2`
  batch removed every stale row. The batch is now a materialized CTE with a
  deterministic order, so one call deletes at most `max_rows` rows and one statement at
  most `batch_size`.

- **stabilize's history can live apart from a host's schema (#99).** migretti keeps one
  history table per schema, so 0.33.2 refused a schema that held a host project's
  migretti history. `mg-up` now keeps stabilize's history in a schema of its own
  (`--history-schema`, `history_schema=` in the URL, or `MG_HISTORY_SCHEMA`; default
  name `stabilize_history`) while its tables stay in the target schema. An existing
  install beside a host's history is taken over in place, with no table moved and no
  migration SQL run again. Later runs find `stabilize_history` by themselves. A fresh
  install that the host's migrations depend on runs `mg-up --history-schema
  stabilize_history` first, then the host's migrations. Reported by Trace and
  Provenance.
- **`mg-up` adopts a schema that has stabilize's tables but no migration history (#98).**
  It reads the catalog, finds the lowest migration level the schema matches (tables,
  columns with their types, indexes and sequence types, as each migration's own SQL
  leaves them), records that level in migretti without running its SQL and applies
  the rest. A schema that matches no level is refused before any change, with the
  closest level and its mismatches named. `mg-status` marks such migrations
  `untracked`.
- **The CLI connects where the engine does (#99).** Since 0.26.0 the CLI let a URL's
  own host, port, user and dbname win over the same query parameter. libpq, and
  therefore the running engine, does the opposite, so `mg-up` could migrate one
  database while the engine used another. The CLI now resolves a URL as libpq does.
  A URL without a user or port also leaves them to libpq (`PGUSER`, `PGPORT`, the
  operating system user), where the CLI used to put in `postgres` and `5432`. An
  `mg.yaml` without them still gets `postgres` and `5432`.
- **`stabilize monitor` reads the database and schema that `mg-up` wrote.** Without
  `--db-url` it rebuilt the URL from `MG_DATABASE_URL` or `mg.yaml` and dropped every
  query parameter, `sslmode` and the other TLS settings included, and the schema.
  With `--db-url ...?schema=` it passed `schema` to libpq, which rejects it.
- **An explicit `?schema=` beats `MG_SCHEMA`.** The environment variable replaced the
  URL's own schema, although its documentation said it applied only when the URL named
  none.
- **Engine threads run in the caller's context (#101).** The queue processor's poll,
  recovery and handler threads, retention, the lock heartbeat, the event bus and
  subscriptions, finalizers and bulkhead tasks now run in a copy of the contextvars
  context of the code that started them. In 0.33.2 they started with an empty
  context. The copy includes an OpenTelemetry span and values bound with
  `bind_context` at `start()`, so start a processor outside a request's span unless its
  spans should be that request's children. Each handler call and bulkhead task gets a
  fresh copy, and a value a task sets does not carry over to the next message.

### Added

- **`PoolOptions.check` and `PoolOptions.max_idle` (#100)**, passed to
  psycopg_pool's `ConnectionPool`. Both are part of the pool key. The psycopg-pool
  floor is now 3.2.0, the first release with `check`.
- **`PoolOptions.on_borrow` and `PoolOptions.reset` (#101).** `on_borrow` runs on the
  connection each time the engine borrows one, before any engine statement, for reads
  and transactions alike. It must leave the connection outside a transaction, and a
  borrow it leaves inside one fails with `BorrowHookError`. `reset` runs when the
  connection is returned. With a session-level tenant setting made in `on_borrow`,
  cleared in `reset`, and one `QueueProcessor` per tenant started under that tenant's
  context, one pool serves several tenants under row-level security. A CI test runs
  that setup on every engine table.
- **`PostgresEventStore(options=...)`.** The event store took no pool options, so it
  always used a pool of its own and `on_borrow` never ran for event writes. Pass the
  workflow store's `PoolOptions` to share its pool.

### Behaviour changes since 0.33.0

Each entry says what changed, what to do about it, and the test that pins it.

- **Time windows exclude unstarted workflows (A17).** `WorkflowCriteria.start_time_after/before`
  no longer match a NULL `start_time`. Pass `include_unstarted=True` for the old result.
  `tests/test_persistence_hygiene.py`.
- **Listings order by `start_time DESC NULLS LAST, id DESC` on both backends (A16)**, with an
  opaque cursor in `WorkflowCriteria.after`. Page 1 of a listing may differ from 0.33 when start
  times tie. `tests/test_persistence_hygiene.py`.
- **Stages load in id order on both backends (A1, B33).** OR-split fallback and initial pushes are
  deterministic. `tests/test_persistence_hygiene.py`.
- **A store outage redelivers instead of ending the stage (B02, WI-7).** Handlers re-raise store
  errors. Messages retry under `store_retry_budget` (30 minutes) before the dead-letter queue.
  Deadlock, serialisation, lock-timeout and connection-refused errors in tasks are transient.
  `tests/test_store_errors.py`, `tests/test_redelivery_budget.py`.
- **Deferred-choice losers end SKIPPED, never CANCELED (B12)**, in both claim modes, and a group
  can decide on completion with `deferredChoiceClaim = "on_complete"` (B13). A workflow that
  relied on CANCELED losers halting a join now completes through the winner.
  `tests/test_deferred_choice.py`, `tests/test_mutex_deferred_choice_race.py`.
- **SUSPENDED and PAUSED tasks are cancelled with their hooks (B27)**, and a TERMINAL or CANCELED
  workflow cancels its live stages recursively, synthetic children included (B26).
  `tests/test_audit_task_hooks.py`, `tests/test_deferred_choice.py`.
- **Recovery ages a workflow by activity, not by start (B21).** A workflow with no activity for
  `recovery_max_age_hours` is reported `stale`. One that started earlier but changed recently is
  recovered. Raise the window if long-quiet workflows must be recovered.
  `tests/test_recovery_window.py`, `audit/evaluations/probe_recovery_examines_all.py`.
- **BUFFERED workflows are woken only when a slot is free and nothing is queued (B20)**, and a
  buffered workflow keeps its `queue_table` (B18). `tests/test_audit_concurrency_limit.py`.
- **`WaitTask` is built on `TimerTask` (B22)**: no 24-hour cap, one poll per due time, and a loop's
  second pass waits again. The `waitedSeconds` output is still written. `tests/test_durable_timers.py`.
- **`scheduled_time` is written on every stage update (B36)** and set from
  `TaskResult.scheduled_time`. `tests/test_durable_timers.py`.
- **Resets clear claims, engine keys, signals and queued messages, and raise the task generation
  (B09, B10, B11, B24, B25).** A result from an earlier generation is dropped. A loop re-entering a
  deferred choice is decided by that round's events. `tests/test_generation_fence.py`.
- **A dynamic multi-instance stage needs a registered builder (A11, B37).** `create_dynamic`
  refuses an unregistered `instance_type`. An `AddMultiInstance` whose builder is missing is
  refused and recorded in the parent's context. `tests/test_dynamic_multi_instance.py`.
- **`--tenant` or `--all-tenants` is required in tenancy mode** on monitor, prune-processed,
  purge-workflows and purge-events. `tests/test_tenant_cli_scope.py`.
- **`processed_messages.processed_at` is `TIMESTAMPTZ` (A15, B40).** `mg-up` compares the server's
  zone with the writers' and refuses with `--assume-writer-timezone` when they differ. Run
  `stabilize prune-processed` first. `tests/test_processed_at_zone.py`.
- **Five event types are emitted (A20, B42)** and events carry `schema_version` 2. Subscribers
  without an `event_types` filter receive `status.changed`, `context.updated`, `outputs.updated`,
  `workflow.paused` and `workflow.resumed`. `record_context_updated` and `record_outputs_updated`
  take the changed values and store their names. `tests/test_emitted_events.py`.
- **A durable subscription's cursor survives a full batch (B07).** `start_from` is honoured and
  `enabled` is persisted. `tests/test_subscription_cursor.py`.
- **`run_recovery(strict=True)` raises** instead of swallowing errors. `QueueProcessorConfig`
  carries the `STABILIZE_RECOVERY_*` settings (B46). `tests/test_audit_recovery_completeness.py`.
- **`process_all` returns when nothing is due (B14)** instead of spinning until its timeout, and
  **`process_one` runs under the lock heartbeat (B15)**. `tests/test_branch_pruning.py`,
  `tests/test_sync_lease_guard.py`.
- **Explicit column lists (rule 1).** A column a host added to an engine table is no longer in a
  converter's row. `tests/test_engine_columns.py`.
- **`Workflow.tenant` is in `to_dict()`.** `tests/test_tenant_api.py`.
- **`Orchestrator.get_instance()` warns and is refused in tenancy mode.** `tests/test_tenant_api.py`.
- **`SubWorkflowTask` child ids are derived from the parent task, tenant and generation (B23)**,
  so a crash between store and start does not create a second child, and a loop's second pass gets
  a new child. `tests/test_sub_workflow.py`.
- **Connections in autocommit mode are refused by the engine**, as are `connect_kwargs` with
  `autocommit`. The docs no longer recommend it. `tests/test_audit_retention.py`.
- **`TaskResult.merge_outputs` keeps every field (B28)**, `target_stage_ref_id` included.
  `tests/test_durable_timers.py`.
- **python-ulid floor 3.2 (B34)** for monotonic ids.
- **The SQLite floor is 3.35 and a free-threaded interpreter is refused (B61).**
  `tests/test_floors.py`.

### Changed

- `QueueProcessor`'s submission path and the `CompleteStage` fan-out live in their own
  modules (`queue/processor/submission.py`, `handlers/complete_stage/fan_out.py`) to
  keep both files under the 500-line cap. Import paths are unchanged.
- The red-proof CI job is split into four jobs, each taking a quarter of the test
  files, to fit inside the pipeline's 3-hour deadline (#97). A new CI job builds the
  wheel and fails if a tracked file under `src/stabilize` or a migration is missing
  from it.
- Source and test files over 500 lines are split (#93), `scripts/release.py`
  included. Public import paths are unchanged, and `stabilize prompt` prints the same
  bytes. `MessageContractError`, `PredicatePhase` and `ReadinessResult` are defined in
  new modules and still import from their old paths. `DockerTask` and the handler
  classes each gain one mixin base class.
- The manual red-proofs run as their own CI job and apply their diffs with
  `git apply`, because the CI image has no `patch`. In 0.33.2 they ran after a
  red-proof step that never finished and had not run on CI before.

## [0.33.2] - 2026-10-30

Patch release (#95, reported by casebound-audit on 2026-10-29). `stabilize mg-up` had
never called migretti. Since it was written on 2025-12-23 it ran its own apply loop,
recorded progress in its own table `stabilize_migrations`, took no lock, and only warned
when an applied migration's file had changed. From this release `mg-up` and `mg-status`
hand the work to migretti. **Run `stabilize mg-up` once with the owner role after
upgrading.** On a database set up by an earlier release, that run records the existing
history in migretti without running any migration SQL again.

### Fixed

- **`mg-up` applies migrations with migretti.** It copies the migration files shipped in
  the package into a private temporary directory and runs `mg verify` and then
  `mg apply` there. migretti records them in `_migrations` and `_migrations_log` in the
  target schema. The connection and every libpq parameter given to `mg-up`, including
  the TLS settings, reach migretti through `MG_DATABASE_URL`. `MG_ENV`, `MG_LOCK_ID` and
  the `MG_DB_*` variables are removed from migretti's environment, because they belong
  to whatever other migretti project the shell was set up for.
- **Existing databases are handed over in place.** When the target schema holds
  `stabilize_migrations`, `mg-up` checks each row against the checksums of every
  committed version of that file. It then has migretti record each applied migration:
  `mg apply` records a `SELECT 1` placeholder under the migration's id, and
  `mg fix <id> --applied` replaces it with the shipped file's checksum. migretti's log
  therefore shows an UP entry and a FIX entry for each migration taken over.
  `stabilize_migrations` is left as it was and keeps the original times. A run that is
  interrupted part way is finished by the next one. Tested from databases built by the
  published 0.33.1 and 0.32.1.
- **Two retired migrations are left out of migretti's history.** `rag_embeddings`
  (shipped in 0.9.2 to 0.12.1) and `widen_queue_ids_to_bigint` (committed, never released) are
  reported and skipped. Nothing they created is dropped.
- **`mg-up` stops with exit 1, before changing anything, when it cannot vouch for the
  history.** That covers a `stabilize_migrations` row whose checksum matches no committed
  version of its file, a row for a file stabilize never shipped, an applied migration
  whose file has changed (reported by `mg verify`), a failed migration in migretti's
  history, and migretti history from another project in the same schema. The last case
  needs stabilize in a schema of its own (`?schema=`). The checksum warning and
  `STABILIZE_STRICT_MIGRATIONS` are gone.
- **Concurrent `mg-up` runs against one database take turns.** Each run holds an
  advisory lock for its whole duration and waits up to `--lock-timeout` seconds
  (default 900) for another run to finish. Four simultaneous runs against a 0.33.1
  database all exit 0, and one of them does the hand-over.
- **`mg-status` reports migretti's view** and creates nothing. Migrations the old runner
  applied and migretti does not yet know about are listed as `old-runner`.
- **The event store and task-lease tables come from `mg-up`.** Migration
  `01M64SFQG36NHV5KQ3SHH5Z832` creates `events`, `snapshots` and `event_subscriptions`,
  and `01M64SFQGDVM97KQS2FFAJ72R5` creates `task_leases`. Both use `IF NOT EXISTS`, so
  tables already created by hand-run DDL, by `create_tables=True` or by the lease manager
  are left as they are. On PostgreSQL `TaskLeaseManager` no longer runs `CREATE TABLE`
  with the runtime role. When the table is missing it refuses and names
  `stabilize mg-up`. The event store's refusal names `stabilize mg-up` too, and
  `PostgresEventStore(create_tables=True)` now raises a `DeprecationWarning`.
- **`PostgresEventStore` kept its pool when it refused a database.** Each refused
  construction left one hold on a connection pool. It now releases the hold before
  raising.
- **A resume that arrived just after a pause could leave a workflow stuck (#96).**
  Pausing a running stage takes two messages: `RunTask` sees the workflow PAUSED, then
  `PauseTask` parks the task. A resume landing between them found no parked stage, set
  the workflow RUNNING, and the stage was then parked with nothing left to resume it.
  The workflow stayed RUNNING with a PAUSED stage. `PauseTask` and
  `Orchestrator.unpause` now take turns on a per-workflow lock and read the state inside
  it. A task whose workflow was resumed is re-dispatched, not parked. Found by an
  intermittent CI failure that also occurred on published 0.33.1.
- **`mg-check-grants` checks the 8 core engine tables.** The event store and
  task-lease tables are left out because only deployments using those features need
  grants on them.

### Changed

- **Every engine SELECT names its columns.** One column list per engine table
  (`stabilize.persistence.columns`) is shared by the statements and the row converters
  on both backends, and a test holds it equal to the live catalog. Two consequences for
  hosts: a column you add to an engine table no longer appears in the rows the engine
  reads, and a 0.33 process kept running across `mg-up` no longer fails its next read
  with `0A000` because a prepared `SELECT *` changed shape. The converters now index
  strictly, so a row missing a listed column raises `KeyError` instead of defaulting.
- The migretti floor is now 0.10.0 in the `postgres`, `c`, `all` and `dev` extras.
- The test suite builds its PostgreSQL schema with `stabilize mg-up`. Because it used to
  run `mg apply` directly, no test exercised the command customers run.

### Upgrade notes

- `mg-up` needs `CREATE` on the target schema for migretti's two tracking tables, which
  is the same privilege the old runner needed for `stabilize_migrations`.
- With `STABILIZE_TASK_LEASE` set, or with the PostgreSQL event store, grant the runtime
  role `SELECT, INSERT, UPDATE, DELETE` on `task_leases`, or on `events`, `snapshots` and
  `event_subscriptions` (and `USAGE` on their sequences). `mg-up` creates these tables
  with the owner role.
- An older stabilize still runs against a database that has been handed over. Its own
  `mg-up` reads `stabilize_migrations`, finds everything it ships already applied and
  exits 0.
- A project that keeps its own migretti migrations should give stabilize a separate
  schema (`?schema=stabilize`) or copy stabilize's SQL files into its own migretti
  project and not run `mg-up`. The files in `migrations/` are plain migretti files.

## [0.33.1] - 2026-10-13

Patch release: indexes for purge and recovery lookups (#94, reported by ci-conductor).
Schema only, plus one SQLite query; no API or behaviour change. **On PostgreSQL run
`stabilize mg-up` before starting 0.33.1 workers** (migration `01M4SVVY5XE3S18Y0CPQ8TATDP`).

### Fixed

- **`purge-workflows` and `purge_completed_workflows` no longer scan and sort
  `pipeline_executions`.** `completed_workflow_ids` selected by status and
  `end_time < cutoff` ordered by `end_time`, and no index includes `end_time`: every
  pass read every purgeable row and sorted it. New indexes on `end_time` and on
  `(application, end_time)`, both partial on `end_time IS NOT NULL`.
- **Purge and recovery no longer scan the queue tables per workflow.** `purge_workflow`
  (queue and dead-letter table) and recovery's `has_pending_message_for_execution`
  filtered on the message's `execution_id` with no index: one full scan per purged
  workflow, and per workflow examined by every recovery sweep. New expression
  indexes on `execution_id` for `queue_messages` and `queue_messages_dlq`; on SQLite
  also on `stage_id`, which PostgreSQL already had.

### Upgrade notes

- PostgreSQL migration `01M4SVVY5XE3S18Y0CPQ8TATDP` creates `idx_executions_end_time`,
  `idx_executions_application_end_time`, `idx_queue_messages_execution_id` and
  `idx_queue_dlq_execution_id` (`CREATE INDEX IF NOT EXISTS`, not `CONCURRENTLY`: it
  takes a write lock on each table while the index builds). Deployments with more
  queue tables add the `execution_id` index to each of them; the DDL is in
  `docs/guide/stability.rst`.
- SQLite migration 6 creates the same indexes (applied by `create_tables=True`);
  `SqliteQueue._create_table()` creates them for its own tables.

## [0.33.0] - 2026-10-12

Release candidate for 1.0.0: the public API and guarantees are written down in
`docs/guide/stability.rst` (public API = `stabilize.__all__`, message types,
persisted schema, CLI); 1.0.0 will promote this release unchanged once it has
run in production.
Audit release (#77): every fix below was reproduced live on published 0.32.1
and its regression test and probe were observed failing there for the stated
reason before the fix (ci.rodmena.co.uk pipelines 2930, 2933, 2935, 2936,
2938). **On PostgreSQL run `stabilize mg-up` with the owner role before
starting 0.33.0 workers** (migration `01M4PAJCF82KCKYT5X4GMZH2XG`).

### Fixed — a side effect ran that must not, or ran twice

- **Retention keeps the dedup record of a message that is still queued (#91, C2).**
  The processor's retention sweep and `stabilize prune-processed` deleted every
  `processed_messages` record older than the cutoff. A RunTask whose handler had
  committed but whose ack was lost (crash) stays in the queue; once its record
  was deleted (for example by `prune-processed` during an outage), the
  redelivered message ran the task a second time. Both now delete only records
  of their own queue table whose message is no longer in that table.
- **A failed task stops its stage (#78).** After a task completed TERMINAL,
  STOPPED or CANCELED — or FAILED_CONTINUE converted by
  `continuePipelineOnFailure` — the next task of the same stage still
  started. The stage now ends there and its later tasks are SKIPPED. A task
  that itself returns `TaskResult.failed_continue()` still lets the stage
  continue. A REDIRECT result without a target now fails the task instead of
  leaving the stage RUNNING.
- **The lock heartbeat survives a failed renewal (#79).** One exception from
  `extend_lock` ended renewal for the rest of the handler; another worker then
  executed the still-running task (2 executions). Renewal now retries; ack,
  extend_lock and reschedule are fenced on the poll's attempt count, so a
  worker whose lease was taken cannot extend, clear or delete the new holder's.
- **Several queue tables in one store (#81).** Messages of a non-default table
  whose row id had been handled from another table were dropped as
  duplicates; SQLite transactional pushes ignored the queue's table; a recovery
  sweep re-issued work in flight on another table into its own. Dedup keys of
  non-default tables are now `"<table>:<row id>"`; each workflow records its
  queue table and recovery handles only its own.
- **Recovery never re-runs a task whose result was committed (#84).** A lost
  CompleteTask made recovery push RunTask and run the task again. The
  completion is now recorded with the result and re-issued as CompleteTask.
- **limitConcurrent admits at most N (#82).** Concurrent starts overshot the
  limit (peak 4–6 RUNNING at limit 2). Admission is now serialized per
  pipeline config (PostgreSQL advisory transaction lock, SQLite
  `BEGIN IMMEDIATE`) and buffered workflows are promoted oldest first.

### Fixed — work stranded or a false outcome reported

- **The configuration fingerprint of a workflow is stored (#92, C23).**
  `Orchestrator.start` set `Workflow.config_version`, and the resilience guide
  documents drift detection against it, but no store wrote or read the field:
  it was None on every retrieve. It is now stored by `store()` and by
  `Orchestrator.start` for a workflow stored beforehand.
- **After-stages and on-failure stages run once when CompleteStage is duplicated (#91, N3).**
  CompleteStage inserted each planned after-stage (or on-failure stage) before
  the parent's version-checked update; a second CompleteStage for the same
  stage (redelivery, recovery) planned its own copy, lost the update, and on
  retry started both copies: the after-stage's task ran twice. They are now
  written in the transaction that updates the parent.
- **A dynamically added multi-instance stage is never lost (#91, N3).**
  AddMultiInstance committed the parent's instance count first and inserted
  the instance and pushed its StartStage afterwards, outside the transaction;
  an interruption in between left the parent counting an instance that did
  not exist, and the redelivered message was deduplicated. All three are now
  one transaction.
- **Before-stages are stored in the transaction that claims their parent (#91, N3).**
  Planning inserted each before-stage on its own, before the parent's
  version-checked update. A duplicate StartStage arriving while the first was
  planning (redelivery, recovery) re-planned the parent; the first planner's
  update then failed, but its before-stage row stayed: an orphan with no tasks
  that the parent waited on forever. A crash between the insert and the
  update left the same wedge. The rows are now written with the parent's
  update, so a conflict or a crash rolls them back together.
- **A workflow paused before it starts, or while BUFFERED, starts on unpause (#91, C18).**
  Its StartWorkflow was consumed while PAUSED, a paused BUFFERED workflow left
  the set StartWaitingWorkflows admits from, and `Orchestrator.unpause` pushed
  ResumeStage only for PAUSED stages, of which there were none: the workflow
  stayed PAUSED forever. `unpause` now returns such a workflow to NOT_STARTED
  and pushes StartWorkflow in one transaction, so admission (and its
  concurrency limit) runs again. A workflow paused after its last stage
  finished, before CompleteWorkflow, stayed PAUSED for the same reason
  (CompleteWorkflow raised PAUSED -> SUCCEEDED): CompleteWorkflow now leaves a
  PAUSED workflow alone, and `unpause` of a started workflow with no PAUSED
  stage restores RUNNING and pushes CompleteWorkflow, which completes it or,
  while stages are active, does nothing. The monitor's resume key uses
  `unpause`; it used `store.resume`, which set RUNNING and pushed nothing.
- **Pause and cancel no longer rewrite a finished workflow (#91, C18).**
  `store.pause()` set a SUCCEEDED (or any complete) workflow to PAUSED, and
  `store.cancel()` flagged it canceled. Pause now applies only to RUNNING,
  NOT_STARTED and BUFFERED workflows; cancel applies to workflows that are not
  complete, or already CANCELED.
- **A jump no longer reverts context another handler committed to its target (#91, N5).**
  JumpToStage copied the target's whole context before its transaction and wrote
  that copy over the row it re-read inside the transaction, so a key committed
  in between (for example by a second jump to the same target from a parallel
  branch) was reset to its earlier value. The jump now applies only its own keys
  to the row it re-reads.
- **A running branch is never failed by the completion wait budget (#86).**
  With one leaf finished, a branch running longer than
  `max_stage_wait_retries × handler_retry_delay_seconds` (1 h by default) was
  marked TERMINAL and canceled; the same held for parallel before/after stages.
- **A StartTask skip completes its stage (#80).** A task disabled through
  `SkippableTask.is_enabled` left its stage RUNNING forever.
- **Recovery re-issues the exact lost message (#84):** CompleteStage and
  CompleteWorkflow are rebuilt when lost; a recovered RunTask keeps the task's
  bulkhead; a parent's tasks wait for its before-stages.
- **Buffered work always starts (#82):** a lost StartWaitingWorkflows is healed
  by recovery; purged buffered workflows end CANCELED instead of BUFFERED.
- **Raising hooks end their task once (#83):** a raising `on_timeout` or
  `is_enabled` was called on every redelivery (10×) and stranded the task.
  Canceling a workflow now calls `on_cancel` and `on_cleanup` (they were never
  called); `on_cleanup` and finalizers run once per committed completion
  instead of once per version-conflict retry. A task raising `SystemExit` is a
  recorded TERMINAL failure.
- **Task exceptions keep their own error code and text (#88)** instead of
  `BULKHEAD_FULL` / "Execution failed: …".
- **`QueueProcessor(handler_config=...)` reaches every handler (#85);** 17 of
  19 handlers used the environment instead.
- **An id longer than the 26-character columns is refused with a `ValueError`
  before any write**, instead of a database truncation error.

### Fixed — retention

- **The PostgreSQL retention sweep never deleted a row (#87).** Its cutoff used
  `make_interval(hours => double precision)`, which does not exist; every
  sweep failed and was logged at WARNING. It now deletes in batches
  (`retention_batch_size`, default 10,000; `retention_max_rows_per_sweep`,
  default 200,000), one transaction per batch, on its own thread, and a failed
  sweep is logged at ERROR.

### Added

- `stabilize prune-processed` and `stabilize purge-workflows` CLI commands;
  `WorkflowStore.purge_completed_workflows()` and
  `stabilize.maintenance.purge_completed_workflows()` (#87, #89).
- `docs/guide/stability.rst`: public API, versioning, delivery guarantees as
  measured, the rules for several queue tables (#90).
- CI on Python 3.11 (declared floor) alongside 3.14; an upgrade job that
  starts work under published 0.32.1 and finishes it under 0.33.0.

### Changed (behaviour)

- `SkippableTask.execute()` no longer evaluates `is_enabled`; the engine
  evaluates it once, at StartTask. Code calling `execute()` directly no longer
  gets the check.
- Later tasks of a stage that ended early are SKIPPED (not NOT_STARTED).
- `CompleteWorkflow` no longer marks a workflow TERMINAL while any top-level
  stage is RUNNING, PAUSED, SUSPENDED or BUFFERED; a wedged stage now leaves
  its workflow RUNNING (visible) rather than failing it after 1 h.
- A `HandlerConfig` passed to `QueueProcessor` now overrides `STABILIZE_*`
  environment settings in every handler; a warning names the overridden fields.

### Upgrade notes

- PostgreSQL migration `01M4PAJCF82KCKYT5X4GMZH2XG`: adds
  `pipeline_executions.queue_table`, an index on `queue_messages`'
  `payload->>'stage_id'`, and advances `queue_messages_id_seq` past the largest
  numeric `processed_messages.message_id`. Run it before 0.33.0 workers.
- PostgreSQL migration `01M4Q8VTM40WEC4HR2X31Q07A5`: adds `pipeline_executions.config_version`.
  Run `stabilize mg-up` before 0.33.0 workers; it applies both migrations.
- SQLite migrations 4 and 5 add the same columns (applied by `create_tables=True`);
  a 0.33.0 store on an unmigrated SQLite database keeps working without them.
- `prune-processed` checks each record against the queue table: pass
  `--queue-table` once per queue table (default `queue_messages`), and
  `--queue-db-url` when the queue tables are not in `--db-url`. Without it, an
  unused queue table of the same name in `--db-url` reports every message as
  gone. Records of tables not named are kept. A processor's sweep removes only
  records of its own queue table. `WorkflowStore.cleanup_old_processed_messages`
  called without `live` keeps its 0.32 behaviour (no queue check).
- Deployments with several queue tables: start workflows through
  `Orchestrator(queue).start()`; pre-1.0 rows without `queue_table` belong to
  `queue_messages`.

## [0.32.1] - 2026-10-06

Documentation only; no code or schema change from 0.32.0 and no migration.

### Documented

- **`QueueProcessor.process_one()` / `process_all()` raise handler errors to
  the caller (#76).** When a handler raises, the message is rescheduled by
  `config.retry_delay` (15 s by default) and the exception is re-raised;
  `process_all()` stops there and a later call delivers the message again.
  `processor.start()` does the same in the background and logs instead of
  raising. A task result held because the store was unavailable (#63) is saved
  by that redelivery without executing the task again. This behaviour is
  unchanged since before 0.31.0; it was undocumented, which made a single
  `process_all()` call that hit a store error look like a regression of #63.
  See the docstrings, the README and "Errors During Synchronous Draining" in
  `docs/guide/error_handling.rst`.

## [0.32.0] - 2026-10-06

Audit release (two falsification passes; every finding reproduced live on
0.31.0 and red there for its stated reason). **Run `stabilize mg-up` with the
owner role before starting 0.32.0 workers on PostgreSQL**: one migration
rewrites the queue tables (see "Migration" below).

### Fixed

- **Transient task retries stop at `max_attempts` (#62).** The retry counter
  lived in `Message.attempts`, which every queue delivery overwrote with the
  row's delivery count, so a task raising `TransientError` on every call
  retried forever with its workflow `RUNNING` (measured: 4164 executions in
  60 s on SQLite, 1412 on PostgreSQL). The count now travels in the payload
  field `retry_count`; a task that keeps failing is `TERMINAL` after 10
  consecutive transient failures, and a `RUNNING` result resets the count.
- **A database error while saving a successful task's result no longer fails
  or re-runs the task (#63).** It was handled as if the task had raised it:
  non-transient errors marked the task `TERMINAL`, transient ones executed it
  again. When the store is unavailable (connection loss, pool timeout,
  statement timeout and the rest of the OperationalError family), the result
  is now held and saved by the redelivery without executing the task again in
  that worker process; a held result applies only to the execution that
  produced it. When the store refuses the result itself (e.g. a NUL character
  in JSONB outputs), the task completes `TERMINAL` with `Task result could not
  be stored: <type>: <error>`.
- **A re-queued task no longer forks a second execution chain (#75).** When a
  task returned `RUNNING` or raised `TransientError`, the source message was
  not marked processed in the transaction that pushed the follow-up; a failure
  of the separate mark afterwards redelivered it and the task ran on two
  chains. Both paths now mark the source atomically.
- **A message handled twice no longer commits twice.** When a message's lock
  lapsed while its worker stalled, a second worker could process it too and
  both committed. A handler transaction that marks its source message now
  rolls back if another delivery marked it first.
- **Crash recovery examines every pending workflow in its window (#64).** It
  looked at the newest 100 only. A workflow that never started is now
  recovered by re-queuing `StartWorkflow` (so its status and concurrency
  checks run), once, instead of starting its stages directly. The application-filtered path also ignored
  the recovery window; `retrieve_by_application` and
  `retrieve_by_pipeline_config_id` now honour `start_time_after` /
  `start_time_before`.
- **`Orchestrator.start` raises when it cannot store the workflow (#65)**
  instead of swallowing the error and queueing a `StartWorkflow` for a
  workflow that does not exist. On SQLite, a `store()` that failed part-way
  (e.g. on a stage insert) is now rolled back; before, the next commit on that
  connection stored the workflow with only some of its stages.
- **`QueueProcessor.stop(wait=True)` is bounded (#66).** New `timeout`
  argument (default `QueueProcessorConfig.shutdown_timeout_seconds` = 60 s);
  it returns the number of handlers still running. **Behaviour change:** a
  plain `stop()` used to wait without limit; it now returns after 60 s. Pass
  `timeout=None` (or set `shutdown_timeout_seconds=None`) for the old
  behaviour, and do not close the store while the returned count is non-zero.
  `LifecycleManager` passes its remaining budget, so its `shutdown_timeout`
  now holds on a blocked handler.
- **Deleting a workflow removes its rows (#67).** `store.delete` also removes
  the workflow's `processed_messages`, `stage_claims` and `workflow_signals`
  rows. New `Queue.purge_workflow(execution_id)` deletes its queued and
  dead-lettered messages.
- **SQLite: the default dead-letter table exists (#71).** A database set up
  with `SqliteWorkflowStore(create_tables=True)` had no `queue_messages_dlq`
  unless the private `SqliteQueue._create_table()` was called; a poison
  message then made `process_all` raise. SQLite schema migration 3 creates it.
- **SQLite queue timing is exact UTC (#73).** On SQLite 3.40 and older (the
  system SQLite of Debian bookworm, used by the official
  `python:3.11/3.12-slim-bookworm` images) with a non-UTC host timezone, the
  queue's clock was shifted by the UTC offset: west of UTC a locked message
  was polled again at once (double execution) and delays were ignored; east of
  UTC new messages were not delivered for hours. Delays could also fire up to
  1 s early, and the processed-message retention sweep (opt-in) deleted marks
  written on the cutoff's calendar date regardless of age.
- **PostgreSQL queue timing is absolute (#74).** Queue timestamps were
  `TIMESTAMP WITHOUT TIME ZONE` compared with each session's wall clock, so
  sessions with different `TimeZone` settings (PGTZ, DSN options, per-role
  defaults) disagreed by the offset (measured New York vs UTC: a 4 h stall, a
  2 h delay delivered at once, a locked message polled again). The same applies
  to one non-UTC server across a DST change. Locks and reschedules now use the
  database clock.
- **PostgreSQL queue ids are 64-bit (#72).** `queue_messages.id` was `int4`;
  after 2,147,483,647 pushes over a database's life every push failed and the
  engine stopped.

- **A canceled workflow is no longer reported complete while a stage that
  never started is still `NOT_STARTED`.** `CompleteWorkflow` could finish
  before the per-stage `CancelStage` messages; it now marks never-started
  top-level stages `CANCELED` in the same transaction as the workflow.

### Added

- `RetryableTask.get_execution_timeout(stage)` bounds a single `execute()`
  call; it defaults to the lifecycle limit, so existing tasks are unchanged
  (#68). Docs now state the `on_timeout` semantics of both limits.
- `PostgresQueue(options=PoolOptions(...))`; the same instance on the store and
  the queue gives one pool (#69). The idle cost of the poll interval is
  documented (one processor: 19.6 transactions/s at the default 50 ms).

### Migration

- PostgreSQL `01M483DVR3DS980FHS8N754CWH_queue_bigint_ids_and_timestamptz`:
  `queue_messages` and `queue_messages_dlq` ids to `bigint`, their timestamps
  to `timestamptz`. Existing values are read in the **migrating session's**
  `TimeZone`, which is right when the workers wrote them in that same zone
  (the server default, unless `PGTZ`, a DSN `options=-c timezone=...` or a
  per-role setting says otherwise). If your workers set their own zone, drain
  the queue first or run the migration with that zone. It rewrites both
  tables under an `ACCESS EXCLUSIVE` lock; they are normally small. Run it
  with workers stopped or between bursts.
- SQLite schema migration 3 (`queue_messages_dlq`, and an index on
  `processed_messages.execution_id`), applied automatically by
  `create_tables=True`.

### Rolling upgrades

- A 0.31.0 worker reading a 0.32.0 retry message ignores `retry_count` and
  behaves as 0.31.0 did (unbounded transient retries); upgrade all workers.

## [0.31.0] - 2026-09-24

### Fixed

- **`mg-up` and `mg-status` accept libpq keyword/value strings and Unix-socket
  URLs (#55).** `host=db port=5432 dbname=app user=u sslmode=verify-full ...`,
  `postgresql:///app?host=/var/run/postgresql` and `postgresql:///app` were
  refused as `Invalid database URL` although migretti and the engine connect
  with them. Strings the URL pattern does not match are now parsed by libpq's
  own parser; every URL that worked before parses as before. `schema=` works in
  both forms. An unparseable string still exits 1 without printing its password.
  Socket forms were verified at parse level; no socket server was exercised.
- **`retrieve_stage` no longer borrows a second pool connection while holding
  one (#54).** It loaded synthetic child stages through a separate checkout, so
  on a pool of size one it could not complete (`PoolTimeout`), and under pool
  pressure every stage load needed two connections. Upstream and synthetic
  stages now come from one statement on the held connection.
- **A queue message that cannot be decoded no longer crashes the poller
  (#60).** A row with an unknown message type, an unknown enum value or a field
  that fails the message contract made `poll_one` raise, on PostgreSQL and
  SQLite, so `process_all` / `process_one` raised into the embedding
  application while the row stayed on the queue. Such a row is
  now moved to the DLQ at once with `error` = `Deserialization failed: <type>:
  <cause>`, its payload kept as stored, and polling continues with the next
  message. Nothing is retried or dropped on the operator's behalf: inspect with
  `list_dlq()`, replay with `replay_dlq()`. During a rolling upgrade an older
  worker quarantines a type only the newer version knows; replay it once every
  worker is upgraded. `stabilize.queue.sqlite.deserialize_message` now returns
  `None` for every decode failure, as documented, instead of raising for some.
- **PostgreSQL DLQ moves and replays work for every payload (#60).**
  `move_to_dlq` and `replay_dlq` fetched the payload into Python and sent it
  back as a parameter, so a payload that was not a JSON object (an array was
  sent as `smallint[]`) could not be dead-lettered or replayed. Both now move
  the row server-side in one statement.
- **A failed stage write no longer leaves stale in-memory versions (#61).** When
  `store_stage` failed after its stage UPDATE (a task conflict), the stage and
  task objects kept the bumped versions although the database rolled back. On
  SQLite the non-transactional path also left that partial write in an open
  transaction for the next commit on the connection. Both backends now roll
  back and restore the versions. Inside `repository.transaction()`, rollback
  restores each task's exact prior version.

### Performance

- **Fewer statements per stage on PostgreSQL (#54, #61):** one stage 97 -> 87,
  each additional stage 87 -> 67. See `docs/guide/query_budget.rst`.
  - `store_stage` runs its optimistic-lock UPDATE first and checks for the row
    only when the UPDATE matched nothing; outcomes (update, insert,
    `ConcurrencyError`) are unchanged.
  - `store_stage` writes only the task rows whose state changed, on both
    backends, instead of rewriting and re-versioning every task on every stage
    write. Every task write goes through `store_stage`, whose stage-version
    check runs first in the same transaction, so a stale writer is still
    rejected whether or not it touched a task.
  - `get_upstream_stages`, `get_downstream_stages` and `get_synthetic_stages`
    no longer read the workflow row and every stage row of the workflow on
    each call. That workflow was attached by weak reference only and was
    garbage-collected before the call returned; the returned stages were and
    remain detached, and still carry their tasks.

### Changed

- **Upstream error bodies are passed through unchanged again (reverts #59).**
  stabilize is an orchestrator and does not apply controls on the user's
  behalf to what another service publishes. When an LLM endpoint or Highway
  answers with an error, `LLMError`, the Highway log line and the stored task
  error carry the response body exactly as the upstream sent it, as they did in
  0.30.3. If an upstream reflects request credentials in its error body, that
  text reaches the caller, and deciding what to show end users is the caller's
  call. The DSN-password protections for stabilize's own logs are unchanged.

### Security

- **`resilient-circuit>=0.8.5`**, raised from 0.8.4. Every earlier
  resilient-circuit logs some shape of malformed conninfo with its password;
  0.8.4 closed the URL shapes, 0.8.5 the rest. stabilize's own path was
  already safe from 0.30.1: it refuses an unparseable DSN before
  resilient-circuit sees it (measured: 0 of 5 such shapes reached it). The
  floor protects other code in the same process that constructs
  resilient-circuit storage itself.

## [0.30.4] - 2026-09-24

### Security

- **An upstream error could carry our own API key into errors, logs and
  stored task state (#59).** When an LLM endpoint or Highway answered with an
  error, `stabilize.llm` and the Highway task copied the response body
  verbatim: into `LLMError`, into an ERROR log line, and into the terminal
  task error that is persisted with the stage. A gateway that reflects the
  request's `Authorization` header therefore put our key in all three places.
  Reported by vellum-build-d8bbd2, who found it reaching a screen shown to
  council officers.
  - Upstream error text now has every credential we sent removed wherever it
    appears. Credential-shaped fields (`authorization`, `x-api-key`,
    `api_key`, `access_token`, `secret`) are masked whoever they belong to,
    DSN passwords are redacted, and the text is capped at 500 characters.
  - The upstream's own diagnostic (`unauthorized`, `model ... not found`) is
    kept.
  - `HTTPTask` is unchanged: its error is `HTTP <status>`, and the response
    body is a stage output by design.

## [0.30.3] - 2026-09-24

### Security

- **Most mistyped connection strings still echoed the password in 0.30.2
  (#58).** A connection string with a mistyped separator
  (`postgresql:u:<pw>@h/d`, `postgresql//u:<pw>@h/d`, or a bare
  `u:<pw>@h/d`) was quoted back by libpq in full. It contains no `://`, so
  neither the URL redactor nor 0.30.2's fragment scrub recognised it.
  - Of 446 generated malformed shapes whose raw libpq error contains the
    password, 325 still leaked on 0.30.2.
  - Any fragment of the input that libpq quotes back is now rendered from an
    allow-list: a bare word, the URL scheme, and a host with no spaces or query
    string are shown; everything else becomes `***`.
  - All 446 generated cases pass, and diagnostics such as
    `invalid connection option "HOST"` and the `+psycopg` scheme hint remain
    readable.
  - 0.30.0 to 0.30.2 each fixed the shapes I had thought of and missed others.
    The allow-list stops depending on that: it decides what may be shown, not
    what must be hidden.

- **A queue message that failed its field contract carried the rejected
  value in its traceback.** A free-form field (`signal_data`, `jump_context`,
  `instance_context`) sent with the wrong type raised `MessageContractError`
  chained to pydantic's `ValidationError`, which includes `input_value=<raw
  value>`. The processor logs failed messages with their traceback. The error
  already names the field and the reason, so the chain is now dropped.
  Reported as a class by trace-thinkpad-83589d (pydantic echoes refused input).

## [0.30.2] - 2026-09-24

### Security

- **A fragment of a password could survive redaction (#57).** In a
  keyword-form connection string with an unquoted space in the password
  (`password=abc def`), libpq quotes back the part after the space:
  `missing "=" after "def"`. 0.30.1's redaction rewrote URL userinfo and
  `password=<token>`, and the echoed fragment is neither, so it passed
  through.
  - Now the password is taken from the input string (URL userinfo, the
    `password=` value, and each whitespace-separated piece of it) and scrubbed
    from the error before anything else sees it. A diagnostic with no password
    in it, such as `invalid connection option "HOST"`, is kept.
  - The trigger is a connection string libpq cannot parse. resilient-circuit's
    environment-variable factory builds `password=...` unquoted, which
    produces exactly this string when a password contains a space.

## [0.30.1] - 2026-09-24

### Security

- **Circuit-breaker storage logged a malformed DSN's password in
  stabilize's own ERROR line (#56).** `RunTaskHandler` always builds circuit
  breaker storage from the database URL. When libpq could not parse that URL,
  the psycopg error was formatted into
  `PostgreSQL circuit breaker storage unavailable (ProgrammingError: ... u:<password>@...)`.
  - With `STABILIZE_CIRCUIT_STORAGE_STRICT=1`, the raised error and its chain
    carried the password instead.
  - resilient-circuit logged it as well: 0.7.0 as "Failed to ensure table
    exists", 0.8.2 and 0.8.3 as "Failed to verify circuit breaker schema".
  - A `+psycopg` suffix was stripped first, so that one form was spared;
    `+asyncpg`, and any other string libpq cannot parse, was not.
  - Now the URL is parsed before it reaches resilient-circuit, the failure is
    reported with `u:***@`, and there is no exception chain. resilient-circuit
    never receives the string, so this also protects anyone still on
    resilient-circuit below 0.8.4.
- **Correction:** the 0.29.1 announcement said a sweep found no stabilize code
  that logs a DSN. The sweep matched `logger(..., exc)` and missed an exception
  formatted into an f-string argument, which is exactly how this path did it.

### Changed

- An upper-case URL scheme (`POSTGRESQL://`) for circuit-breaker storage is
  lower-cased before use. libpq rejects the upper-case form, so it previously
  reached resilient-circuit only to fail.

## [0.30.0] - 2026-09-24

### Security

- **A PostgreSQL DSN that libpq cannot parse is refused before any pool
  exists, so its password no longer reaches your logs (#53).** Before, the
  malformed string went to psycopg_pool, which retried and logged libpq's
  parse error at WARNING on every attempt. libpq quotes the unparsed input
  back, password included. Measured with a `postgresql+psycopg://` DSN: 14 of
  28 log records carried the password, and the caller got a clean PoolTimeout
  after the acquire timeout, so an audit of your own except-blocks found
  nothing. Now `get_postgres_pool` raises at once:
  `ValueError: PostgreSQL connection string could not be parsed: ... u:***@...`
  with no exception chain. No pool is created and nothing is logged.
- **`resilient-circuit>=0.8.4`**, raised from 0.8.2. 0.8.2 and 0.8.3 log a
  malformed conninfo with its password.

### Added

- **`stabilize mg-check-grants --role ROLE [--db-url URL]` (#44).** Reports
  which engine tables the role cannot SELECT, INSERT, UPDATE or DELETE, a
  missing USAGE on the schema, and a missing USAGE on each table's serial
  sequence (INSERT needs it).
  - The table set is read from the migrations shipped in the package, so it
    follows new tables without anyone updating a list.
  - Exit codes: 0 when complete, 1 when anything is missing, 2 when the role
    does not exist or the check cannot confirm a table owner's own access.
  - Run it at deploy time as a user that can read the catalogue.
  - Not covered: the event-store tables and `task_leases`. The engine creates
    those at runtime, not through the migrations.
- **`stabilize[c]` (#45).** Installs `psycopg[c]`, the compiled driver linked
  against the system libpq. It needs `pg_config` and a compiler at install
  time, so it is not part of `all`. No extra declares `psycopg[binary]`.

### Changed

- **`mg-up` and `mg-status` state which driver will open the connection (#47).**
  They print the psycopg version, its implementation, the libpq version, and
  whether that libpq is the system one or bundled inside psycopg-binary. If
  that cannot be determined, they refuse to connect.
- **An import error is no longer reported as "psycopg not installed" (#47).**
  The install hint now appears only when psycopg itself is absent. Any other
  ImportError, such as a `psycopg_c` whose version does not match the
  installed psycopg, propagates with its own message. Before, it was reported
  as "psycopg not installed", on a host where psycopg was installed.
- **Database errors printed by the CLI are redacted.**
- **Fewer database round trips per stage (#46).** A one-stage workflow on
  PostgreSQL now issues 97 SQL statements instead of 110, and each additional
  stage 87 instead of 97.
  - Each message was marked processed twice: once inside the handler's
    transaction and once by the processor afterwards. The processor now skips
    its mark only when a committed transaction on the same thread already
    marked that exact message. A handler that does not mark still gets the
    processor's mark.
  - `process_all` counted the queue before every message. It now counts only
    when no message was ready, and still stops only when the queue is empty.
  - `tests/test_query_budget.py` fails if either number rises.
    `docs/guide/query_budget.rst` has the per-statement breakdown and what is
    left (#54).

## [0.29.1] - 2026-09-23

### Fixed — PostgreSQL connection pools leaked in 0.25.0 through 0.29.0 (#51)

- **`PostgresQueue` took one pool hold per operation and released one on
  `close()`, so its pool was never closed.** `_get_pool()` called
  `get_postgres_pool()` at 14 sites, and every call registered a holder. After
  N operations a queue needed N `close()` calls to release its pool. No caller
  did that, and no caller could have known to.

  With a constant DSN the leak is bounded at one extra pool per process: 5
  connections, up to 15. With a DSN that varies per tenant, for example
  `options=-c search_path=<tenant>`, every tenant gets its own pool, each of those
  pools leaks, and connections grow with the number of tenants. One platform
  hit its role's `connlimit` of 40 and was down for three days. The warning
  psycopg_pool printed was read as noise. **Read it:** "the pool was deleted
  while still open" means a pool was never closed.

  Introduced by 3bfa497 (0.25.0), which added holder-counted pool lifetimes.
  **Affected: 0.25.0 – 0.29.0. 0.24.x and earlier are not affected.**

- **`close()` released holds by DSN, not by pool.** `close_postgres_pool(dsn)`
  took one hold off **every** pool on that DSN. Closing a queue could therefore
  close a store's pool that had different options. On 0.29.0 this happened even
  when the queue had never performed an operation. A second `close()` took a
  hold that belonged to another owner.

  Now `PostgresQueue`, `PostgresWorkflowStore` and `PostgresEventStore` each
  acquire their pool once, at construction. `close()` releases exactly that
  pool's hold, exactly once per owner, through the new
  `ConnectionManager.release_postgres_pool(pool)`. A repeated `close()` does
  nothing. `close_postgres_pool(dsn)` is unchanged, for callers that already
  depend on it.

  Verified against a real PostgreSQL: on 0.29.0, holders went from 5 to 6 over
  15 operations, and one `close()` left the pool open. On this release the
  count stays at 1, and one `close()` closes the pool. `tests/test_queue_pool_holder.py`:
  7 of 9 fail against 0.29.0 (the 2 that pass are controls), and all 9 pass
  here.

### Upgrade notes

- **Go straight from ≤0.24.x to 0.29.1.** Any version from 0.25.0 to 0.29.0
  has the leak.
- **Pools have been keyed on DSN + pool options since 0.25.0.** This release
  does not change that. A pool taken with an explicit
  `get_postgres_pool(dsn, min_size=…, max_size=…)` is a different pool from the
  default one shared by `PostgresQueue(dsn)` and `PostgresWorkflowStore(dsn)`.
  On 0.24.x and earlier they were the same pool. Budget up to `max_size`
  connections (default 15) per distinct key, per process. Release an explicit
  hold with `get_connection_manager().release_postgres_pool(pool)`.
- **Correction to an advisory sent for this defect.** It said that 0.21.1 to
  0.25.2 discard URL query parameters. Only the CLI did: `mg-up` and `mg-status`
  in 0.25.2 and earlier rebuilt the conninfo string and dropped `sslmode`,
  `sslcert`, `sslkey` and the other query parameters (fixed in 0.26.0). The
  runtime engine has always passed the DSN to libpq unchanged, in every version.

## [0.29.0] - 2026-09-20

### Upgrade notes — observable behaviour change

- **A stage whose planning fails now reports failure instead of success (#50).**
  This is the one item here that can change what an existing pipeline reports.

  When planning a stage raised — a `StageDefinitionBuilder` that throws, an
  unknown reducer name, an ancestor-output failure — the engine recorded the
  error in `stage.context["exception"]`, set
  `context["beforeStagePlanningFailed"] = True`, and then completed the stage as
  **SUCCEEDED**. The flag was written at one site and read by none, and
  `determine_status()` returns SUCCEEDED for a RUNNING stage with no tasks.

  So the workflow reported success having run nothing, with the real error
  sitting in context where nothing looked.

  `determine_status()` now consults that marker and classifies through the
  existing `failure_status()`, so `continuePipelineOnFailure` and `failPipeline`
  are honoured as they are for any other failure.

  **What this means for you:** a pipeline that has been failing to plan and
  reporting green will now report red. The failure was always there; only the
  reporting changes. If a workflow turns red on this upgrade, read
  `stage.context["exception"]` — the cause has been recorded all along.

  This also corrects a claim made in the 0.28.x notes: an unknown reducer name
  was said to fail the workflow at runtime. It did not. It succeeded silently.

### Fixed

- **Signal storage latched off permanently after one transient fault (#48).**
  Shipped in 0.28.2. `supports_signal_storage()` cached a negative answer with
  no expiry, so a pool blip, a momentary permission change during a migration or
  a brief network stall degraded signal storage for the **life of the worker
  process** — reintroducing the unbounded `stage_executions.context` growth that
  issue 15 capped, with the warning firing once.

  A negative answer now expires after a 30s cooldown and the table is re-probed;
  recovery is logged at INFO. The guard blocks *and* releases.

  The probe that covered this tested only the block direction: it used two
  different roles, which reads as "both directions" and is not. It now takes one
  store through revoke → unusable → restore → **resumes**.

- **An unregistered stage type silently produced a no-op stage (#49).** A stage
  whose type has no registered `StageDefinitionBuilder` fell back to
  `NoOpStageBuilder`, so a caller who wrote a builder and forgot
  `register_builder()` got zero tasks and a SUCCEEDED workflow.

  `stage.type` is a free-form label and a multi-instance parent is legitimately
  taskless, so refusing unregistered types is not available — it would break
  essentially every workflow. Instead, following `STABILIZE_MERGE_STRICT`'s
  shape: the engine now **warns**, naming the stage, the type and the remedy.
  Set `STABILIZE_STRICT_STAGE_TYPES=1` to make it an error. Declared
  coordinators (`mi_config`) are exempt.

- **`examples/benchmark-overhead.py` could never pass.** It targets its own
  loopback server, which `HTTPTask`'s SSRF guard blocks by design. It now opts
  in with `allow_private_urls`, which is what a caller targeting a private
  address is supposed to do. The engine was correct; the example was not.

### Changed

- `audit/evaluations/run_all.sh` distinguishes **skipped** from **failed**. A
  probe needing a PostgreSQL container on a machine without Docker reported
  identically to a probe that failed.
- New `make probes-sqlite` / `probes-postgres` / `probes`, and `make check` now
  runs the Docker-free probe set. The probe suite — this repo's audit evidence —
  was previously run by no target at all.
- `make check` records a gate stamp keyed to a fingerprint of the source tree,
  and `scripts/release.py` skips its test stage when that stamp matches. A skip
  now rests on evidence that these exact bytes passed, rather than on
  `--skip-tests` asserting it. The stamp is refused if the tree changes while
  the gate runs.


## [0.28.2] - 2026-09-20

### Fixed

- **0.28.1 broke every deployment whose runtime role has per-table grants.**
  #16 made `set_stage_status` call `pending_signal_count` on every stage
  completion, which reads `workflow_signals`. A role granted privileges on the
  previously-known table set has none on that table, because nothing referenced
  it before 0.28.1, so the workflow died mid-flight with
  `InsufficientPrivilege` -- at stage completion, not at startup.

  `supports_signal_storage()` returned `True` on the strength of the backend
  class. The caller needs an answer about the connection: can this session reach
  that table. Different layers, same `True`. Support is now established by using
  the table once and is withdrawn when it cannot be used, so an unreachable
  table degrades to the pre-0.28.1 stage-context buffer instead of failing the
  workflow.

  The warning names where the data went, not merely that a fallback happened:
  a deployment that protects `workflow_signals` with row-level security while
  leaving `stage_executions` unprotected moves signal payloads outside that
  boundary, and "falling back to stage-context buffering" does not say so.

- **A signal could be dropped with no error.** `supports_signal_storage()` is
  checked before the write, so an unreachable table correctly takes the context
  path -- but if the check said yes and the write then failed, the caller had
  already committed to the store branch and the signal was lost silently.
  `buffer_signal` returns the row id, the caller checks it, and a zero falls
  through to the context buffer. Replacing a crash with a quiet data-loss path
  would have been worse than the crash.

- **A redelivered signal buffered twice.** The store-backed branch never called
  `mark_message_processed`; the context branch did. Now both do.

- **`mg-up` found no migrations from a source checkout (#42).** `get_migrations`
  resolved only through `importlib`, but the `.sql` files live at the repository
  root and are force-included into the wheel at build time, so a checkout found
  zero and reported "No migrations found in package" -- which reads as "this
  version ships none". It now falls back to the repository root, and when
  neither location has them, names both.

  The suite could not have caught this: `tests/test_cli_schema.py` monkeypatches
  `get_migrations` with a working replacement in three places.

### Changed

- The probe runner derives its list from the directory instead of carrying a
  hand-maintained copy. Four probes sat outside it and were counted as coverage,
  including the one for #16 and the only one that runs as a least-privilege role
  -- which is what caught the regression above.


## [0.28.1] - 2026-09-20

### Fixed

- **Schema verification asserted existence, not resolution (#43).** SHIPPED IN
  0.28.0 and reproduced against that published wheel. `_verify_schema` queried
  `information_schema` with no schema filter, so it was satisfied by a table in
  a schema the engine would never touch — a check that passes while resolving
  elsewhere, which is worse than no check because it converts absent protection
  into false confidence.

  Getting it right took four steps, each of the first three looking complete:

  1. `information_schema`, no schema filter — what 0.28.0 shipped
  2. `to_regclass` — right question, but only "resolves to anything"
  3. namespace compared against `schema=` — fires only when `schema=` is set,
     and a DSN `options` segment beats `schema=`, so callers following our own
     documented advice set no schema and got no protection
  4. with no schema configured, all tables must resolve to ONE namespace; a
     shadow of a single table splits them and is refused, naming which

  A fifth case is a **boundary, not a defect**, and is documented as one: a
  shadow of ALL the tables resolves consistently and passes — measured,
  `resolved_schema()` returning `'public'` while the real tables sit elsewhere.
  No engine-side check can close that without a configured expectation, so
  `PostgresEventStore.resolved_schema()` is exposed and its docstring states
  plainly that reading it is the only cover.

  Note for anyone writing a similar check: `to_regclass(name)::text` renders
  UNQUALIFIED exactly when the schema is on the search_path — the healthy case —
  so asserting a qualified name fails when everything is correct, and the
  obvious repair then accepts a shadow in any schema. Assert the namespace from
  `pg_class`/`pg_namespace`, never a rendered name.

- **Persistent signals move out of stage context into `workflow_signals` (#16).**
  Buffering appended to `stage_executions.context["_buffered_signals"]`, the
  structure issue 15 had to cap at 1000 entries because it grew unbounded, and
  which every consumer reading that column can see. `create_signals_table` and
  the buffer/consume/pending helpers existed and had **no callers at all**, so
  the table was created by migration on PostgreSQL and did not exist on SQLite.

  `WorkflowStore` gains `buffer_signal`, `consume_signal`,
  `pending_signal_count`, `discard_signals` and `supports_signal_storage`, all
  concrete with `0`/`None`/`False` defaults rather than abstract, so an
  out-of-tree store keeps importing and falls back to the context buffer.

  Consumption **dual-reads, context first**: a signal buffered before this
  change drains rather than sitting behind everything written since. Nothing
  rewrites rows that still carry `_buffered_signals`.

  PostgreSQL consumption is a single statement — `UPDATE ... WHERE id = (SELECT
  ... FOR UPDATE SKIP LOCKED LIMIT 1) RETURNING` — so two workers racing on one
  suspended stage cannot both claim a signal, and a crash between claim and read
  cannot consume one without delivering it.

### Consumer impact

- `context->'_buffered_signals'` stops appearing on NEW rows. Existing rows keep
  theirs and nothing rewrites them, so a query reading that key by name will
  quietly return null for new rows while continuing to work for old ones —
  the shape that produces a wrong conclusion rather than an error.


## [0.28.0] - 2026-09-20

Nine defects, every one reproduced against the PUBLISHED 0.27.0 artifact from
PyPI before being fixed, and each carrying a probe in `audit/evaluations/` shown
to fail on 0.27.0 and pass here. Six were found by consumers asking questions
next to the thing rather than by an audit of this repo.

### Upgrade notes — observable behaviour changes

- **`PostgresEventStore(dsn)` no longer creates its own tables.** `create_tables`
  now defaults to **False**. A store constructed against a schema that is absent
  or out of date raises `EventStoreSchemaError` at construction, naming the
  missing object and printing the exact, schema-qualified DDL to apply. Pass
  `create_tables=True` to restore the old behaviour, or apply `setup_ddl()` as
  the migration operator.

  Why: a library that issues DDL from a constructor forces every consumer to
  grant its runtime role a standing CREATE privilege, and that grant then
  consents to whatever DDL a later release decides to run. On 0.27.0 the
  constructor also ran `ALTER TABLE events ADD COLUMN commit_xid` and a
  non-`CONCURRENTLY` `CREATE INDEX`, which takes ACCESS EXCLUSIVE on the events
  table.

- **`STABILIZE_TASK_LEASE` now fails closed.** When the flag is set and the lease
  manager cannot be initialised, the engine raises `TaskLeaseUnavailableError`
  instead of logging a warning and continuing. Previously a bare
  `except Exception` disabled leasing silently — including on a typo in
  `STABILIZE_TASK_LEASE_TTL_SECONDS` — so an operator who asked for
  single-execution across processes did not have it and had no way to tell.

- **A malformed queue message is now rejected at the boundary.**
  `create_message_from_dict` validates fields against their declared types and
  raises `MessageContractError` naming the field. Previously it was a bare
  `message_class(**data)` splat: `attempts="three"` constructed silently and
  raised `TypeError` far away in the retry path, reaching the DLQ attributed to
  whatever code touched it. Caller-owned payload (`context`, `outputs`) is
  deliberately unvalidated.

- **`cancel_remaining=True` now raises `NotImplementedError`** rather than being
  accepted and ignored. It is not implementable in this engine: every instance of
  a fixed multi-instance stage is dispatched when the parent completes, so by the
  time an N-of-M threshold is reached the remaining instances are already
  RUNNING, and there is no cancellation channel into a running task. Measured at
  count=5 and count=20; an admission-time check was also tried and is reached for
  every instance before any completes.

- **`mg-up` and `mg-status` now print the configuration source** and the
  redacted resolved target before connecting. `mg.yaml` is a filename migretti
  owns and reads from the working directory too, so a bare `stabilize mg-up` in
  a repo configured for migretti silently adopted that file.

### Fixed

- **`create_dynamic(initial_count > 0)` cleared `allow_dynamic` (#35).** It
  delegated to `create_fixed`, which replaces `mi_config` wholesale and knows
  nothing about dynamic growth, so the documented WCP-15 example produced a
  parent that refused every later `AddMultiInstance` at WARNING.

- **Engine-written context keys are enumerated and frozen (#37).** The defect was
  never that `_hydrated_keys` leaked; it is that `context` had no published
  boundary between caller data and engine bookkeeping, so every engine addition
  was a silent behaviour change. `models/stage/engine_keys.py` publishes all 38;
  `tests/test_engine_context_keys.py` fails when an unregistered key appears or a
  registered one stops being written. 36 of the 38 are now stripped from a task's
  `INPUT`; `_signal_name` and `_signal_data` stay visible because WCP-24 delivers
  a signal to a suspended task through context.

  An `_engine` envelope was designed for this and **withdrawn**: engine keys
  legitimately vary by execution path, so nesting them stabilises no consumer's
  key count, and under a no-migration commitment historical rows keep the old
  shape indefinitely. The enumeration delivers what the envelope was chosen for
  and covers every key rather than three.

- **The dependency manifest did not match the code, in both directions (#36).**
  `PyYAML` was imported by `cli/config.py` and declared nowhere, so `mg-up` and
  `mg-status` exited 1 on an `mg.yaml` host; it is now declared in a new `cli`
  extra. `psycopg-pool` arrived through psycopg's own `[pool]` extra and is now
  declared explicitly. `pydantic` was declared and imported nowhere — it is
  **kept**, because the declaration was intent that was never implemented, and
  issue 41 implements it.

- **`workflow_signals` is created on SQLite (#16, partial).**
  `create_signals_table` existed and was never called, so the table was created
  by migration on PostgreSQL and did not exist at all on SQLite. The storage move
  itself is still open.

- The `pyproject.toml` dependency comment claimed a cap here is the estate-wide
  binding constraint. It is not: bulkman pins `resilient-circuit[postgres]<0.9`,
  deliberately, because it drives a private attribute. Corrected to name the
  location and the reason.

### Added

- **`tests/test_dependency_manifest.py`** compares imports against declarations
  in both directions, with a test proving the scanner can find an import it is
  pointed at, and a self-expiring exemption map. That map caught its own stale
  entry within the same session.

- **24 probes in `audit/evaluations/`**, each carrying controls that fail if the
  probe goes vacuous. New here: task-lease fail-closed, event-store DDL, message
  contract, structured loops, engine-key runtime census across four graph shapes,
  dynamic multi-instance, and multi-tenant RLS.

- **Multi-tenant RLS is pinned by a test (#20).** Two tenants on separate
  per-tenant DSNs against real PostgreSQL, with `tenant_id` defaulted from a GUC
  under RESTRICTIVE policies: both workflows succeed, each tenant sees only its
  own rows, and `FOR UPDATE SKIP LOCKED` is permitted. Note for deployers: a
  purely RESTRICTIVE policy set denies everything, because restrictive policies
  only subtract from permissive ones — a correct deployment needs a permissive
  grant alongside the restrictive tenant constraint.

### Known limitation, unchanged

- Stage context is persisted verbatim and is a bind parameter on every state
  transition, so anything a caller places there is readable by anyone with
  SELECT on `stage_executions`. This is a deliberate scope boundary (#17): the
  orchestrator records what it is handed. Redaction at the persistence boundary
  was implemented and reverted on measurement — handlers re-read stage state
  during execution, so it starves the running task, which receives the literal
  string `***REDACTED***` while the workflow reports SUCCEEDED.

## [0.27.0] - 2026-09-20

Ten orchestration defects, found by a three-pass adversarial audit. Every one was
reproduced through the public API before being fixed, and each carries a probe in
`audit/evaluations/` that has been shown to fail as well as pass.

### Upgrade notes — observable behaviour changes

These are corrections to defects, but they change what existing workflows do.
Read these before upgrading:

- **A de-selected branch no longer runs, and neither does anything behind it.**
  Previously a branch deeper than one stage ran even when its split de-selected
  it, because SKIPPED counted as "upstream satisfied". If a pipeline was relying
  on that, the branch it wants must now be selected by the split's condition.
- **A join whose every branch was de-selected is now SKIPPED rather than
  executed.**
- **`MULTI_MERGE` now fires once per upstream** instead of once in total. A stage
  using it will execute N times where it previously executed once.
- **A re-entered stage now re-reads its ancestors** instead of keeping the first
  value it saw. Jump-based retry loops that silently never converged will now
  converge — and will run to their real exit condition rather than failing at the
  jump budget.
- **Structured loops execute.** `LoopBuilder` workflows previously died on
  `TaskNotFoundError`; they now run, so a graph built with one will do work it
  did not do before.
- `stageEnabled=False` deliberately still does **not** prune: a disabled stage in
  a linear pipeline continues to let its successor run.

Not fixed in this release, and still broken: multi-instance `cancel_remaining`
has no runtime reader, so the remaining instances run to completion; and
`create_dynamic(initial_count > 0)` clears `allow_dynamic`, so later
`AddMultiInstance` messages are refused. Both are now flagged in the docs and the
agent prompt rather than reading as working features.

### Fixed

- **A re-entered stage now observes fresh upstream outputs (#27).** `_plan_stage`
  merged ancestor outputs, let the stage's own context override them, then
  persisted the merged result back onto the stage — so the first value a stage
  ever saw for a key was frozen into its row and shadowed every later upstream
  output.

  This made every jump-based retry loop structurally unable to observe progress.
  Reproduced through the documented `jump_to` pattern (WCP-10), no `LoopBuilder`
  involved:

      upstream produced attempts = 11
      checker observed each pass = [1,1,1,1,1,1,1,1,1,1,1]
      workflow = TERMINAL

  The upstream had incremented to 11 and its persisted outputs said so; the
  downstream saw 1 on all eleven passes, so its exit condition could never become
  true. It exhausted the jump budget and the workflow failed with a misleading
  "Max jump count exceeded". Callers could not work around it — the stage is
  reloaded from the store before a task's result is processed, so in-place
  context mutation is discarded.

  Hydration now records which keys came from ancestors; on a later plan those
  keys yield to the current ancestor value. A key set directly on the stage still
  wins, and a stage planned only once is unaffected — the new path is reached
  only on re-entry. After: `[1, 2, 3]`, three iterations, `SUCCEEDED`.

- **The event read path tolerates events written by a newer build (#28).** Five
  unguarded `EventType(...)` sites raised `ValueError` on an unrecognised string,
  and the exception escaped row-to-event conversion — so a single unknown row
  failed the *entire* query, taking out replay, `WorkflowStream` and every
  durable subscription over that store, not just that event. Separately,
  `EventMigrator.migrate` walked only forward, so an event from a newer schema
  fell through unchanged and was applied with the wrong field layout, silently.

  Unrecognised types now resolve to `EventType.UNKNOWN` with the original string
  preserved in `data["_raw_event_type"]`; a newer schema is refused under strict
  migration and skipped during replay.

  No behaviour change — no code path today can produce either condition. This
  ships ahead of any new event type deliberately: without it, a rolling deploy or
  a mixed-version fleet would have older readers crash on rows newer writers
  produce.

- **PostgreSQL durable subscriptions no longer lose an event whose transaction
  commits out of sequence order (#29).** `events.sequence` is `BIGSERIAL`,
  assigned at INSERT and not at COMMIT, so a reader advancing its cursor to the
  highest visible sequence stepped over a lower sequence still held open by
  another transaction. When that transaction committed, its event sat below the
  cursor and was never delivered — silently and permanently. Because events join
  the workflow state transaction, those transactions are long-lived, so the
  window was wide rather than theoretical.

  Reproduced on PostgreSQL 16; the probe shows both strategies in one run:

      delivered (commit cursor):   ['slow-09a63f', 'fast-90d330']
      delivered (sequence cursor): ['fast-90d330']

  Delivery is now ordered by a `commit_xid` column against a
  `pg_snapshot_xmin()` watermark — the lowest transaction id still in progress,
  and therefore a frontier nothing can later commit beneath. Events written
  before the column exists remain deliverable.

  Requires PostgreSQL 13+ for `xid8`; below that the engine keeps the sequence
  cursor and logs a warning naming the loss mode. SQLite is unaffected, its
  write lock having always made commit order equal sequence order.

  The tradeoff, stated rather than hidden: delivery is held behind the oldest
  in-flight write transaction, so one long workflow transaction delays
  subscription delivery.

- **The event log now records suspension, jumps, retries and who acted (#30).**
  Seven recorder methods shipped with live replay branches and **zero call
  sites**, and there was no event type for suspension at all. The operational
  consequences: a human-approval wait was an unexplained silence between
  `task.started` and `task.completed` and replayed as RUNNING, so an operator
  could not tell "waiting on a person" from "stuck"; a workflow that looped
  forty times replayed as though it ran once; and a retry storm was invisible.

  Separately, every event in the system was attributed to `"system"` — the
  recorder's context function accepted an actor, but the handler wrapper
  dropped it — so "who released the production gate" had no answer on any
  surface.

  Now recorded: `stage.suspended`, `stage.resumed` (carrying the signal name),
  `jump.executed` (with the jump type, including restarts), and `task.retried`.
  Each is written inside the transaction that commits the state it describes,
  so a rollback cannot leave a phantom event. `hitl.approve`/`reject`/
  `send_signal` take an optional `user=`, carried on the message rather than
  merged into `signal_data` — which tasks expose verbatim as outputs — and
  recorded as the event actor. Replay understands suspension, so a waiting
  workflow replays as SUSPENDED rather than RUNNING.

  Actions with no known identity still record as `"system"`; no actor is
  invented.

- **Structured loops (WCP-21) execute for the first time (#31).**
  `LoopBuilder` emitted stages naming `LoopConditionTask` and `LoopBackTask` —
  classes that existed nowhere in the codebase — so every loop built by the
  public API died at its first condition check with `Task type not found` and
  the workflow went TERMINAL. `LoopBuilder` is exported, documented in the
  guide, and emitted verbatim by `stabilize prompt`, the reference the README
  tells you to hand your coding agent. It had no tests.

      while_loop("i < 3")     -> body ran with i = [0, 1, 2]   SUCCEEDED
      while_loop("i < 0")     -> body ran 0 times              SUCCEEDED
      while_loop(max_iter=4)  -> 4 runs, FAILED_CONTINUE       SUCCEEDED
      repeat_until("i >= 2")  -> body ran with i = [0, 1]      SUCCEEDED

  Reaching `max_iterations` now exits the loop and continues past it, carrying
  `loop_exhausted` downstream and recording the failure in the terminating
  stage's status, rather than exhausting the generic jump budget and failing the
  workflow with a misleading "Max jump count exceeded". A condition referencing
  an identifier nothing publishes fails loudly instead of spinning to the bound.

  `TaskRegistry` now seeds the task classes the engine's own builders emit; a
  caller registering the same name still takes precedence. This also fixes
  `WaitStageBuilder`, whose `WaitTask` existed but was never registered.

  Nested loops work too (#32): an inner loop gets a full, independent budget on
  every pass of the outer loop. That needed the deterministic merge above, and
  the loop condition publishing its iteration counter — a loop-back was
  otherwise counting up from its own copy, left over from the previous outer
  pass, and reaching a tight inner bound early.

- **The ancestor-output merge is deterministic across processes (#26).** Both
  backends seeded a topological sort from a `set`, and Python randomises string
  hashing per process — so which ancestor won a key collision in a diamond
  depended on which worker planned the stage. Two replays of the same workflow
  could disagree:

      before:  4 from_b / 4 from_c    across 8 hash seeds
      after:   8 from_c               deterministic

  The algorithm was duplicated verbatim in both backends and is now shared, so
  they cannot drift apart again.

  A stable tie-break alone would not be enough: with a total order imposed, the
  winner becomes whichever `ref_id` sorts last, so renaming two branches would
  silently change which value survives. The merge now also **reports** a
  collision between ancestors with no path between them, naming both ancestors
  and both values, and stating that the tie-break is a convention rather than a
  semantic. `STABILIZE_MERGE_STRICT=1` raises instead of warning.

  The repository's own guard against this ran all ten of its iterations inside
  one interpreter, where hash order is fixed, so it could never fail. It now
  spawns subprocesses.

- **A jump's context survives re-entry hydration.** The re-entry fix above makes
  a stage prefer its ancestor's value over its own stale copy, which is right in
  general — but a jump's carried context is a deliberate write, not a stale copy,
  and was being overwritten by it. A loop-back carrying a fresh counter had it
  reset to the enclosing scope's value. The jump now exempts the keys it writes,
  for the following plan only.

- **A de-selected branch no longer executes, and a join with no live branch no
  longer fires (#33).** An OR-split marked its non-activated children SKIPPED,
  but SKIPPED counts as "upstream satisfied" — so the rest of that branch ran
  anyway. A documented XOR-split gate was therefore not a gate: a disabled
  production deploy still deployed. A join whose every upstream branch had been
  de-selected also fired, executing a merge point on a path no token reached.

      before:  two-deep split   -> ran ['dead2', 'live', 'live2', 'root']
               all-pruned join  -> ran ['live', 'orjoin', 'root']
      after:   two-deep split   -> ran ['live', 'live2', 'root']
               all-pruned join  -> ran ['live', 'root']
               diamond control  -> ran ['join', 'left', 'root']

  The decision is made at each child's own readiness evaluation, the only place
  where all of that child's upstreams are visible — a child with another live
  parent still carries a token. Pruned stages become SKIPPED, so there is no new
  status and no change to persisted shapes, and absence of a marker means live,
  so a workflow upgraded mid-run behaves exactly as before.

  Also removed `_record_activated_branches`, which iterated a partial workflow
  that never contained the downstream join — so it wrote nothing — and wrote
  outside its caller's transaction.

  **Behaviour change:** a join with no live branch is now SKIPPED rather than
  executed, and a de-selected subtree no longer runs. `stageEnabled=False`
  deliberately still does not prune, so a disabled stage in a linear pipeline
  continues to let its successor run.

  MULTI_MERGE (WCP-8) still fires once rather than once per upstream completion;
  that needs a separate re-arm design and is not part of this change.

- **MULTI_MERGE (WCP-8) fires once per upstream completion (#34).** It was
  implemented as a readiness predicate that returned READY whenever *any*
  upstream completed, with the firing bookkeeping delegated to a caller branch
  that was never written — so the 2nd..Nth triggers were swallowed and the stage
  behaved as an AND-join that ignored its other parents.

      before:  mm ran 1x for 3 upstreams
      after:   mm ran 3x, each upstream consumed exactly once

  `start_stage/handler.py` has a post-claim, per-join-type firing hook with
  branches for DISCRIMINATOR and N_OF_M; it has had none for MULTI_MERGE since
  the commit that created all three. The re-arm happens at **completion**, not
  when the next token arrives: the token typically arrives while the stage is
  still RUNNING, and `RestartStage` already refuses to re-arm a non-terminal
  stage for exactly that reason. `StartStage` gained a trailing defaulted
  `triggering_upstream_ref_id`, so a firing can tell which branch triggered it
  via `context["_mm_trigger"]`.

  Three limits, now stated in the guide, the enum docstring and the agent-facing
  prompt rather than implied: firings are **serialised**, not concurrent;
  `stage.outputs` holds the **last** firing with earlier ones archived in
  `context["_mm_firings"]`; and the multiplicity **does not propagate** — the
  merge stage's own downstream runs once, since carrying a thread of control per
  token would need a separate stage row per token.

### Security

- **Stage-level messages are now scoped to the workflow they name (#25).**
  `with_stage` resolved `message.stage_id` by primary key and never compared the
  resolved stage's workflow to `message.execution_id`, and no handler did either.
  Every `StageLevel` message was affected: `SignalStage`, `CancelStage`,
  `SkipStage`, `JumpToStage`, `RestartStage`, `ResumeStage`, `AddMultiInstance`.

  Reproduced through the public API alone — two workflows each suspended on an
  `ApprovalTask`, then
  `hitl.approve(queue, execution_id=B.id, stage_id=<A's stage id>)` released
  **workflow A's** approval gate:

      before: A=SUSPENDED B=SUSPENDED
      after:  A=SUCCEEDED outputs={'approved': True, 'approval': {'by': 'caller-in-B'}}

  The gate was the only thing separating two workflows' human approvals, because
  an approval URL has to carry an internal stage ULID — `hitl` offers no
  correlation-key alternative. The dedup row was also written under the *sending*
  workflow's id, so the trail attributed A's approval to B.

  A mismatched message is now refused: the stage is not mutated, the message is
  marked processed so it is not redelivered, an `InvalidStageId` marker is
  emitted, and a WARNING names both the claimed and the actual workflow. No
  shipped code path passes a deliberately mismatched `execution_id`, so
  correctly addressed messages are unaffected — verified in both directions on
  SQLite and PostgreSQL.

  `hitl.send_signal`, `approve` and `reject` accept an optional `store=`; when
  given, a cross-workflow stage id raises `ValueError` at the call site instead
  of being refused asynchronously. This is additive and opt-in.

  Found by the refutation pass of the 2026-09-19 orchestration audit. Probe:
  `audit/evaluations/probe_stage_message_ownership.py`, registered in
  `run_all.sh` and verified to go red with the guard removed.

## [0.26.0]

### Security

- **`mg-up` and `mg-status` no longer discard the TLS settings from the
  database URL.** `parse_db_url()` kept only host, port, user, password,
  dbname and stabilize's own `schema`. **Every other query parameter was
  dropped**, including `sslmode`, `sslrootcert`, `sslcert` and `sslkey` — so a
  URL asking for `sslmode=verify-full` reached a TLS-mandatory database with
  no TLS settings at all, silently. An operator who asked for a security
  control got no control and no warning; the server reported "connection
  requires a valid client certificate", then "no encryption".

  Reported by trace-thinkpad-83589d against 0.25.2. All query parameters now
  pass through to libpq; the URL's own components still win over a same-named
  query parameter, and `schema` remains stabilize's and is not forwarded.

  Verified live against a server with SSL off, both directions: no `sslmode`
  connects, `sslmode=require` is refused with "server does not support SSL,
  but SSL was required", and `sslmode=disable` connects again — so the guard
  is honouring the parameter rather than failing blanket.

  `connect_timeout`, `application_name` and every other libpq parameter were
  dropped by the same code and are fixed by the same change.

### Changed

- **No upper bound on `bulkman` or `resilient-circuit`.** A cap here is the
  binding constraint estate-wide, because stabilize is pulled in transitively
  almost everywhere, and it blocks their fixes from reaching anyone. Floors
  are now their current releases: `bulkman>=2.0.4`, `resilient-circuit>=0.8.2`.

  The tradeoff, stated rather than hidden: a future breaking major installs
  silently. The engine is built to survive that rather than prevent it — a
  breaker store it cannot construct is reported at ERROR naming the
  consequence, and `STABILIZE_CIRCUIT_STORAGE_STRICT=1` makes it a startup
  failure instead of process-local state.


## [0.25.2]

### Fixed

- **A DSN carrying its own `options` is no longer overridden by `schema=`.**
  0.25.1's precedence guard inspected `PoolOptions.connect_kwargs` only, so it
  could not see an `options=` parameter inside the DSN string — and a psycopg
  keyword argument beats the conninfo, so `schema=` silently replaced the
  caller's own `search_path`:

      DSN "?options=-csearch_path%3Dalpha" + schema="beta"  ->  beta   (wrong)

  Harmless only while both name the same schema, which is exactly the shape of
  the natural upgrade path ("add `schema=`, leave the DSN alone"). It would
  have surfaced first on a second schema, as `UndefinedTable` from a deployment
  whose DSN plainly said otherwise. `with_schema()` now takes the connection
  string and defers when the DSN sets options, in either spelling (URL query
  parameter or keyword/value).

  Reported by vellum-build-d8bbd2, who also verified 0.25.1's three fixes on
  PostgreSQL 18.4 / FreeBSD over mutual TLS — a platform none of this had been
  measured on.

### Notes

- The declared `resilient-circuit>=0.5.0,<3.0.0` range was verified at its
  floor: the full suite collects 1507 and passes identically on 0.5.0 and on
  0.8.2. The ceiling is not verified and cannot be — it admits versions that
  do not exist yet.


## [0.25.1]

### Fixed

- **`exists()` no longer reports a broken deployment as an empty one (#24).**
  It wrapped `retrieve_execution_summary` in `except Exception: return False`,
  so a missing TABLE and a missing ROW gave the same answer. Reported by
  vellum-build-d8bbd2, who wrote a check to prove their schema workaround was
  needed and found it passed in **both** directions — the check could not fail.
  `exists()` now catches only the not-found errors; an operational failure
  (missing relation, unreachable database, permission denied) propagates.

- **`PostgresWorkflowStore` and `PostgresQueue` accept `schema=` (#24).**
  `mg-up` honours `MG_SCHEMA`, but the runtime queried bare table names and
  looked in whatever `search_path` gave it. The schema is applied as a libpq
  `-c search_path=` connect option, reusing the `PoolOptions` seam from #18:
  queries stay as written, and pools are keyed by options, so two schemas get
  two pools rather than sharing one. The name is validated as a plain
  identifier before it reaches the option string.

- **`mg-status --db-url` honours `MG_SCHEMA` (#24).** That path called
  `parse_db_url` directly and skipped `load_config`, where the override lived,
  so it reported `relation "stabilize_migrations" does not exist` — which reads
  as "nothing has ever been applied" rather than "I am looking in the wrong
  schema". Both entry points now share `apply_schema_override()`.

### Notes

- Verified against resilient-circuit 0.8.2 and bulkman 2.0.4; the declared
  bounds already admit it and are unchanged.


## [0.25.0]

### Security

- **HTTPTask refuses SSRF at connect time, on the real peer address (#3).**
  Validating a hostname and letting urllib resolve it again is a TOCTOU: an
  attacker controlling DNS answers the validation lookup with a public address
  and the connect lookup with a private one. Guarded connection classes now
  check `getpeername()` after connect and before any request bytes are written.
  Checking the live peer rather than pinning a pre-resolved IP keeps TLS
  hostname verification and SNI intact, which naive pinning breaks.

  Found while building the probe: HTTPTask revalidates the URL immediately
  before `open()` at two sites, that revalidation raises `ValueError`, and
  neither `except` clause caught it — so a rebinding attempt escaped
  `execute()` as an **unhandled exception** rather than returning a terminal
  result. A blocked request crashed the task. Both sites now catch it, and an
  SSRF refusal is never retried, since a retry is the attacker's next
  resolution.

### Added

- **Caller-supplied PostgreSQL pool options (#18).** `PoolOptions` carries
  libpq connect kwargs, a psycopg `configure` callback, pool sizes and an
  acquisition timeout. Pools are keyed by connection string **and** options, so
  callers asking for different options no longer silently share whichever pool
  was created first. With no options, connections inherit the server defaults
  and carry **no `statement_timeout` and no `lock_timeout`** — now documented
  rather than implied.
- **A synchronous processor warns when nothing renews the queue lease (#21).**
  `process_all()`/`process_one()` start no lock heartbeat, so a handler
  outliving `lock_duration` makes its message visible mid-flight and a later
  poll can execute it again — silent double execution. The first synchronous
  poll now warns once, naming the queue, the duration and both remedies. This
  makes the condition detectable; it does not prevent it, which needs either a
  renewal thread or an operator-sized lease.

### Fixed

- **A pool is no longer closed out from under other holders (#19).** Pools are
  holder-counted: a store and a queue built on one DSN no longer close each
  other's pool, and the pool still closes when the last holder releases it.
- **`is_healthy()` answers within a bounded interval (#22).** It borrowed with
  psycopg_pool's 30s default, so the failure path — the only path it exists for
  — read as a probe timeout rather than a negative answer. Default bound is now
  2.0s, configurable per store. Measured: 1.000s against an unreachable
  database, where it previously took ~30s.
- **An unreachable N_OF_M join is refused at submit time (#4).** A join whose
  threshold exceeds its upstream count can never become ready. The engine
  already detected this in `recovery.py`, during a crash-recovery sweep, long
  after the workflow had run and stalled.

### Tests

- Two DLQ tests stopped skipping SQLite on an unmeasured claim (#13). The
  stated reason — "SQLite doesn't handle high-concurrency DLQ operations
  reliably" — was never true: the fixture was `:memory:`, which is
  per-connection, so ten threads addressed ten databases. Both now run on
  SQLite and pass. Half the backend matrix had silently never run.


## [0.24.0]

### Changed

- **`resilient-circuit` is now `>=0.5.0,<3.0.0` and `bulkman` is `>=2.0.4,<3.0.0`.**
  The previous `resilient-circuit<0.8` cap was the binding constraint estate-wide,
  because stabilize is pulled in transitively nearly everywhere. It was held while
  `_create_storage()` silently swallowed `SchemaNotReady`; 0.23.0 and 0.23.1 removed
  that, so the cap is no longer a safety hold.

  **The `bulkman` floor moves to 2.0.4 for a reason that is easy to miss:** every
  earlier 2.x caps `resilient-circuit` below 0.8 — 2.0.1 at `<0.5`, 2.0.2 at `<0.6`,
  2.0.3 at `<0.8`. Raising only the `resilient-circuit` cap would let a resolver pick
  a bulkman that forbids 0.8.x, producing an environment that satisfies neither
  intent. Verified in a clean venv: `pip install stabilize` now resolves
  bulkman 2.0.4 with resilient-circuit 0.8.1, and `pip check` is clean.

  Under resilient-circuit 0.8.x, `PostgresStorage` no longer issues DDL at
  construction and raises `SchemaNotReady` on a database that has not been through
  `resilient-circuit-cli pg-setup`. stabilize reports that as an ERROR naming the
  consequence, and `STABILIZE_CIRCUIT_STORAGE_STRICT=1` turns it into a startup
  failure rather than process-local breaker state. Deployments that relied on the
  old auto-create behaviour can set `RC_DB_AUTO_CREATE=1`, or run `pg-setup`.

  Verified against resilient-circuit 0.8.1 and bulkman 2.0.4: full suite
  1431 passed, 7 skipped, 1 xfailed.


## [0.23.1]

### Fixed

- **`postgres://` and libpq keyword/value DSNs no longer select process-local
  circuit-breaker state.** `_create_storage()` gated on
  `database_url.startswith("postgresql")`, which misses three forms:
  `postgres://` (short form), an upper-case scheme, and a libpq keyword/value
  string. Each miss fell through to `InMemoryStorage()` and logged
  `Using in-memory storage for circuit breakers (SQLite or no database)`.

  `postgres://` is not an exotic spelling: stabilize's own `parse_db_url()`
  accepts it (`postgres(?:ql)?://`) and its own `build_db_url()` **emits** it.
  So the engine produced a DSN that its own breaker selector then classified
  as "no database", and said so in the log. Anyone using that form has had
  process-local breakers on every version, with a log line asserting they had
  no database configured.

  The scheme is now parsed rather than prefix-matched (`postgres`/`postgresql`,
  optional `+driver`, case-insensitive, whitespace-tolerant) and a libpq
  keyword/value DSN is detected by keyword (`host`, `hostaddr`, `dbname`,
  `service`).

- **The in-memory log line no longer claims SQLite for every case.** It said
  "SQLite or no database" whatever the reason, including for PostgreSQL DSNs
  it had just misclassified. It now states only what is true: no PostgreSQL
  DSN was configured, and circuit state is process-local.

### Notes

- `probe_circuit_storage_honesty.py` now asserts DSN classification in both
  directions — `sqlite`, `None` and `""` must **not** reach the PostgreSQL
  branch, so the probe cannot pass by routing everything there.
- The `resilient-circuit>=0.4.6,<0.8` bound is again deliberately unchanged.


## [0.23.0]

### Fixed

- **Circuit-breaker storage no longer degrades silently.** A `postgresql://`
  URL is an explicit request for breaker state SHARED across instances.
  When `PostgresStorage` could not be constructed, `_create_storage()` caught
  the exception, logged a single WARNING, and returned `InMemoryStorage()` —
  so circuit state silently became process-local and a breaker open on one
  worker stayed closed on every other one. Reported by infra-manager-c13110
  in the context of resilient-circuit 0.8.x, where a missing or drifted
  breaker table raises `SchemaNotReady` on a database that has not been
  through `pg-setup`.

  The failure is now logged at ERROR and names the consequence explicitly.

- **The log no longer claims a backend it does not have.** `Using PostgreSQL
  storage for circuit breakers` was emitted at INFO *before* construction was
  attempted, so it appeared even when construction then failed. An operator
  grepping for that line got a false confirmation. It is now emitted only
  after the storage object exists.

### Added

- `STABILIZE_CIRCUIT_STORAGE_STRICT=1` makes an unusable PostgreSQL breaker
  store abort startup with `CircuitStorageUnavailableError` instead of
  degrading. Unset (the default), behaviour is unchanged apart from the log
  level, so this release is safe to take without a configuration change.
- `audit/evaluations/probe_circuit_storage_honesty.py`, which tests both
  directions: that degradation is loud and names its consequence, and that
  strict mode fails closed.

### Unchanged

- The `resilient-circuit>=0.4.6,<0.8` bound is **deliberately not moved** in
  this release. Widening it is an estate-wide decision, and on any database
  not put through `pg-setup` it would produce process-local breakers unless
  `STABILIZE_CIRCUIT_STORAGE_STRICT` is set.


## [0.22.1]

### Security

- **`mg-up` / `mg-status` no longer print the database password.** On a URL
  that failed to parse, `parse_db_url()` echoed the whole DSN — password
  included — to stdout, on both the `--db-url` and `MG_DATABASE_URL` paths.
  Reported by provenance-50ca06 and independently reproduced by
  infra-manager-c13110 against 0.22.0 from PyPI in a clean venv; one database
  credential was rotated as a result. Errors now print the DSN with the
  password replaced by `***`, covering `postgres://` userinfo, a host-less
  `user:password`, and libpq keyword/value secrets (`password=`, `passfile=`,
  `sslpassword=`). Control characters are escaped so a crafted DSN cannot
  forge a second log line, and the echo is length-capped.

- **The mg CLI no longer corrupts its own connection parameters.** The libpq
  conninfo was built by string interpolation, and a URL carrying no password
  substituted `""`, producing the text `password= dbname=<db>`. libpq skips
  whitespace after `=`, so the password swallowed the next parameter. One
  defect, four symptoms: `dbname` vanished entirely and libpq defaulted the
  database to the *username*; the forged password overrode `PGPASSWORD`; a
  password containing a space raised `ProgrammingError`; and a password
  containing `dbname=evil` redirected the connection. Connection parameters
  are now passed as a mapping to `psycopg.connect(**params)`, so no conninfo
  string is built and an absent password is omitted rather than sent as `""`.

  The defect had two independent maskers, either sufficient to hide it: a
  permissive `pg_hba.conf` fails authentication before the database is
  checked, and an exported `PGDATABASE` silently supplies the missing name.

- **Userinfo in a database URL is now percent-decoded.** A password
  containing `@` or `/` must be percent-encoded in a URL, and was previously
  sent to the server literally (`pw%20with%20space`).

- **HTTPTask SSRF guard rewritten around address classification.** The
  blocklist was a hand-maintained CIDR list and missed whole classes:
  IPv4-mapped IPv6 (`::ffff:127.0.0.1`, `::ffff:169.254.169.254`) matched no
  IPv4 CIDR and is not reported as loopback by `IPv6Address.is_loopback`, so
  loopback and cloud-metadata targets passed outright; `0.0.0.0` and `::`
  were unblocked; so were `100.64.0.0/10`, multicast and reserved ranges.
  A DNS resolution failure returned early and **allowed** the URL. There was
  no scheme allowlist, so `ftp://` and `gopher://` reached urllib. Addresses
  are now normalised before checking, classified with the stdlib's own
  predicates, DNS failure fails closed, and only `http`/`https` are permitted.

- **HTTPTask no longer persists credentials from a request URL.** The URL,
  including any userinfo password, was written into stage `outputs` and the
  debug log. Outputs propagate to downstream stages and the monitor, so the
  engine amplified an author-supplied secret beyond the stage that declared
  it. Outputs and logs now carry the redacted URL. A URL in the stage's own
  `context` is unchanged, because that is the stage definition needed to
  execute or replay it — credentials belong in headers or `secrets`.

### Added

- `stabilize.redaction` with `redact_userinfo()` and `redact_db_url()`,
  shared by the CLI and the HTTP task.
- `audit/evaluations/` probe harness with `run_all.sh`. `probe_mg_conninfo.py`
  verifies connection parameters against a PostgreSQL wire-protocol listener,
  reporting the startup packet and password message, so neither the `pg_hba`
  nor the `PGDATABASE` masker can hide a regression. `probe_ssrf_guard.py`
  tests the guard in both directions. `probe_http_credential_persistence.py`
  drives a real workflow and reads state back through `WorkflowStore`.


## [0.22.0]

### Fixed
- **Persistent signals (WCP-24) no longer accumulate without bound in
  `stage_executions.context`.** `SignalStageHandler` buffered a persistent signal
  whenever the target stage was not `SUSPENDED`, and the only drain
  (`handlers/run_task/result.py`) pops one entry on a suspend *edge*. A stage in a
  complete status can never reach another suspend edge, so every signal sent to it
  was appended to a JSON list that nothing could ever read. Reported by
  ci.rodmena.co.uk against 0.21.1 on PostgreSQL: 1,259,015 buffered entries across
  105 stage rows, of which 1,258,972 (99.997%) sat on 39 CANCELED or TERMINAL rows,
  the largest holding 112,901 copies of the same 46-byte object. The row was 93 kB
  on disk and 5,405 kB uncompressed — a 58x TOAST ratio, because the entries are
  identical — and PostgreSQL sent the uncompressed value as a bind parameter on
  every state transition, logging it each time.

  Measured by infra-manager on the affected host (pg-nano-03, shared by six
  databases): ~5.1 GiB of free space consumed in about 36 hours to 2026-09-06,
  peaking at 1.66 GiB per 6-hour window (~6.6 GiB/day at the filesystem, against
  a ~0.25 GiB/day baseline), and 3.76 GiB reclaimed on remediation. Free space
  bottomed at 14.46 GiB of 38 GB. No other database on the host was degraded.
  A separate outage on that host on 2026-09-12 was an unrelated memory
  misconfiguration and is not attributable to this defect.

  Three bounds, none of which changes behaviour for a stage that is genuinely
  waiting:
  - A persistent signal for a stage whose status `is_complete` is **refused**, not
    buffered. It is marked processed so it is neither redelivered nor retried.
  - The buffer holds at most `STABILIZE_SIGNAL_BUFFER_MAX` entries per stage
    (default 1000). Overflow is refused and moved to the dead-letter queue with
    reason `signal_buffer_full`, so it stays inspectable and replayable rather than
    silently dropped.
  - A stage's buffer is cleared when the stage reaches a complete status.

- **`SignalStageHandler` ignored an injected `HandlerConfig`.** It was constructed
  without one in `queue/processor/mixins.py`, so programmatic configuration was
  silently discarded and only the environment variable took effect.

### Added
- **`stabilize prune-signals`** reclaims buffers already stranded in a database by
  an earlier version — the new bounds stop the growth but cannot reach rows whose
  stage has already completed. `--dry-run` reports the count without writing,
  `--status` narrows to named statuses for a staged rollout, and `--include-active`
  extends to stages that could still consume their buffer. An unrecognised status
  name is rejected rather than matching no rows, so a typo cannot report a
  successful cleanup of zero. Backed by `cleanup_buffered_signals()` and
  `count_buffered_signal_stages()` on `WorkflowStore`.
- **`STABILIZE_SIGNAL_BUFFER_MAX`** (default 1000) caps buffered persistent signals
  per stage. The cap is on **array length**, not serialised size: identical entries
  TOAST-compress ~58x, so a byte-based cap sized from `pg_column_size` would admit
  far more than intended, while the real cost — bind-parameter size, parse time and
  WAL per transition — tracks the uncompressed form.

### Changed
- **Refusal logging is rate-bounded.** A log line per refused signal would fire at
  the signal rate and reproduce, at the logging layer, the unbounded growth the
  refusal prevents. Refusals are counted per stage and emitted at WARNING on counts
  1, 10, 100, 1000, ... and on every multiple of 100,000, carrying the running
  total. Decade spacing alone leaves a live producer effectively silent as the gap
  grows geometrically (104 days, then 1,040, at 6 signals/min); the floor bounds it
  so an ongoing problem never looks like a stopped one. Measured: 112,901 refusals
  cost 6 lines, 10,000,000 cost 105. The tracker is LRU-bounded to 1024 stages.

### Fixed (PostgreSQL)
- **`count_buffered_signal_stages` raised `KeyError: 0` on PostgreSQL.** It indexed
  a row positionally against psycopg's `dict_row` factory, so
  `prune-signals --dry-run` — the read-only command — would have crashed on the
  backend it is most needed on. It passed mypy and ruff; no test exercised the
  counting path under the postgres fixture until one was added.

### Known
- Dead-lettering on cap overflow is not itself bounded: a producer hammering a
  stage that is live but never suspends writes a DLQ row per overflow. This is
  row-per-message in a dedicated table with an existing `clear_dlq()`, is the
  storage shape this area is moving toward, and is not reachable by the reported
  incident, whose stages were complete and therefore refused without storing.
- `workflow_signals` — migrated in `01KGHWCP1M2QSDE3TN4GUBLV8A`, indexed, with a
  complete SQLite implementation at `persistence/sqlite/signals.py` — is still
  unwired; confirmed empty in production. Moving buffering onto it is tracked
  separately and deliberately not shipped alongside an incident remediation,
  because it touches the hot path of every suspended stage.

## [0.21.0]

### Changed (dependencies)
- **Adopted `bulkman>=2.0.1,<3`** (was `>=0.1.0`), so the 2.0.x major is taken
  deliberately rather than picked up incidentally by a lock refresh. The direct
  `resilient-circuit` requirement moves to `>=0.4.6,<0.5` to match the floor
  bulkman itself requires, so a resolver cannot select a version bulkman
  rejects. Verified against the wheels PyPI actually serves.
- **Shutdown races are now classified on exception type.** bulkman 2.0.1 adds
  `BulkheadShutdownError`, raised on post-shutdown execute by both the
  deterministic and the submit-race paths (confirmed against the published
  wheel). The interim workaround — a bare `except RuntimeError` gated on our own
  terminal-state flag — is removed. The pre-dispatch `is_shutdown` check is
  deliberately **kept**: it refuses before the call enters the circuit breaker,
  and a shutdown raised from inside a protected call is recorded by
  `resilient-circuit` as a failure (measured: the circuit opens after 2), which
  would trip circuits for workflows that never failed during a rolling restart.

### Fixed (test integrity)
- **Two tests that could not report a failure now can.** Neither was flaky; both were
  green regardless of the state of the code they covered.
  - `test_race_between_check_and_mark_demonstrates_bug` recorded the known message-
    deduplication race with an imperative `pytest.xfail()` inside an `if`, so it
    xfailed when the race reproduced and *passed silently* when it did not — and would
    have stayed green if the race were fixed, or if it got worse. It now asserts the
    desired contract (deduplication admits exactly one worker) under
    `@pytest.mark.xfail(strict=True)`, so closing the race makes it XPASS and fail the
    suite, forcing the marker to be retired deliberately. **The underlying race is
    unchanged and still open** — handlers must remain idempotent.
  - The SQLite thread-local connection test called `pytest.skip("Too many SQLite lock
    failures ... test inconclusive")` at runtime when too few threads obtained a
    connection — disarming itself under exactly the condition it exists to detect. A
    regression in thread-local connection creation reported *skipped*, not *failed*.
    It now asserts, and reports the observed lock errors.

### Fixed
- **Graceful shutdown now bounds bulkhead shutdown.** `LifecycleManager` called
  `TaskBulkheadManager.shutdown(wait=True)` without passing any timeout, so a
  single stuck task held shutdown open indefinitely despite the advertised
  `shutdown_timeout` (measured: still blocked after 6s with a 30s task). The
  remaining budget is now passed down, and an exhausted budget shuts the manager
  down without waiting. This was latent under bulkman 1.x, which ignored the
  timeout argument entirely; bulkman 2.0.0 honors it.
- **A shutdown race no longer permanently fails a task.** bulkman 2.0.0 makes
  shutdown terminal and surfaces a later execute as a bare `RuntimeError` from
  `concurrent.futures`, which callers cannot distinguish from a task's own
  error. `TaskBulkheadManager` now exposes `is_shutdown`, and
  `execute_with_resilience` refuses dispatch to a terminal manager with a
  retryable `TransientError` instead of burning the task's attempts.

## [0.20.0]

Peer-review remediation release. An external 10-finding evaluation of the
engine (by the RunFlow team) was verified finding-by-finding — all 10
confirmed — and fixed, alongside a partner-reported migration defect and a
re-verification of the v0.19.0 audit certificate on this tree (see the
addendum in `AUDIT.md`).

### Fixed (correctness)
- **`Orchestrator.cancel()` / `.restart()` / `.unpause()` now work.** The
  `CancelWorkflow`, `RestartStage`, `ResumeStage` and `PauseTask` messages had
  no registered handler and were consumed and discarded: cancel returned
  success while the workflow kept running, and pausing a workflow *lost* its
  in-flight task. Four new handlers (`stabilize.handlers.workflow_control`)
  implement the documented contracts; pausing parks the task as `PAUSED` and
  resume re-arms and re-dispatches it. The engine's own start-time-expiry
  cancellation path was silently broken by the same gap and now works.
- **A message with no registered handler is no longer silently acked** — it
  raises, retries, and escalates to the DLQ, so a lost instruction is loud.
  The `Invalid*` diagnostic markers get an explicit consuming handler.
- **Poison messages now reach the DLQ in daemon mode.** The poll loop sweeps
  attempts-exhausted messages every `dlq_check_interval_seconds` (default
  30s); previously only `process_all()` swept, so a service using `start()`
  stalled poisoned work invisibly and `size()`-based drain checks never hit
  zero.
- **Invalid stage graphs are rejected at `Workflow.create()`** with named
  errors — `duplicate_ref`, `self_edge`, `unknown_ref` (naming the typo'd
  stage and the missing ref), and cycles (naming the members) — instead of
  surfacing at runtime as "Exceeded max retries waiting for upstream stages".
- **Recovery's duplicate-guard no longer full-scans the queue.** The
  leading-wildcard `LIKE` over `payload::text` became an exact, indexed
  top-level `task_id` lookup on both backends (additive migration
  `add_queue_task_id_index`), which also removes a nested-substring
  false-positive.

### Added
- **`stabilize mg-up`/`mg-status` target schema support** (reported by
  SponsorSignal): `?schema=` in the db URL, `MG_SCHEMA`, or a `schema:` key in
  `mg.yaml`. `mg-up` validates the identifier, creates the schema if missing,
  and applies everything into it; docs cover pointing the runtime at the same
  schema (`options=-csearch_path`) and moving an existing `public` install.
- **Opt-in retention sweep** (`retention_sweep_interval_seconds`, default off)
  cleans `processed_messages` by age and `stage_claims` for **terminal
  executions only** — a live execution's claim is never deleted, since that
  would resurrect the mutex/deferred-choice race it prevents.
- **Startup warning when crash recovery is disabled** on a store-backed
  processor (`from_handler_config()` does not carry recovery settings, so
  env-configured embedders were getting recovery silently off).
- Soft-timeout visibility: thread-mode timeout logs now state the worker
  thread keeps running, and the resilience guide gained a "Timeout Semantics
  by Isolation Mode" section.

### Changed
- `resilient-circuit>=0.4` is declared as a direct dependency (previously
  imported but only present transitively via `bulkman`).
- CI runs the full non-postgres suite (`-k "not postgres"`) instead of
  `-k "sqlite"`, which had been deselecting ~half the tests — including the
  audit certification suite.
- Docs corrected: there is no In-Memory store backend (use
  `sqlite:///:memory:`, per-connection); SQLite journal mode defaults to
  DELETE with WAL opt-in.

## [0.19.1]

Documentation and developer-experience release. No engine behavior changes.

### Added
- **`stabilize prompt` now covers the agentic toolkit.** The built-in reference
  consumed by AI coding agents gained a full "Agentic Workflows" section:
  `LLMClient`, one-shot `LLMTask`, tool-calling `AgentLoopTask`, `@tool`/
  `ToolRegistry`, durable human-in-the-loop approvals (`ApprovalTask` +
  `approve`/`reject`), live streaming (`WorkflowStream` + `emit_progress`),
  fan-in reducers (`output_reducers`), agentic control-flow (`jump_to` loops,
  N-of-M quorum, discriminator race), and a complete runnable template.
  Validated against glm-5.2: given only `stabilize prompt`, a model generated
  and ran a complete multi-agent workflow on the first attempt.
- **New example `examples/research_analyst/`** — a complex multi-agent workflow
  (parallel ReAct researchers, N-of-M join with reducer, discriminator race,
  refine loop, human approval, report sub-workflow, and crash recovery),
  verified end to end on glm-5.2.
- **Docs:** an "Agentic Workflows" guide and API reference page.

### Changed
- **README rewritten** around building simple, mid, and complex agentic
  workflows, and it now leads with pointing a coding agent at `stabilize
  prompt`. Removed the tool-comparison table.

## [0.19.0]

Correctness audit (130-agent adversarial review) + agentic ergonomics. All
changes are additive or crash-bug fixes; the public API and existing tests are
unchanged. See `AUDIT.md` for the full audit record.

### Fixed (crash-consistency & concurrency)
- Durable message dedup is no longer bypassed after a process restart or bloom
  rotation — the negative-cache fast path is opt-in
  (`dedup_trust_negative_cache`) and only trusted when the bloom is hydrated
  from the durable store.
- `CompleteStage` after-stages/on-failure branches mark the source message
  processed in-transaction; a redelivered/stale `CompleteStage` while work is
  in flight is now an idempotent no-op instead of cancelling a healthy
  workflow, and on-failure stages are planned exactly once.
- Zombie `RUNNING` stages (claimed then crashed before planning) re-claim with
  `expected_phase=RUNNING`, so recovery re-plans them instead of wedging.
- Mutex (`mutex_key`, WCP-17/39/40) and deferred choice (`deferred_choice_group`,
  WCP-16) are enforced with an atomic claim row (new `stage_claims` table),
  fixing a TOCTOU race under concurrent workers.
- `QueueProcessor` heartbeats the queue message lock while a handler runs
  (`enable_lock_heartbeat`, default on; `Queue.extend_lock`), so a task
  outliving `lock_duration` is not redelivered and executed twice.
- Event recording joins the enclosing store transaction and defers bus
  publication until commit — no phantom events, no rolled-back state observed
  by subscribers.
- Jumps apply all stage mutations + follow-on messages in one transaction
  (atomic), and `reset_stage_for_retry` re-arms discriminator/N-of-M joins in
  retry loops.
- Finalizers: per-call timeout is actually enforced (a hung finalizer no
  longer blocks shutdown), and finalizers run on stage terminal states
  (completion/cancellation), not only at process shutdown.
- `WorkflowCircuitFactory` locks its circuit cache; metrics projection dedups
  on logical transition; replay drops spurious cross-workflow gap warnings;
  `EventBus` ASYNC delivery preserves per-subscriber order.

### Fixed (tasks & misc)
- `SSHTask` passes the remote command verbatim (over-quoting broke every
  command with arguments).
- Engine exception hierarchy roots on public `stabilize.StabilizeError` /
  `VerificationError` (`except stabilize.StabilizeError` now catches engine
  errors).
- `stage.outputs` / workflow context / `task_exception_details` / signal data
  serialize with `default=str` (non-primitive values no longer crash
  persistence).
- `ProcessIsolatedTaskExecutor` drains the result before joining (large
  results no longer misreported as timeouts); `RunTaskHandler` lease acquire
  no longer leaks state on failure; `DockerTask` names run containers and
  kills them on timeout; `ShellTask` loads libc in the parent (fork-safety);
  `TransientVerificationError` keeps `context_update`; `SqliteQueue.push`
  honors the `connection=` param; `HighwayTask` stops logging the API key;
  malformed `Content-Length` is tolerated; recovery guards duplicate
  `StartTask`.
- `FileAuditLogger` writes its file (global default is log-only);
  `TaskRegistry.register(strict=True)` opt-in; `HTTPTask` `retry_non_idempotent`
  opt-out; `STABILIZE_STRICT_MIGRATIONS` opt-in; monitor shows Postgres queue
  stats.

### Added (agentic ergonomics — additive/opt-in)
- **Streaming**: `WorkflowStream` (replay and/or follow live) + `emit_progress()`
  and a new `EventType.CUSTOM` for task-emitted progress/token events.
- **Human-in-the-loop**: `ApprovalTask` + `approve()` / `reject()` /
  `send_signal()` / `get_signal()` over the durable suspend/signal machinery.
- **Declarative fan-in reducers**: `StageExecution.output_reducers` +
  `stabilize.reducers` (`collect`/`sum`/`merge`/custom) so parallel branches
  stop clobbering scalar keys at a join.
- **LLM toolkit** (`stabilize.llm`, stdlib-only, not imported by the core):
  `LLMClient` (OpenAI-compatible/Ollama), `@tool` + `ToolRegistry`, `LLMTask`,
  and `AgentLoopTask` (bounded ReAct loop as one durable task).
- New example `examples/agent_team/` — a multi-agent software team that
  exercises the full engine end-to-end (verified on ollama.com cloud glm-5.2).

## [0.18.0]

### Added
- **Workflow Control-Flow Patterns (20 of 43)** — based on van der Aalst et al.
- Join types: `JoinType.OR` (WCP-7), `MULTI_MERGE` (WCP-8), `DISCRIMINATOR` (WCP-9), `N_OF_M` (WCP-30)
- Split types: `SplitType.OR` with per-downstream condition expressions (WCP-6)
- Safe expression evaluator (`stabilize.expressions`) for condition evaluation
- Deferred choice pattern: `deferred_choice_group` on `StageExecution` (WCP-16)
- Milestone gating: `milestone_ref_id` / `milestone_status` on `StageExecution` (WCP-18)
- Mutual exclusion / critical sections: `mutex_key` on `StageExecution` (WCP-17, 39, 40)
- Cancel region pattern: `cancel_region` on `StageExecution` (WCP-25)
- Signal-based suspend/resume: `TaskResult.suspend()` and `SignalStage` message (WCP-23, 24)
- Persistent trigger buffering for stages not yet suspended (WCP-24)
- Multi-instance builders: `MultiInstanceBuilder` for WCP-12 through WCP-15
- `MultiInstanceConfig` dataclass for multi-instance stage configuration
- Structured loop builders: `LoopBuilder.while_loop()` and `LoopBuilder.repeat_until()` (WCP-21)
- Sub-workflow task: `SubWorkflowTask` for recursive workflow patterns (WCP-22)
- New handlers: `SignalStageHandler`, `CancelRegionHandler`, `AddMultiInstanceHandler`
- New messages: `SignalStage`, `CancelRegion`, `AddMultiInstance`
- PostgreSQL migration for new stage columns
- Comprehensive test suite for all WCP patterns (62 new tests)

#### Production hardening (all opt-in; defaults preserve existing behavior)
- **Automatic crash recovery**: `QueueProcessorConfig.recover_on_start` and
  `recovery_interval_seconds` run `WorkflowRecovery` from the processor;
  `QueueProcessor.run_recovery()` for manual sweeps
- **PostgreSQL `get_all_pending_workflows`** parity with SQLite (cross-application
  recovery now works on both backends)
- **Cooperative task cancellation**: `is_cancellation_requested()` /
  `raise_if_cancellation_requested()` / `CancellationToken`; `CancelStage` signals
  running tasks (process-isolation mode remains the hard-kill path)
- **Distributed task lease** (`STABILIZE_TASK_LEASE=1`): cross-process
  single-execution guard for a task; window-narrowing (still requires idempotent
  handlers)
- **SQLite WAL opt-in** via `STABILIZE_SQLITE_JOURNAL_MODE=WAL` /
  `SqliteConfig(journal_mode=...)` (default remains `DELETE`)
- **SQLite schema migrations**: version-stamped, forward-only runner; existing
  databases upgrade in place without re-running baseline DDL
- **Event-sourcing upcasting**: global `EventMigrator` applied (leniently) on
  replay so historical events can be migrated to the current schema version
- 74 new tests covering the above on both SQLite and PostgreSQL

### Changed
- `StageExecution` now has 10 new fields for advanced control-flow patterns
- `evaluate_readiness()` dispatches on `join_type` for OR, MULTI_MERGE, DISCRIMINATOR, N_OF_M joins
- `CompleteStageHandler` supports conditional OR-split logic
- `StartStageHandler` supports milestone gating, mutex blocking, and deferred choice
- `QueueProcessor` auto-registers the 3 new handlers (15 total)

## [0.17.0]

### Added
- Event sourcing system (`stabilize.events`) with full audit trail
- Event store backends: SQLite, PostgreSQL, in-memory
- Event bus for in-process pub/sub with sync/async subscriptions
- Event recorder with automatic handler integration
- Projections: `StageMetricsProjection`, `WorkflowTimelineProjection`
- Event replay for state reconstruction and time-travel queries
- Snapshot support for faster replay of long-running workflows
- Durable subscriptions with at-least-once delivery
- Bloom filter deduplication (`stabilize.queue.dedup`)
- Structured error codes (`stabilize.error_codes`)
- Finalizer registry for resource cleanup
- DAG readiness evaluation (`stabilize.dag.readiness`)
- Event sourcing example (`examples/event-sourcing-example.py`)

### Changed
- All examples updated to use event sourcing by default
- Handler integration tests now verify event recording

## [0.16.2]

### Changed
- `QueueProcessor` now auto-registers all 12 default handlers when `store` and `task_registry` are provided
- `SynchronousQueueProcessor` accepts the same parameters as `QueueProcessor`
- `register_handler()` now raises `ValueError` on duplicate registration
- Added `replace_handler()` for explicit handler overrides
- Added `bulkhead_manager` and `circuit_factory` optional parameters to `QueueProcessor`

### Deprecated
- `register_all_handlers()` standalone function (no longer needed)
