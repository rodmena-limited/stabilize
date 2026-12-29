Tasks
=====

Tasks are the building blocks of Stabilize workflows.

The Task Interface
------------------

All tasks must implement the ``Task`` interface:

.. code-block:: python

    from stabilize import Task, TaskResult, StageExecution

    class MyTask(Task):
        def execute(self, stage: StageExecution) -> TaskResult:
            # Access inputs
            data = stage.context.get("data")
            
            # Do work...
            result = process(data)
            
            # Return success
            return TaskResult.success(outputs={"result": result})

Built-in Tasks
--------------

Stabilize comes with the tasks below. What they may use on their worker, such as its files and its
environment variables, is described in :doc:`worker_permissions`.

ShellTask
~~~~~~~~~

Runs a shell command, stores its stdout and stderr, and ends it when ``timeout`` passes.

.. code-block:: python

    TaskExecution.create("shell", "shell")
    # Context: {"command": "ls -la", "cwd": "/tmp"}

``{key}`` in the command is replaced by the value of ``key`` in the stage context. The value reaches
the program as literal text, and it is quoted for the place where the placeholder stands. A
placeholder may be unquoted, inside single or double quotes, in ``$(...)``, in backquotes or in a
here-document:

.. code-block:: python

    # name = "O'Brien; rm -rf ~" is printed as it is by each of these
    {"command": "echo {name}"}
    {"command": "echo '{name}'"}
    {"command": "echo \"hello {name}\""}

Text that came from a value is not searched for placeholders again. ``${key}`` belongs to the shell
and is left alone. Outside quotes, ``\{key}`` passes the text ``{key}`` to the program. Inside quotes the value is
filled in behind the backslash, so end the quotes first, as in ``'a '\{key}' b'``.

What the check protects
^^^^^^^^^^^^^^^^^^^^^^^

The task checks the command and its values before it starts the shell. The check is made for a command that you wrote or
trust and for values that you do not trust. It protects such a command against

* a value that would end the quotes or the here-document around it
* a value such as ``a[$(cmd)]`` that the shell would run while it evaluates arithmetic or the name of a variable
* the same at a later point, after the value went through a variable, a function, a file or a pipe, or in a shell that
  ``bash -c``, ``eval``, ``env``, ``xargs``, ``find -exec``, ``flock`` or another usual program starts

It does not protect a value that the command makes a part of code. In ``bash -c "echo {value}"`` and
``eval "echo {value}"`` the second shell reads the value as code and runs a ``$(cmd)`` in it. The next section shows how
to write such a command, and `What stays your responsibility`_ lists more cases.

If the check finds a value that could run, the task ends with an error before the command starts. The check counts many
texts that it cannot see as dangerous, and so it can also refuse a command that would have been harmless.

The check is not a sandbox, and it does not make an untrusted command safe:

* Whoever writes the command can run anything that the worker's user may run. A command from a user, or one that a
  language model wrote, needs isolation and not this check.
* A command that hides what it does is not covered completely. Examples are code that is put together from single
  characters of other programs' output, code that only a decoder or a program of your own produces, and a shell that
  is copied under another name in a way that the command does not show.
* The check reads the command and not the programs that it starts. An installed program can start a shell, copy a file
  or evaluate its arguments and environment variables by itself. The check knows this of some usual programs and
  cannot know it of every program.

Safe ways to pass a value
^^^^^^^^^^^^^^^^^^^^^^^^^

Use a plain placeholder for an argument of a program. In a longer command, give the value to ``bash -c`` as an argument
of its own and write it there as ``"$1"``, which the shell reads as text:

.. code-block:: python

    {"command": "grep -- {pattern} notes.txt"}
    {"command": "bash -c 'mkdir -p -- \"$1\" && cp -- report.txt \"$1\"' _ {directory}"}

If the value is known when you build the stage, it can also go into ``env``. A placeholder is not replaced there, and
an ``env`` that comes from an earlier stage is ignored:

.. code-block:: python

    {"command": "git commit -m \"$MESSAGE\"", "env": {"MESSAGE": message}}

The check does not look at the use of a variable from ``env``, and ``$((COUNT))`` evaluates such a variable too. Test
first that it is a number, for instance with ``case $COUNT in ''|*[!0-9]*) exit 2;; esac``.

Run untrusted commands, and programs that you cannot trust with the value, in an isolated place. That can be a container
(see `DockerTask`_), ``bwrap``, or a service that runs containers in a sandbox, such as RunFlow. What a command may reach
on the worker itself is described in :doc:`worker_permissions`.

Places that take only certain values
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

The task fails with an error that names the key when a value holds shell syntax and stands where no
quoting can protect it, for example in a ``case`` pattern inside ``$(...)`` or in the default of
``"${VAR:-{key}}"``. It also fails for a value with a line that would end the here-document around it.

Bash evaluates some words as arithmetic after it has removed the quotes, and it runs a command that
stands in the subscript of a value such as ``a[$(cmd)]``. In these places the value has to be a number,
otherwise the task fails before the command runs:

* ``$((...))``, ``((...))`` and ``$[...]``
* an operand of ``-eq``, ``-ne``, ``-lt``, ``-le``, ``-gt`` or ``-ge`` in ``[[ ]]``, which may also be empty
* an argument of ``let``, or of ``declare`` and its relatives with the option ``-i``
* the offset and the length in ``${name:offset:length}``, and the subscript of an array

The key of an associative array and the name in ``[[ -v name ]]`` may be any text without ``$`` and
backquotes. An argument of ``declare -n`` has to be the name of a variable. An argument of ``declare -a``
or ``declare -A`` may be any text without a command substitution.

How the task follows a value
^^^^^^^^^^^^^^^^^^^^^^^^^^^^

From 0.42.0 the task also follows a value through the command before it runs. Bash can run a command inside a
value later on, when it takes a variable for arithmetic or for the name of a variable. In
``x={value}; echo $((x))`` the value ``a[$(id)]`` would run ``id``. The task therefore works out which texts the
shell evaluates:

* arithmetic in every form, subscripts such as ``a[$x]``, ``${s:$x}`` and ``declare -i``
* the name given to ``read``, ``printf -v``, ``unset``, ``getopts``, ``declare``, ``[[ -v ]]`` and similar words
* ``${name@P}``, ``PS4``, ``BASH_ENV`` and ``ENV``
* each variable that such a text names

It follows the value through variables, lists, function arguments, pipes, files, here-documents, exported
variables and the usual programs that change text. A program that it does not know counts as one that can print
any part of its input. What the shell and the programs print as errors counts as well, because ``2>&1`` can put it into
a variable. Code that the command hands to ``eval``, ``trap``, ``bash -c`` or another shell is read in
the same way. If another program makes that code, as in ``echo 'x tel' | rev | bash``, the task counts each variable
that the code can reach as evaluated. The same holds for code with a part that the command does not show, as in
``msg={value}; dir=$(cat place.txt); trap "rm -rf $dir" EXIT``. With ``trap 'rm -rf "$dir"' EXIT`` the shell reads the
variable only when it runs the code, and the value passes. A part that the command does not show can hold a command of
its own, such as ``$(cat f)``. For this reason the task also counts what the command keeps in files, functions and
traps: ``echo {value} > f; bash -c "ls '$dir'"`` refuses a value with a command substitution, and
``bash -c 'ls "$1"' _ "$dir"`` takes it. The task ends before the command runs if the value can get into an evaluated
text and can become a command there. That is the case for a value with one of these:

* a ``$`` or a backquote
* a ``(`` or ``{``, when the command, a second value or another program can put a ``$`` in front of it
* a code such as ``\x24``
* a code such as ``%24``, or the digits of a code that the command begins, when something in the command reads codes
* any text except a number of up to six digits, when a program turns it into other characters, as ``base64 -d``,
  ``gunzip``, ``openssl`` or ``chr()`` in Python do

A text that comes from outside the command can be the name of any variable. This is true of a file, of the output of a
program such as ``uname``, ``jq`` or ``cat``, and of a variable that the shell sets, such as ``$HOSTTYPE``. When the
shell evaluates such a text, the task counts each variable of the command as evaluated. The command
``msg={value}; n=$(cat count.txt); echo $((n + 1)) "$msg"`` therefore refuses a value with a command substitution.
Without the variable, as in ``n=$(cat count.txt); echo $((n + 1)) {value}``, any value passes.

The output of a program that the task does not know, and a text that the command cuts, can also be the name ``_``, which
holds the last word of the command before. For this reason ``echo {value}; echo $(( $(./count) ))`` is refused too. The
output of a program that prints only digits, such as ``wc -l < file`` or ``date +%s``, names nothing.

If the command cuts a part out of such a text and puts another text beside it, as in ``d=${line:0:1}; n="a[$d$x]"``, the
part can be a ``$``. When the shell evaluates the result, the task counts all that the command keeps as reachable, and it
refuses a value inside the result unless the value is a number.

Words, sentences and dates pass. A value that stays out of evaluated text may hold
anything: ``n=$((n + 1)); echo "$n: {value}"`` takes any text, and so do ``bash -c 'echo "$1"' _ {value}`` and a
function ``run() { "$@"; }`` that is called with ``run git commit -m {value}``. The error names the key and the
reason. A command that tests the value itself can take it from the ``env`` of the stage, as described above.

Some forms the task does not read, such as a coprocess, ``select``, ``alias``, ``mapfile -C`` or ``${ cmd; }``, or a
backslash and a line end in the middle of an operator. Behind a word or a blank they are fine. The task
also stops where shells read a text in different ways, for example at ``((`` in a command for ``dash``. Such a
command takes values of letters, digits, blanks and harmless punctuation only, and no blanks if it also cuts texts or
writes signs such as ``\x24``. The error says what the task could not follow. The same is true of a command whose
texts hold each other without an end. The task does not read a script file either: ``bash deploy.sh {value}`` takes any
text, and the script has to be careful with it. A script that the command itself writes and then runs is read. The task
counts every text of the command as a part of such a script, so give it its values through ``env``.

The task knows what usual programs such as ``wc``, ``tr`` or ``date`` print. It treats such a program as an unknown one
if the command writes a file with that name, or puts a directory into ``PATH`` that it can write into, such as ``.``,
``$PWD`` or ``/tmp``. A directory such as ``/opt/bin`` or ``$HOME/.cargo/bin`` changes nothing. The task also knows
the usual options of these programs. With another option, or with a word that can be an option and is not known, the
program counts as an unknown one.

A program such as ``awk`` or ``python3`` can start a shell itself. If a text for such a program names a shell and holds
code that evaluates, as in ``awk 'BEGIN{system("bash -c \"let x\"")}'``, each variable that the text names counts as
evaluated, because it can be an exported one. The task does not ask whether that program really starts the shell. If a part of such a text is not
known, all exported variables count. They also count when the text lets a shell run a file that the command has written
from parts, or hands a variable with such a text to a shell. The same holds for programs that give a text to the shell in
``SHELL``, such as ``split --filter``, ``flock -c``, ``script -c`` or ``vim``, also behind the options of a program that the
task does not know, as in ``taskset -c 0 flock lock -c "$code"``. It holds for every program when the command itself sets
``SHELL`` to a shell other than ``sh`` and ``dash``, or visibly copies or links a shell under another name. If the
task cannot tell which word of ``flock``, ``script``, ``su``, ``watch`` or ``parallel`` is the code, it does not read the command.

If a variable in ``env`` holds a ``$`` or a backquote, the task also refuses a value that can name this variable in an
evaluated text. In a command that it does not read, it then takes only values without letters and digits.

These rules describe ``bash``, ``dash`` and the other shells that follow ``sh``. With ``zsh``, ``ksh`` or a
shell the task does not know, a value with a command substitution is refused in every command. A program that
does not read quotes as ``sh`` does, for example ``fish`` or ``python3``, takes values of letters, digits and a
few harmless characters only.

What stays your responsibility
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

.. warning::

   A value that is code runs. ``bash -c {script}`` and ``eval {script}`` run the whole value, which can be what
   you want. A value that the command writes into a file and then runs as a script is code in the same way.

   Quoting does not protect a value that stands inside code for another program, as in
   ``sh -c "echo {value}"``, ``eval``, ``ssh``, ``trap``, ``mapfile -C`` or a here-document for ``bash`` or
   ``python3``. That program reads the value as a part of its code. Give the value as an argument, as in
   ``sh -c 'echo "$1"' _ {value}``, or through ``env``. A variable that a program runs as a command, such as
   ``PROMPT_COMMAND``, ``PAGER`` or ``GIT_SSH_COMMAND``, is code as well.

   Some programs build code out of their input themselves: ``xargs -I% sh -c 'echo %'``,
   ``find -exec sh -c 'echo {}' \;``, the flag ``e`` of ``sed``, ``system()`` in ``awk`` and ``make NAME={value}``.
   A value that reaches them runs as code too. Let ``xargs`` pass it on as an argument, as in
   ``xargs -d '\n' sh -c 'echo "$1"' _``.

   The same is true of a command that takes its name from the value (``$x`` or ```echo $x``` at the start of
   a command) or that splits the output of a program into options, as in ``[ $(echo "-v $x") ]``. Pass such a
   value through ``env`` and check it in the script.

   A program can read a value that begins with ``-`` as an option. If it accepts ``--``, write that in front of
   the value, as in ``grep -- {value} notes.txt``.

   The task cannot see the text that a program of your own makes from a value, for example by decoding it, or a
   text that the command downloads. Do not put such output into ``$((...))`` or ``[[ $n -gt 3 ]]``. The plain
   test ``[ "$n" -gt 3 ]`` compares it without evaluating it.

Up to 0.40.0 a placeholder inside single quotes left its value unquoted, and a value with shell syntax
in it ran as a command. Up to 0.41.0 some forms were not covered, among them ``((...))`` directly after
``for``, ``while`` or ``if``, an ``-i`` after another option of ``declare``, and ``declare -n``.

PythonTask
~~~~~~~~~~

Runs a script or a function of a module.

.. code-block:: python

    TaskExecution.create("python", "python")
    # Context: {"script": "RESULT = {'value': 42}"}

``python_path`` names another interpreter. The worker has to allow it, and a value that comes from an earlier
stage is not used.

The script runs in a process group of its own. When ``timeout`` passes, the engine kills the group, which
includes the processes the script has started. The script may begin with ``from __future__`` imports.

``max_output_size`` (10 MB by default) limits how much of the output ``ShellTask``, ``PythonTask`` and
``DockerTask`` store. The worker reads the whole output into memory first. For a program that prints
more than the worker can hold, redirect its output to a file. ``RESULT`` is read before the output is
cut. Bytes that are not UTF-8 and NUL characters are replaced by U+FFFD in what is stored.

HTTPTask
~~~~~~~~

Makes HTTP requests, with JSON and form bodies, uploads, authentication and retries.

.. code-block:: python

    TaskExecution.create("http", "http")
    # Context: {"url": "https://api.com", "method": "POST", "json": {...}}

The task reads its request from the context keys ``url``, ``method``, ``headers``, ``body`` and
``json``. It writes its response to the outputs ``response_status``, ``response_headers``,
``response_body`` and ``response_body_json``.

Until 2.0.0 it also writes the same four values as ``status_code``, ``headers``, ``body`` and
``body_json``, the names used before 0.35.0. Two of those are also request keys. A stage's context is
filled with its ancestors' outputs before it runs (see :doc:`data_flow`), and up to 0.34.6 an HTTP stage
after another HTTP stage sent the upstream response's headers and body as its own request. From 0.35.0
the task sends ``headers`` and ``body`` only when the stage declared them. A value that reached the
context only from an upstream stage is left out of the request (#106). When a stage is planned again
by a restart, a jump or a loop, the context takes the ancestor's output for a shared key, which is how
a loop variable moves on (see :doc:`data_flow`). The planner keeps the stage's declared value under
the engine key ``_declared_values``, and the request reads ``url``, ``headers`` and ``body`` from
there. Up to 0.35.1 ``url`` was read from the context, and a restarted HTTP stage after another HTTP
stage requested the upstream stage's URL (#122). ``SSHTask`` reads ``host`` and ``user`` the same way.
A stage that declares no ``url`` still takes the one an ancestor outputs.

A task may also set ``headers`` or ``body`` when it runs, in the stage's context or in a copy of the
stage that it hands to ``HTTPTask.execute``. A subclass that adds an ``Authorization`` header this way
keeps the key out of the stored stage. Such a value is sent. The planner records a SHA-256 digest of
``headers`` and ``body`` under the engine key ``_planned_digests`` when an ancestor output them, and a
value that no longer matches its digest was written after planning. 0.35.0 dropped these values in a
stage downstream of one that output the same key (#118), and 0.35.1 sends them again. The engine keys
are the engine's own record. A task does not need to read or write them.

When a request ends in a status the stage does not accept, the task fails the stage and writes the
response into the stage's context, where ``status_code``, ``headers``, ``body`` and ``url`` can be read
beside the ``response_*`` names. Three of those keys are the ones the request is built from. Up to
0.35.1 a stage that was then restarted with ``Orchestrator.restart``, or re-entered by a jump, sent the
failed response's headers and body as its next request, to the last URL of any redirect (#119). From
0.36.0 the engine records what the response replaced under the engine key ``_displaced_request`` and
puts ``url``, ``headers`` and ``body`` back when the stage is reset. A key whose value was changed
after the failure is left as it is. An operator can correct a body in the stored stage and restart
the stage with the corrected body. A task class names its own request keys in
``request_context_keys``. The default is empty, and a task with no request keys keeps whatever its
failed result left in the context, except ``error``. A reset removes ``error`` for every task, and for
``HTTPTask`` it also removes ``error_code`` and the response keys of the failed attempt (#124). A stage
that succeeds after a restart then shows no failure in its context.

Failed requests
~~~~~~~~~~~~~~~

A request that fails ends the task with a result. ``HTTPTask.execute`` does not raise for a refused
address, a timeout, a connection error, a reply that is not HTTP or a body that ends early. With
``continue_on_failure`` the result is FAILED_CONTINUE, and without it TERMINAL. The result's context
holds the text under ``error`` and, from 0.36.0, one of these codes under ``error_code``:

.. list-table::
   :header-rows: 1
   :widths: 25 75

   * - ``error_code``
     - When
   * - ``invalid_request``
     - No ``url``, an unsupported ``method``, an upload file that is missing, or a ``download_to`` path
       that is refused.
   * - ``blocked_address``
     - The SSRF check refused the address, before the request or when the socket connected. The request
       is not tried again, whatever ``retries`` says.
   * - ``timeout``
     - No reply, or no more of the body, within ``timeout`` seconds.
   * - ``connection_failed``
     - The connection could not be made or broke, the reply was not HTTP, or the body ended before its
       ``Content-Length``.
   * - ``response_too_large``
     - The body is longer than ``max_response_size``.
   * - ``http_status``
     - The status is not 2xx, or not in ``expected_status``. The status is under ``status_code``.
   * - ``no_response``
     - The request ended with neither a response nor an error.

The set is ``stabilize.tasks.http.failure.ERROR_CODES``. The texts under ``error`` are as they were in
0.35.0 and are not a stable interface. Match on the code.

Up to 0.35.1 a timeout while the body was read and a reply that was not HTTP left ``execute`` as an
exception, and ``continue_on_failure`` did not apply to them. A body shorter than its
``Content-Length`` was returned as a success (#126).

A request can fail after the server has sent its status line. That happens when no more of the body
arrives within ``timeout``, when the body ends before its ``Content-Length`` and when the body is
longer than ``max_response_size``. With ``continue_on_failure`` the failed result's outputs then hold
the status the server sent under ``status_code`` and ``response_status``, which can be 200. They hold
``url`` and no ``body``. Without ``continue_on_failure`` the result has no outputs. Read the result's
status or ``error_code`` before ``status_code``, because a 200 here is not a usable answer (#128).

Kept connections
~~~~~~~~~~~~~~~~

By default the task opens a connection for each request and closes it, which for HTTPS means a TLS
handshake each time. From 0.36.0 a stage can set ``keep_alive`` to true. The request then goes out on
an idle connection to the same scheme, host and port when the process holds one, and the connection
stays open for the next request.

.. code-block:: python

    context = {"url": "https://mail.example/api/label", "method": "POST", "json": {...}, "keep_alive": True}

The connections are shared by the stages and threads of one process. A connection is kept only when
the response was read to its end and the server did not ask to close it. A response over
``max_response_size``, a body that ends early, a timeout or any other error closes it. Before a kept
connection is used again the task checks that the server has not closed it. If a GET, HEAD, PUT, DELETE
or OPTIONS still fails on a kept connection before any response arrives, the task sends it once more
on a new connection. It does not do that for a POST or a PATCH, because the server may have acted on
the first one. The failure is reported, and ``retries`` applies as for any other.

The SSRF check runs when each connection is made. A kept connection stays with the address that was
checked. Requests with ``allow_private_urls`` and requests without it never share a connection, and
neither do requests with different ``verify_ssl``, ``ca_cert``, ``client_cert`` or ``client_key``. From
0.42.0 a connection is also used again only for the tenant that opened it.

The process holds at most 8 idle connections for a host, and from 0.42.0 at most 64 in all. When there
are more, it closes the one that has been idle longest. A connection that has been idle for more than
30 s is not used again, and is closed the next time a request with ``keep_alive`` ends. A request that goes through a proxy is sent as it is without ``keep_alive``. Two
requests that follow a redirect use two connections, since a redirect and its target are separate
requests.

Names that are also stage types
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

``wait`` is a built-in stage type. A stage of type ``wait`` that lists no tasks is planned by the
built-in ``WaitStageBuilder``, which gives it a ``WaitTask``. A task you register under the name ``wait``
is not called for such a stage, and from 0.35.0 the registry logs a warning when you register one. Give
your own stage types and tasks a prefix, for example ``rules.wait``, and register with ``strict=True`` to
have a clash with an existing task name raise.

DockerTask
~~~~~~~~~~

Runs Docker containers with volumes, environment variables and resource limits.

.. code-block:: python

    TaskExecution.create("docker", "docker")
    # Context: {"action": "run", "image": "alpine", "command": "echo hi"}

A privileged container, a capability that opens the host, the network of the host or of another container, a
``security_opt``, ``gpus`` and a build from a URL have to be allowed on the worker. The host path of a volume and a local build context have
to lie in a directory that the worker allows. :doc:`worker_permissions` lists the settings.

SSHTask
~~~~~~~

Runs a command on another host with the ``ssh`` program of the worker.

.. code-block:: python

    TaskExecution.create("ssh", "ssh")
    # Context: {"host": "build.example.com", "user": "deploy", "command": "uptime"}

A host with a private address and a ``key_file`` outside the allowed directories need a setting on the
worker, and ``~/.ssh/config`` is not read without one. The remote shell runs ``command`` as text, and
``SSHTask`` does not replace placeholders in it.

Advanced Task Features
----------------------

Skippable Tasks
~~~~~~~~~~~~~~~

Implement ``SkippableTask`` to conditionally skip execution logic.

.. code-block:: python

    class MySkippable(SkippableTask):
        def is_enabled(self, stage: StageExecution) -> bool:
            return stage.context.get("feature_flag") == True

Retryable Tasks
~~~~~~~~~~~~~~~

Implement ``RetryableTask`` for polling or unreliable operations. The engine handles backoff and timeouts.

A retryable task has two limits:

*   ``get_timeout()`` (or ``get_dynamic_timeout(stage)``) is the **total** time the task may
    spend across all its executions, measured from its first start. When it is exceeded the
    engine calls ``on_timeout(stage)``: a returned ``TaskResult`` is processed as the task's
    result, and ``None`` completes the task as ``TERMINAL``.
*   ``get_execution_timeout(stage)`` bounds a **single** ``execute()`` call. It defaults to the
    total limit; override it to bound each poll separately. A call that exceeds it also goes
    through ``on_timeout(stage)``.

The total limit is wall-clock time. Time the engine was not running counts towards it, and
the engine checks it before it calls ``execute()``. A task whose answer may have arrived
while nothing was polling should look once more in ``on_timeout`` and return what it finds.
``SubWorkflowTask`` and ``HighwayTask`` do this.

A ``TransientError`` raised by ``execute()`` is retried with backoff up to ``max_attempts``
(10) **consecutive** times; a ``RUNNING`` result resets the count. Any other exception ends
the task ``TERMINAL``.

.. code-block:: python

    class WaitForDeploy(RetryableTask):
        def get_timeout(self) -> timedelta:
            return timedelta(hours=2)

        def get_execution_timeout(self, stage: StageExecution) -> timedelta:
            return timedelta(seconds=30)

        def get_backoff_period(self, stage: StageExecution, duration: timedelta) -> timedelta:
            return timedelta(seconds=10)

        def execute(self, stage: StageExecution) -> TaskResult:
            return TaskResult.success() if deployed(stage) else TaskResult.running()

Timers
~~~~~~

``TimerTask`` waits until an absolute time. The stage context names either ``until``
(an ISO 8601 time with a UTC offset, or epoch seconds) or ``duration_seconds``, counted
from the task's first execution. The first execution records ``_timer_armed_at`` and
``_timer_due_at`` in the stage context and asks the engine to run it again at the due
time. The execution at or after the due time succeeds. A delivery before the due time,
after a crash or a redelivery, asks again for the due time. A pause does not move the
due time.

A timer has no total limit. One that is handled after its due time fires then, however
late: after an engine outage, or behind a backlog. ``grace`` (five minutes) and
``unarmed_timeout`` (one hour) bound a single ``execute()`` call.

.. code-block:: python

    StageExecution(ref_id="cooling_off", type="timer", name="Cooling off",
                   context={"duration_seconds": 3600})
    StageExecution(ref_id="go_live", type="timer", name="Go live",
                   context={"until": "2026-11-19T09:00:00+00:00"})

A stage of type ``timer`` that lists no tasks is given a ``TimerTask`` by the built-in
``TimerStageBuilder``, from 0.38.0. Up to 0.37.0 such a stage had no builder and completed at
once, and the two stages above needed an explicit task to wait. A timer stage with neither
``until`` nor ``duration_seconds`` fails with ``TimerTask``'s error.

``WaitTask`` is built on ``TimerTask``. It reads ``waitTime`` in seconds, keeps
``waitStartTime`` in the context and reports ``waitedSeconds`` in the outputs.

A ``RUNNING`` result from any ``RetryableTask`` may carry ``scheduled_time`` (an epoch
millisecond). The engine stores it on ``stage.scheduled_time`` while the task waits and
clears it when the task completes. It is a record for whoever reads the stage. The delay
before the next execution comes from ``get_backoff_period``.

Task Cleanup
~~~~~~~~~~~~

Implement ``on_cleanup`` to release resources when a stage enters a terminal state:

.. code-block:: python

    class MyTask(Task):
        def execute(self, stage: StageExecution) -> TaskResult:
            # Acquire resources
            temp_file = create_temp_file()
            stage.context["temp_file"] = temp_file

            # Do work...
            return TaskResult.success()

        def on_cleanup(self, stage: StageExecution) -> None:
            """Called automatically on terminal state (success, failure, or cancel)."""
            temp_file = stage.context.get("temp_file")
            if temp_file:
                cleanup_temp_file(temp_file)

The ``on_cleanup`` method is:

*   Called automatically when stage enters terminal state
*   Called even after process crash (on recovery)
*   Timeout-protected (30 seconds default)

For more complex cleanup, use the finalizer registry:

.. code-block:: python

    from stabilize.finalizers import get_finalizer_registry

    class MyTask(Task):
        def execute(self, stage: StageExecution) -> TaskResult:
            # Register cleanup callback
            registry = get_finalizer_registry()
            registry.register(
                stage.id,
                "cleanup_external_resource",
                lambda: cleanup_external_api(stage.context["resource_id"])
            )

            # Do work...
            return TaskResult.success()
