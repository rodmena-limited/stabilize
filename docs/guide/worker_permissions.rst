What a Task May Use on Its Worker
=================================

From 0.42.0 the built-in tasks ask their worker before they use its files, its environment, another
interpreter, a private host or a Docker option that opens the host. The person who runs the worker
decides. A stage can ask for these things and cannot grant them.

A workflow definition still runs code. A command, a script or an image runs with the rights of the
worker process, and whoever may write a definition can do what that process can do. The settings on this
page do not change that. They limit the harm of a value that a correct definition takes from outside,
for example a file name in a request or the output of an earlier stage.

Upgrading from 0.41.0
---------------------

In 0.41.0 all of the following worked without a setting. In 0.42.0 the task ends ``TERMINAL``, and its
error names the context key and the variable to set. A command that reads a variable of the worker still
runs, but the variable is empty. The worker logs a warning when a shell command names such a variable.

.. list-table::
   :header-rows: 1
   :widths: 48 52

   * - Your workflows
     - Set on the worker
   * - Read a variable of the worker in a command or a script, such as ``DATABASE_URL``
     - ``STABILIZE_TASK_INHERIT_ENV=DATABASE_URL``, or pass it in the ``env`` of the stage
   * - Upload, download, run or mount a file outside the worker's working directory, or name a
       certificate there in ``HTTPTask``
     - ``STABILIZE_TASK_FILE_ROOTS=/srv/files:/var/exports``
   * - Set ``python_path``
     - ``STABILIZE_TASK_INTERPRETERS=/opt/venv/bin/python``
   * - Use ``SSHTask`` to a host in your own network
     - ``STABILIZE_TASK_PRIVATE_HOSTS=10.0.0.0/8``
   * - Rely on ``~/.ssh/config``
     - ``STABILIZE_TASK_SSH_CONFIG=/home/worker/.ssh/config``
   * - Run a privileged container, use the network of the host or give a container GPUs
     - ``STABILIZE_TASK_DOCKER_ALLOW=privileged,host-network,gpus``
   * - Build an image from a URL or a Git address
     - ``STABILIZE_TASK_DOCKER_ALLOW=remote-build``
   * - Give ``LLMTask`` its key in the stage context
     - Set the key in the worker's environment or give the task a client
   * - Name a model server on this machine or in your own network in an LLM stage
     - ``OPENAI_BASE_URL=http://localhost:8000/v1``, or its host in ``STABILIZE_TASK_PRIVATE_HOSTS``

The settings
------------

A task reads the variables when it runs. Lists of names are separated by commas, and lists of paths by
``:`` as in ``PATH``.

.. list-table::
   :header-rows: 1
   :widths: 34 26 40

   * - Variable
     - Without it
     - What it allows
   * - ``STABILIZE_TASK_INHERIT_ENV``
     - The list below
     - Further variables that ``ShellTask`` and ``PythonTask`` pass to the process they start.
       ``AWS_*`` allows a prefix and ``*`` all variables.
   * - ``STABILIZE_TASK_FILE_ROOTS``
     - The working directory of the worker
     - Directories in which ``upload_file``, ``download_to``, ``script_file``, ``key_file``,
       ``ca_cert``, ``client_cert``, ``client_key``, the host path of a Docker volume, a local build
       context and its ``dockerfile`` have to lie. The same holds for a ``cwd`` that comes from an
       earlier stage. Setting it replaces the working directory.
   * - ``STABILIZE_TASK_INTERPRETERS``
     - The interpreter of the worker
     - Programs that ``python_path`` may name. ``*`` allows any.
   * - ``STABILIZE_TASK_PRIVATE_HOSTS``
     - None
     - Private hosts for ``SSHTask`` and for a ``base_url`` or ``highway_api_endpoint`` in a stage. An
       entry is a name, a pattern such as ``*.internal``, an address or a network.
   * - ``STABILIZE_TASK_DOCKER_ALLOW``
     - None
     - Any of ``privileged``, ``capabilities``, ``host-network``, ``container-network``,
       ``security-opt``, ``gpus`` and ``remote-build``.
   * - ``STABILIZE_TASK_SSH_CONFIG``
     - ``ssh`` reads no configuration file
     - The file that ``ssh`` reads.
   * - ``STABILIZE_TASK_LLM_CONTEXT_KEY``
     - Off
     - ``1`` lets ``LLMTask`` use an ``api_key`` from the stage context, where it is stored as plain text.

A process that ``ShellTask`` or ``PythonTask`` starts always receives ``PATH``, ``HOME``, ``USER``,
``LOGNAME``, ``SHELL``, ``TERM``, ``LANG``, ``LANGUAGE``, ``LC_*``, ``TZ``, ``TMPDIR``, ``VIRTUAL_ENV``,
``PYTHONPATH``, ``PYTHONHOME``, ``PYTHONUTF8``, ``PYTHONIOENCODING``, ``LD_LIBRARY_PATH``,
``SSL_CERT_FILE`` and ``SSL_CERT_DIR`` where the worker has them, and the ``env`` of its stage.

A worker whose working directory is ``/`` allows no file until ``STABILIZE_TASK_FILE_ROOTS`` is set.
Paths are compared after symbolic links have been followed.

The same settings can be given in code, for one task class of one registry:

.. code-block:: python

    from stabilize import ShellTask, TaskRegistry
    from stabilize.tasks.worker_policy import WorkerPolicy

    registry = TaskRegistry()
    registry.register("shell", ShellTask(policy=WorkerPolicy(inherit_env=("DATABASE_URL",))))

A task that has a policy does not read the variables.

Values from earlier stages
--------------------------

The context of a stage is filled with the outputs of the stages before it (see :doc:`data_flow`). A key
that switches a guard off is therefore taken only from the stage's own definition, or from a value a
task of the same stage has written. When only an earlier stage supplies it, the task leaves it out and
the worker logs a warning. The keys are:

.. list-table::
   :header-rows: 1
   :widths: 22 78

   * - Task
     - Keys
   * - ``ShellTask``
     - ``shell``, ``env``
   * - ``PythonTask``
     - ``python_path``, ``env``
   * - ``HTTPTask``
     - ``allow_private_urls``, ``verify_ssl``, ``ca_cert``, ``client_cert``, ``client_key``, and
       ``headers`` and ``body`` as before
   * - ``DockerTask``
     - ``privileged``, ``allow_privileged``, ``cap_add``, ``allow_dangerous_capabilities``,
       ``security_opt``, ``network``, ``volumes``, ``gpus``
   * - ``SSHTask``
     - ``strict_host_key``
   * - ``LLMTask`` and ``AgentLoopTask``
     - ``base_url``, ``api_key``
   * - ``HighwayTask``
     - ``highway_api_endpoint``, ``highway_api_key``

``command``, ``script``, ``image``, ``url`` and the other keys that say what to do may still come from an
earlier stage. Do not let a stage output one of them from text you do not trust.

A stage that checks out a repository may name its directory for the stages behind it. ``ShellTask`` and
``PythonTask`` take such a ``cwd``, and ``DockerTask`` such a ``context``, when it lies in the allowed
directories. Otherwise the task ends ``TERMINAL``. A ``cwd`` in the stage's own definition may be any
directory, because the command beside it could change to that directory itself. ``SSHTask`` takes the
``key_file`` of an earlier stage under the same condition, for a stage that creates a host and its key.

Containers
----------

``privileged`` needs ``allow_privileged`` in the stage and ``privileged`` in the setting. The capabilities
that open the host, among them ``ALL``, ``SYS_ADMIN``, ``NET_ADMIN`` and ``SYS_PTRACE``, need
``allow_dangerous_capabilities`` in the stage and ``capabilities`` in the setting. ``CAP_SYS_ADMIN`` and
``sys_admin`` count as ``SYS_ADMIN``. The network ``host`` needs ``host-network``, and
``container:<name>`` needs ``container-network``. A ``security_opt`` other than ``no-new-privileges``
needs ``security-opt``, and ``gpus`` needs ``gpus``.

The Docker daemon fetches a build context that is a URL or a Git address, and it can reach the hosts in
your network. Such a ``context`` needs ``remote-build`` and has to be in the definition of the stage that
builds. The address of an earlier stage is refused. A ``dockerfile`` beside it is a path in that context, or
an address under the same rules. An absolute path names a file of the worker and has to lie in the allowed
directories.

An image, a container name or a tag that starts with ``-`` or holds white space is refused.

Private addresses
-----------------

``SSHTask`` looks the host up, refuses it when one of its addresses is private, loopback or link-local,
and connects to the address it has checked. A host that ``STABILIZE_TASK_PRIVATE_HOSTS`` lists by its
name is not looked up.

``ssh`` uses the keys in ``~/.ssh`` and the agent in ``SSH_AUTH_SOCK`` of the worker when a stage names no
``key_file``. With a ``key_file`` it uses that key only. Run the worker under an account whose keys every
stage may use.

A ``base_url`` in the context of an LLM stage goes through the same check. The server that
``OPENAI_BASE_URL`` names, or ``https://api.openai.com/v1`` without it, is always allowed. The key in
``OPENAI_API_KEY`` goes to that server only. Another server that a stage names receives no key of the worker.
A client that you create in code and pass to the task is used as it is.

The client does not follow a redirect of a model server. The task ends ``TERMINAL``, and its error names the
address to set instead.

``HTTPTask`` refuses a private address. There are two ways to allow one:

* The worker names the hosts when it builds the task. This opens these hosts and no other private address, for all
  stages of the task type:

  .. code-block:: python

      registry.register("http", HTTPTask(policy=WorkerPolicy(private_hosts=("10.20.0.0/16", "*.internal"))))

  A name in the list is trusted whatever address it has. The redirects of a server follow the same list. Up to
  0.42.0 the task took this policy and ignored ``private_hosts``. ``STABILIZE_TASK_PRIVATE_HOSTS`` has no effect on
  ``HTTPTask``. To use it there as well, pass ``policy=WorkerPolicy.from_env()``.
* A stage sets ``allow_private_urls``, and no setting of the worker is needed. This turns the address check off for the
  stage. The request can then go to any address the worker reaches, including ``127.0.0.1`` and the metadata service of
  a cloud at ``169.254.169.254``. Leave it off for a stage whose ``url`` comes from someone you do not trust.

When a server redirects a request to another scheme, host or port, only ``Accept``, ``Content-Type`` and
``User-Agent`` are sent there. 0.41.0 also sent ``Authorization`` and the headers of the stage.

Secrets
-------

``ShellTask``, ``PythonTask`` and ``HTTPTask`` take a list ``secrets`` with the names of context keys. The
values of those keys are replaced by ``***`` in the log and in what the task stores. That covers a list
or a dictionary with the text in it, binary output before it is encoded, the forms a value takes in
a URL or in quoted text, and the error message of a task that failed. For the first two tasks a name may
also stand for an entry of ``env``.

``HTTPTask`` stores the answer of the server as it arrived. When a server repeats your token in its
answer, the token is in ``body``. For such a server, use a subclass that takes the value out before it
returns its result.

The masking applies to what the task returns. The context of the stage is stored as you wrote it, and anyone who
can read the database can read a secret in it. That holds for ``bearer_token`` and
``auth`` of ``HTTPTask`` and for ``highway_api_key`` too. Give a task its secret in code or through the
environment of the worker, for example with a subclass that sets the header when it runs
(see :doc:`tasks`).

``LLMTask`` and ``AgentLoopTask`` do not use an ``api_key`` from the context. They replace it with ``***``
in the stored stage and end ``TERMINAL``, unless ``STABILIZE_TASK_LLM_CONTEXT_KEY`` is set. The key was
readable in the database until the task ran. Issue a new one.
