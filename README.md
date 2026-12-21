# Installation

To install the CLI, we recommend using [uv](https://docs.astral.sh/uv/). Note
that the CLI requires Python 3.10 or greater.

If you don't already have `uv`, follow the [installation
instructions](https://docs.astral.sh/uv/getting-started/installation/). Then
install the CLI as a tool:

```bash
uv tool install aqora
```

This makes the `aqora` command available globally. To upgrade later, run:

```bash
uv tool upgrade aqora
```

## Notes for Windows users

If `uv` gives you a warning that the script is not on your PATH, you can copy the
directory in the warning and add it to your path by [following the instructions
here](https://www.java.com/en/download/help/path.html)

You may also need to install the latest Visual C++ Redistributable Version. You
can find [the latest version here](https://learn.microsoft.com/cpp/windows/latest-supported-vc-redist?view=msvc-170#latest-microsoft-visual-c-redistributable-version)

# Getting Started

To verify the installation, the following should output helpful information

```bash
aqora help
```

Once the CLI has installed you can login to your account with the following command

```bash
aqora login
```

Explore datasets, workspaces and quantum hardware on [aqora.io](https://aqora.io)!

# Storage

Every account comes with private S3 storage. The credentials are short-lived
and derived from your login, so they stop working when you log out.

Export them for any S3 client, including Rust's `object_store`, the AWS SDKs and
the AWS CLI:

```bash
eval "$(aqora store credentials --format env)"
```

Or install an AWS profile that mints fresh credentials whenever they expire:

```bash
aqora store configure-aws
aws --profile aqora s3 ls s3://<your username>/
```

`--format json`, `--format aws-process` and `--format duckdb` are also
available. From Python, `aqora.Store` hands back ready-made clients that renew
their credentials on their own:

```python
from aqora import Store

store = Store()
s3 = store.obstore()          # obstore.store.S3Store
client = store.boto3()        # boto3 S3 client
fs = store.s3fs()             # s3fs.S3FileSystem
store.duckdb(con)             # registers an S3 secret on a DuckDB connection
creds = store.credentials()   # or `await store.credentials_async()`
```

Each helper needs its library installed, for example `pip install aqora[obstore]`.
Inside a workspace runner no login is needed. Viewer and API-key sessions need
the `read:storage` scope, and `write:storage` to write.

# Competitions

Submit to a competition from the command line:

```bash
aqora competition info <slug>                    # artifacts, metrics, deadline, submissions left today
aqora competition kit <slug>                     # the evaluator, to evaluate submissions locally
aqora competition submit <slug> submission/ --wait
aqora competition submissions <slug>             # your submissions and their results
aqora competition status <submission-id> --wait  # one submission's evaluation
```

A submission is a directory holding one file per artifact, named after it
(e.g. `submission/circuit.qasm`). Every file in it but hidden ones (`.name`)
must be an artifact of the competition; optional artifacts may be left out.
`--artifact NAME=PATH` passes a file from elsewhere.

`aqora competition kit <slug>` downloads the competition's evaluator into
`./<slug>` (`--dir` to choose, `--force` to write into a directory that isn't
empty), with a `.env` holding an API key of yours. Put a submission's files in
its `submission/` directory, then run the evaluator as is (`uv run
evaluator.py`, `python evaluator.py` or `marimo edit evaluator.py`): it
evaluates them as aqora does, as a practice run. Never share or commit `.env`:
downloading the kit again replaces its key.

The CLI and the `aqora` Python package authenticate with an API key when one
is given (`--api-key`, or `AQORA_API_KEY`), and with your `aqora login`
otherwise. Without `AQORA_API_KEY` or `AQORA_URL` in the environment, they
read them from the `.env` of the current directory, or of its nearest parent
that has one, such as a kit's.

Every command takes `--json`. A JSON error carries a `message`, a `kind`
(`user`: something to fix on your side; `system`: the platform or the network
failed), a machine-readable `code` when there is one (e.g. `INTERRUPTED` on
Ctrl-C), and, once the submission was created, `submission` (`id`, `uuid`, and
for a failed `submit`, whether its draft was `deleted`). Interrupting
`submit` deletes its draft, unless it was already submitted.

A submission's `result` says where it stands: its `status` (`DRAFT`,
`SUBMITTED`, `QUEUED`, `RUNNING`, `ACCEPTED`, `REJECTED`, `ERROR` or
`DISQUALIFIED`), whether it is `settled` (not queued or running), the `kind`,
`message` and `attempt` of the evaluation it comes from, and the `metrics`
measured last. `--wait` returns once the submission is settled, and fails at
once with `SUBMISSION_NOT_SUBMITTED` for a draft, which never settles.

Or from Python:

```python
from aqora.competitions import submit

submission = submit("<slug>", "submission/", wait=True)
# or each file: submit("<slug>", {"circuit.qasm": "out/circuit.qasm"})
print(submission.evaluation, submission.score)
```

Hosts write an evaluator notebook, which the platform runs on each submission
with `python -m aqora.competitions.evaluate` (see its docstring for the
contract): `verify(submission, practice_run=True)` accepts a submission or
raises `Rejected` to reject it, and `measure(submission, practice_run=True)`
returns its `Metrics`. `submission` is the directory of the submission's
files; aqora passes `practice_run=False` when it ranks the submission. An
evaluator must never execute submitted code (no `exec`, `import`,
`pickle.load` or running of submitted files): it reads, parses and measures
them only.

# Contributing

We strongly recommend you to install a stable Rust toolchain using [Rustup](https://rustup.rs/), and a
[stable Python](https://www.python.org/downloads/) runtime through official distributions.

Our main branch is called `main`. Please open a pull-request up-to-date to that branch
when you request our feedback.

Please follow [Conventional
Commits](https://www.conventionalcommits.org/en/v1.0.0/), which allows our
project to have beautiful changelogs based on your commit messages. We strongly
encourage you to install [Cocogitto](https://docs.cocogitto.io/):

```bash
$ cargo install cocogitto cargo-edit
$ cog install-hook --all

