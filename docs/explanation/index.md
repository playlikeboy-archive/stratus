# Explanation

Background: why stratus is built the way it is, and what follows from it.

| Page | About |
|---|---|
| [How stratus works](architecture.md) | one process, one port, accounts, IAM enforcement, services in memory, S3 bytes on disk, deterministic time |
| [How state is kept](state.md) | snapshots, atomic files, one directory per account, applying the manifest over saved data, resuming executions |
| [Compared with LocalStack](localstack.md) | the benchmark, its method, and what it does not compare |
