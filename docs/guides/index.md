# Guides

Task-oriented pages. Each one starts from a goal and ends with it done.

| Guide | When you need it |
|---|---|
| [Docker and Compose](docker.md) | running stratus next to your services, with a health check others can wait on |
| [Go tests](go-tests.md) | an emulator inside a Go test, with no container |
| [Testcontainers](testcontainers.md) | an emulator in a container from a Go test |
| [Keeping data across restarts](persistence.md) | a long-lived local stack whose data must survive `docker compose down` |
| [Moving from LocalStack](from-localstack.md) | replacing LocalStack in an existing project |
| [Web panel](web-panel.md) | looking at, searching and changing the data by hand |
| [Several accounts](accounts.md) | two or more AWS accounts in one emulator: same-named resources side by side, and messages between accounts |
| [Enforcing IAM policies](iam-enforcement.md) | testing that a role's or a user's policy allows what your code does, and finding the permissions it lacks |
| [Simulating throttling and failures](throttling-and-failures.md) | testing retries and error handling: DynamoDB and Kinesis throttling what exceeds a table's or a shard's capacity, and any call of any service made to fail or answer late |
| [Lambda functions](lambda.md) | running Lambda functions, from an AWS base image or a `provided.*` binary, with their triggers |
