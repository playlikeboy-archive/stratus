# Lambda functions

stratus emulates the Lambda API — functions, versions, aliases, invocations, event source
mappings — but **ships no language runtimes**. It runs a function's code in one of two ways:

1. **Endpoint functions.** The function's code runs in a container or process you start, behind
   an HTTP endpoint that speaks the protocol of the
   [Runtime Interface Emulator](https://github.com/aws/aws-lambda-runtime-interface-emulator)
   (RIE). Every AWS base image (`public.ecr.aws/lambda/...`) includes it, so any runtime works:
   Node.js, Python, Java, .NET, Ruby, or your own image.
2. **Native functions.** A function with the `provided.al2` or `provided.al2023` runtime whose zip
   holds an executable `bootstrap` (a Go or Rust binary built for Lambda, for example) runs as a
   child process of stratus, served the Lambda Runtime API.

A function with any other runtime and no endpoint is created and listed like any other, but
invoking it fails with `InvalidRuntimeException` naming these two ways.

## Endpoint functions

stratus invokes an endpoint function with
`POST <endpoint>/2015-03-31/functions/function/invocations`, the request the RIE serves, and
passes back what it answers. The endpoint is given in one of two ways:

- in the manifest, with `endpoint:`;
- through the API, as the tag `stratus:endpoint` on the function, which `CreateFunction`,
  `TagResource` and `UntagResource` set and change at any time.

```yaml
lambda:
  functions:
    - name: resize
      endpoint: http://resize:8080
      timeoutSeconds: 10
      environment:
        BUCKET: images
      eventSources:
        - queue: resize-jobs
          batchSize: 5
```

```sh
aws --endpoint-url http://localhost:4566 lambda create-function \
  --function-name resize --package-type Image \
  --code ImageUri=resize:latest --role arn:aws:iam::000000000000:role/lambda \
  --tags stratus:endpoint=http://resize:8080
```

The function's `Timeout` is applied: an endpoint that does not answer in time gives the function
error `Sandbox.Timedout`. An endpoint that cannot be reached gives the function error
`Stratus.EndpointUnreachable`, and an answer other than 200 the function error
`Stratus.EndpointError`, so a test sees what went wrong in the invocation's result. A function
error is recognised by the `X-Amz-Function-Error` header or by the error document the RIE answers
with (`{"errorType": ..., "errorMessage": ...}`).

The function's environment variables are set on its container, not by stratus: give them to the
container as well as, or instead of, to the function.

### With Docker Compose

An AWS base image serves the RIE on port 8080:

```yaml
services:
  stratus:
    image: stratusemulator/stratus
    command: ["-manifest", "/stratus.yaml"]
    ports: ["4566:4566"]
    volumes: ["./stratus.yaml:/stratus.yaml:ro"]

  resize:
    image: public.ecr.aws/lambda/nodejs:22
    command: ["index.handler"]
    volumes: ["./resize:/var/task:ro"]
    environment:
      # Calls the function makes to AWS go to stratus.
      AWS_ENDPOINT_URL: http://stratus:4566
      AWS_ACCESS_KEY_ID: test
      AWS_SECRET_ACCESS_KEY: test
      AWS_REGION: eu-central-1
      BUCKET: images
```

with `endpoint: http://resize:8080` in `stratus.yaml`. Any image built `FROM` an AWS base image
works the same way, and so does a function you run on your machine under the
[RIE binary](https://github.com/aws/aws-lambda-runtime-interface-emulator), with
`endpoint: http://host.docker.internal:9000` when stratus runs in Docker.

## Native functions

A function with the `provided.al2` or `provided.al2023` runtime whose zip has `bootstrap` at its
root runs in stratus itself:

```yaml
lambda:
  functions:
    - name: orders
      runtime: provided.al2023
      handler: bootstrap
      zipFile: build/orders.zip      # relative to the manifest
      environment:
        TABLE: orders
```

On the first invocation stratus unpacks the zip under its data directory and starts `bootstrap`
with the environment Lambda gives it: `AWS_LAMBDA_RUNTIME_API`, `_HANDLER`, `LAMBDA_TASK_ROOT`,
`AWS_REGION`, `AWS_LAMBDA_FUNCTION_NAME`, `AWS_LAMBDA_FUNCTION_VERSION`,
`AWS_LAMBDA_FUNCTION_MEMORY_SIZE`, `AWS_LAMBDA_LOG_GROUP_NAME`, `AWS_LAMBDA_LOG_STREAM_NAME`,
dummy credentials (`AWS_ACCESS_KEY_ID=stratus` in the default account, the account id in any other
[account](accounts.md), so that calls back to stratus act in the function's account), `TZ`, `LANG`, `PATH`, `LD_LIBRARY_PATH`, and the
function's own variables. The process gets events from the Runtime API (`/next`, `/response`,
`/error`, `/init/error`, with the `Lambda-Runtime-*` headers and the deadline) like in Lambda,
so `aws-lambda-go`, the Rust runtime and any custom runtime work unchanged. Its output goes to
stratus's log, and the last 4 KB of it to `LogType: Tail`.

A process stays warm and serves the next invocations; up to 10 run at once per function version
(or the function's reserved concurrency, when lower). A process is killed when its invocation
times out, when it exits, when the function's code or configuration changes, when the function
is deleted, on a reset and when stratus stops.

The binary runs on the machine stratus runs on: build it for that system and architecture
(`GOOS=linux GOARCH=amd64 CGO_ENABLED=0` for the Docker image on an x86 host). A binary for
another system or architecture fails with a message that says so. The distroless image has no
shell and no C library, so a statically linked binary is the one that runs in it.

To make your function's AWS calls reach stratus, set `AWS_ENDPOINT_URL` in its environment, for
example `AWS_ENDPOINT_URL: http://localhost:4566`.

The function's execution role is stored, never assumed. With
[`-enforce-iam`](iam-enforcement.md), the dummy credentials are a key stratus did not issue, so the
function's calls act as the root user of its account and are allowed. To have them
checked, give the function an IAM user's access key in its environment.

!!! warning "Native functions run code you give stratus"
    A native function is an executable from a zip handed to `CreateFunction` or
    `UpdateFunctionCode`, run with the rights of the stratus process. That is the point, but it
    also means anyone who can reach stratus's port can run code on its machine. Do not expose a
    stratus that serves native functions to a network you do not trust. stratus runs nothing but a
    function's own `bootstrap`, and refuses a zip with an entry that would land outside the
    function's directory (an absolute path, `..`, or a symbolic link).

## Event sources and triggers

- **SQS, Kinesis and DynamoDB streams** through event source mappings (`CreateEventSourceMapping`
  or `eventSources:` in the manifest), with the events Lambda sends, batch sizes, batching
  windows, `ReportBatchItemFailures`, and for streams the starting position, ordering per shard,
  retries, `BisectBatchOnFunctionError`, `MaximumRetryAttempts` and an on-failure destination.
  Messages a function handled are deleted from the queue; failed ones become visible again and
  reach the queue's dead-letter queue by its redrive policy.
- **SNS** subscriptions with the `lambda` protocol.
- **S3** event notifications (`LambdaFunctionConfigurations`, or `function:` in a bucket's
  `notifications` in the manifest).
- **Step Functions**: `arn:aws:states:::lambda:invoke`, its `.waitForTaskToken` form, and a
  function ARN as a `Task`'s `Resource`. The function need not exist when the state machine is
  created; a task on a missing function fails with `Lambda.ResourceNotFoundException`.
- **Asynchronous invocations** (`InvocationType: Event`, `InvokeAsync`) retried twice, with
  on-success and on-failure destinations (SQS, SNS, Lambda) and a dead-letter queue.

## Function URLs

`CreateFunctionUrlConfig` gives the function a URL on stratus,
`http://localhost:4566/_stratus/lambda/url/<function>/` (or `.../<function>:<alias>/`). A request
to it invokes the function with the payload format 2.0 event and answers with the function's
response, as a function URL does. `AuthType` and CORS are stored, not enforced.

## Go tests

The `lambda` package's `Service` has `Invoke(function string, payload []byte, async bool)` and
`FunctionExists(function string) bool`, for other parts of the emulator. In tests, the
`stratustest` package starts stratus with a manifest whose `endpoint:` is an `httptest.Server`
that answers `POST /2015-03-31/functions/function/invocations`: see
[Go tests](go-tests.md).

See [Services](../reference/services.md#lambda) for the operations and the differences from
Lambda, and [Manifest](../reference/manifest.md#lambdafunctions) for the manifest keys.
