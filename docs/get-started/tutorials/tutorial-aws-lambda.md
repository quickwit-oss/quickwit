---
title: AWS Lambda traces and logs
description: Send traces and logs from AWS Lambda functions into Quickwit with OpenTelemetry.
tags: [aws, lambda, otel, traces, logs]
sidebar_position: 2
---

In this tutorial, we will send telemetry from an AWS Lambda function into Quickwit. Traces go through the [OpenTelemetry Lambda layers](https://github.com/open-telemetry/opentelemetry-lambda), which run an OpenTelemetry Collector as a Lambda extension and forward spans to Quickwit's OTLP gRPC endpoint. Logs go through a CloudWatch Logs subscription filter that forwards log events to Quickwit's ingest API.

The two parts are independent: follow the traces part, the logs part, or both.

## Prerequisites

- An AWS account with the [AWS CLI](https://docs.aws.amazon.com/cli/latest/userguide/getting-started-install.html) installed and configured. The examples use `us-east-1`; replace `<region>` with your region.
- A Quickwit instance the Lambda functions can reach, with ports `7280` (REST and ingest API) and `7281` (OTLP gRPC) open to it. That can be a Quickwit node on an EC2 instance in the same VPC, or any other reachable host. The commands below use two shell variables for its address:

```bash
export QUICKWIT_HOST=http://<quickwit-host>:7280
export QUICKWIT_OTLP_HOST=<quickwit-host>:7281
```

- Python 3.12 and `zip` to build the deployment packages.

:::note

This walkthrough uses plaintext gRPC and HTTP, like the other tutorials in this section. Do not expose Quickwit on the public internet without TLS and authentication in production.

:::

## Send traces with the OpenTelemetry Lambda layers

The setup uses two layers from the [open-telemetry/opentelemetry-lambda](https://github.com/open-telemetry/opentelemetry-lambda) project: a collector layer that runs the OpenTelemetry Collector as a Lambda extension, and a Python layer that instruments the function. No code change is needed in the function itself: the Python layer wraps the handler and creates a span for each invocation, and auto-instruments supported libraries such as `requests` and `boto3`.

### Write the function

Create a directory for the traced function with a handler that makes one HTTP call and prints its status. The `print` output lands in CloudWatch Logs, which the logs part of this tutorial picks up.

```python title="traces-demo/lambda_function.py"
import json

import requests


def lambda_handler(event, context):
    response = requests.get("https://httpbin.org/get", timeout=10)
    print(f"httpbin status: {response.status_code}")
    return {"statusCode": 200, "body": json.dumps({"status": response.status_code})}
```

### Configure the collector extension

The collector extension reads its configuration from a file bundled in the deployment package. Create `collector.yaml` next to the handler. It receives spans from the instrumented function on `localhost:4317` and exports them to Quickwit over gRPC.

```yaml title="traces-demo/collector.yaml"
receivers:
  otlp:
    protocols:
      grpc:

processors:
  batch:

exporters:
  otlp/quickwit:
    endpoint: ${env:QUICKWIT_OTLP_HOST}
    tls:
      insecure: true

service:
  pipelines:
    traces:
      receivers: [otlp]
      processors: [batch]
      exporters: [otlp/quickwit]
```

The `endpoint` uses the `QUICKWIT_OTLP_HOST` variable from the function environment, so the same file works for any Quickwit host. Replace `${env:QUICKWIT_OTLP_HOST}` with a literal `host:7281` address if you prefer.

### Package and deploy the function

Build the deployment package and create the function with both layers attached. The layer versions below are the latest at the time of writing; check the [releases page](https://github.com/open-telemetry/opentelemetry-lambda/releases) of the OpenTelemetry Lambda project for newer ones.

```bash
cd traces-demo
zip function.zip lambda_function.py collector.yaml
aws lambda create-function --function-name lambda-traces-demo \
  --runtime python3.12 \
  --role arn:aws:iam::123456789012:role/lambda-basic-execution \
  --handler lambda_function.lambda_handler \
  --zip-file fileb://function.zip \
  --layers arn:aws:lambda:<region>:184161586896:layer:opentelemetry-collector-amd64-0_24_0:1 \
           arn:aws:lambda:<region>:184161586896:layer:opentelemetry-python-0_22_0:1 \
  --environment "Variables={AWS_LAMBDA_EXEC_WRAPPER=/opt/python/otel-handler,OPENTELEMETRY_COLLECTOR_CONFIG_URI=/var/task/collector.yaml,OTEL_SERVICE_NAME=lambda-traces-demo,QUICKWIT_OTLP_HOST=$QUICKWIT_OTLP_HOST}"
```

The environment variables do the following:

- `AWS_LAMBDA_EXEC_WRAPPER` runs the handler through the OpenTelemetry wrapper from the Python layer.
- `OPENTELEMETRY_COLLECTOR_CONFIG_URI` points the collector extension at the bundled `collector.yaml`.
- `OTEL_SERVICE_NAME` sets the service name recorded on every span.
- `QUICKWIT_OTLP_HOST` is read by `collector.yaml` to find Quickwit.

Use the `arm64` collector layer (`opentelemetry-collector-arm64-0_24_0`) instead of the `amd64` one if your function runs on Arm. Replace `arn:aws:iam::123456789012:role/lambda-basic-execution` with the execution role of your function.

### Invoke the function and check the traces

```bash
aws lambda invoke --function-name lambda-traces-demo --cli-binary-format raw-in-base64-out --payload '{}' out.json
cat out.json
```

Quickwit stores the spans in the `otel-traces-v0_9` index, created automatically on first ingest. Wait a few seconds, then search for them in the [Quickwit UI](../../overview/concepts/querying.md): pick the `otel-traces-v0_9` index and run:

```
service_name:lambda-traces-demo
```

You should see one span per invocation, plus a child span for the `requests.get` call to httpbin.org. The same query works through the search API:

```bash
curl "$QUICKWIT_HOST/api/v1/otel-traces-v0_9/search?query=service_name%3Alambda-traces-demo"
```

To browse the traces in Jaeger instead, follow [Plug Quickwit to Jaeger](../../distributed-tracing/plug-quickwit-to-jaeger.md): Jaeger reads the `otel-traces-v0_*` indexes from Quickwit's gRPC endpoint.

## Send logs with a CloudWatch Logs subscription

Lambda writes everything a function prints to CloudWatch Logs. This part subscribes a small forwarder function to that log group and has it post each log event to Quickwit's ingest API.

### Create the logs index

Create an index for the Lambda logs. Save the config below and create the index with the CLI or with cURL.

```yaml title="lambda-logs-index-config.yaml"
version: 0.8
index_id: lambda-logs
doc_mapping:
  mode: dynamic
  field_mappings:
    - name: timestamp
      type: datetime
      fast: true
    - name: log_group
      type: text
      tokenizer: raw
    - name: log_stream
      type: text
      tokenizer: raw
    - name: message
      type: text
      tokenizer: default
  timestamp_field: timestamp
indexing_settings:
  commit_timeout_secs: 30
```

```bash
./quickwit index create --endpoint "$QUICKWIT_HOST" --index-config lambda-logs-index-config.yaml
```

```bash
curl -XPOST -H 'Content-Type: application/yaml' "$QUICKWIT_HOST/api/v1/indexes" --data-binary @lambda-logs-index-config.yaml
```

Run one of the two commands, not both. Both target the Quickwit instance at `$QUICKWIT_HOST`.

### Write the forwarder

The forwarder receives a CloudWatch Logs subscription event, decodes the gzip payload, and posts the log events as NDJSON to the ingest API. It only uses the Python standard library.

```python title="logs-forwarder/lambda_function.py"
import base64
import gzip
import json
import os
import urllib.request
from datetime import datetime, timezone

QUICKWIT_HOST = os.environ["QUICKWIT_HOST"]
INDEX_ID = os.environ.get("QUICKWIT_INDEX_ID", "lambda-logs")


def to_doc(log_group, log_stream, event):
    timestamp = datetime.fromtimestamp(event["timestamp"] / 1000, tz=timezone.utc).isoformat()
    return {
        "timestamp": timestamp,
        "log_group": log_group,
        "log_stream": log_stream,
        "message": event["message"],
    }


def lambda_handler(event, context):
    payload = json.loads(gzip.decompress(base64.b64decode(event["awslogs"]["data"])))
    docs = [to_doc(payload["logGroup"], payload["logStream"], entry) for entry in payload["logEvents"]]
    body = "".join(json.dumps(doc) + "\n" for doc in docs).encode("utf-8")
    request = urllib.request.Request(
        f"{QUICKWIT_HOST}/api/v1/{INDEX_ID}/ingest?commit=force",
        data=body,
        headers={"Content-Type": "application/json"},
        method="POST",
    )
    with urllib.request.urlopen(request, timeout=30) as response:
        return {"statusCode": response.status, "body": f"ingested {len(docs)} log events"}
```

Package and deploy it with the Quickwit address in its environment:

```bash
cd logs-forwarder
zip function.zip lambda_function.py
aws lambda create-function --function-name lambda-logs-forwarder \
  --runtime python3.12 \
  --role arn:aws:iam::123456789012:role/lambda-basic-execution \
  --handler lambda_function.lambda_handler \
  --zip-file fileb://function.zip \
  --timeout 60 \
  --environment "Variables={QUICKWIT_HOST=$QUICKWIT_HOST}"
```

### Subscribe the forwarder to the function's log group

Allow CloudWatch Logs to invoke the forwarder, then attach the subscription filter to the traced function's log group. The empty filter pattern forwards every log event.

```bash
aws lambda add-permission --function-name lambda-logs-forwarder \
  --statement-id allow-cloudwatch-logs \
  --action lambda:InvokeFunction \
  --principal logs.<region>.amazonaws.com \
  --source-arn arn:aws:logs:<region>:123456789012:log-group:/aws/lambda/lambda-traces-demo:*
aws logs put-subscription-filter --log-group-name /aws/lambda/lambda-traces-demo \
  --filter-name quickwit-forwarder \
  --filter-pattern "" \
  --destination-arn arn:aws:lambda:<region>:123456789012:function:lambda-logs-forwarder
```

Replace `123456789012` with your AWS account ID.

### Invoke the function and check the logs

Invoke the traced function again so it writes a fresh log line, then search the `lambda-logs` index:

```bash
aws lambda invoke --function-name lambda-traces-demo --cli-binary-format raw-in-base64-out --payload '{}' out.json
curl "$QUICKWIT_HOST/api/v1/lambda-logs/search?query=log_group%3A%2Faws%2Flambda%2Flambda-traces-demo"
```

You should see the `httpbin status: 200` line from the function's `print` call, with its log group, log stream, and timestamp. In the Quickwit UI, the same search is:

```
log_group:/aws/lambda/lambda-traces-demo
```

## Clean up

Delete the subscription filter and both functions, then drop the index:

```bash
aws logs delete-subscription-filter --log-group-name /aws/lambda/lambda-traces-demo --filter-name quickwit-forwarder
aws lambda delete-function --function-name lambda-traces-demo
aws lambda delete-function --function-name lambda-logs-forwarder
curl -XDELETE "$QUICKWIT_HOST/api/v1/indexes/lambda-logs"
```

## Next tutorials

- [Send traces using an OTEL collector](../../distributed-tracing/send-traces/using-otel-collector.md)
- [Traces with Jaeger](./tutorial-jaeger.md)
- [Logs and Traces with Grafana](./trace-analytics-with-grafana.md)

