# Automated Spam Caller Mitigation

An AWS serverless solution designed to detect and mitigate repeated spam call attempts through caller-frequency analysis, temporary blocking, and automatic permanent blocking.

The solution also processes Call Trace Records (CTRs) using Amazon Kinesis Data Streams and AWS Lambda to generate call-duration analytics and persist the results in DynamoDB.

A Supervisor Workspace Dashboard provides visibility into permanently blocked callers and call analytics, allowing supervisors to review caller activity and manage permanent blocking decisions.

## Problem Statement

Repeated calls from the same phone number can lead to call abuse, unnecessary system activity, increased agent workload, and inefficient contact centre operations.

Traditional call handling systems may process repeated attempts without considering recent caller frequency or historical blocking behaviour.

Additionally, without structured call analytics, understanding call duration and disconnect patterns can require manual investigation.

This project addresses these problems through three integrated capabilities:

1. **Spam Caller Detection and Mitigation:** Identifies callers exceeding a defined call-frequency threshold and applies temporary blocking.
2. **Call Analytics Processing:** Processes CTR records through Kinesis and Lambda to calculate call durations and capture disconnect information.
3. **Supervisor Monitoring and Block Management:** Provides a centralized workspace dashboard to review permanently blocked callers, monitor call analytics, and manage caller restrictions.

## Architecture

```mermaid
flowchart TB

    subgraph P1["Phase 1 - Spam Caller Detection and Mitigation"]
        A["Incoming Caller Request"]
        B["SpamCallDetection Lambda"]

        C[("DynamoDB<br/>CallAttempts")]
        D[("DynamoDB<br/>TemporaryBlocks<br/>TTL: 1 Hour")]
        E[("DynamoDB<br/>CallerBlockStats<br/>Daily Block Counter")]
        F[("DynamoDB<br/>BlockedCallers")]

        G["ALLOW / BLOCK Decision"]

        A --> B
        B <--> C
        B <--> D
        B <--> E
        B --> F
        B --> G
    end

    subgraph P2["Phase 2 - Call Analytics"]
        H["CTR Records"]
        I["Amazon Kinesis Data Streams"]
        J["CTRDurationAnalyzer Lambda"]
        K[("DynamoDB<br/>CallAnalytics")]

        H --> I
        I --> J
        J --> K
    end

    subgraph P3["Phase 3 - Supervisor Workspace"]
        L["Supervisor Workspace Dashboard"]
        M["Permanently Blocked Caller View"]
        N["Call Duration Analytics View"]
        O["Caller Block Management"]
        P["Unblock / Keep Blocked"]

        L --> M
        L --> N
        L --> O
        O --> P
    end

    F --> M
    E --> M
    C --> M
    K --> N

    P --> F
```

**Architecture overview:**

- Phase 1 evaluates caller frequency, manages temporary restrictions, and automatically creates permanent blocks.
- Phase 2 independently processes CTR records and generates call analytics.
- Phase 3 consolidates blocking information and call analytics into a supervisor-facing workspace.

The supervisor dashboard provides visibility into the data produced by the first two phases and supports permanent block management.

---

# Phase 1: Spam Caller Detection and Mitigation

## Problem

Repeated call attempts from the same caller within a short period can contribute to unnecessary traffic and consume contact centre resources.

## Solution

Implemented a caller-frequency detection mechanism using AWS Lambda and DynamoDB.

The system maintains caller attempt history and evaluates the number of attempts within a rolling 10-minute window.

### Detection Strategy

| Configuration | Value |
|---|---|
| Maximum allowed attempts | 3 |
| Evaluation window | 10 minutes |
| Blocking threshold | 4th attempt |
| Temporary block duration | 1 hour |
| Daily temporary-block limit | 3 |
| Permanent block trigger | 3 temporary blocks in one UTC calendar day |

### Call Frequency Detection – Test Results

| Call Attempt | Decision |
|---|---|
| 1st attempt | ALLOW |
| 2nd attempt | ALLOW |
| 3rd attempt | ALLOW |
| 4th attempt | BLOCK |
| Subsequent attempts during active block | BLOCK |

### Blocking Logic

1. The first three call attempts within 10 minutes are allowed.
2. Starting from the fourth attempt, the caller is temporarily blocked.
3. A temporary block is created for one hour.
4. Each newly triggered temporary block increments the caller's daily temporary-block count.
5. If the caller reaches three temporary-block events within the same day, the caller is permanently blocked.
6. Attempts from permanently blocked callers are always rejected.
7. Supervisors can review permanent blocks and manually unblock callers through the workspace dashboard.

**Example:**

| Temporary-block event | Daily count | Result |
|---|---:|---|
| First temporary block | 1 | BLOCK for 1 hour |
| Second temporary block | 2 | BLOCK for 1 hour |
| Third temporary block | 3 | PERMANENT BLOCK |

The daily counter is maintained independently of the temporary-block expiry record.

### Block Reasons

| Condition | Decision | Reason |
|---|---|---|
| Caller is within the allowed threshold | ALLOW | NORMAL_CALL |
| Caller exists in the permanent block list | BLOCK | PERMANENTLY_BLOCKED |
| Caller has an active temporary block | BLOCK | TEMPORARILY_BLOCKED |
| Caller exceeds the 10-minute frequency threshold | BLOCK | FREQUENCY_THRESHOLD |

## DynamoDB Data Model

### 1. CallAttempts

Stores individual caller attempt records.

| Attribute | Type | Purpose |
|---|---|---|
| callerNumber | String (PK) | Identifies the caller |
| callTimestamp | String (SK) | Records attempt timestamp |
| contactId | String | Identifies the contact |
| decision | String | ALLOW or BLOCK |

The caller number is the partition key, while the timestamp is the sort key to support time-based queries.

### 2. TemporaryBlocks

Maintains active temporary caller restrictions.

| Attribute | Type | Purpose |
|---|---|---|
| callerNumber | String (PK) | Identifies the caller |
| expiresAt | Number | Unix timestamp of block expiry |
| reason | String | Reason for temporary blocking |

DynamoDB TTL is configured using `expiresAt`.

The expiry duration is 3,600 seconds (1 hour).

The Lambda function also checks the expiry timestamp before treating a caller as temporarily blocked, because DynamoDB TTL deletion is asynchronous.

### 3. CallerBlockStats

Maintains the number of temporary blocks triggered for each caller per day.

| Attribute | Type | Purpose |
|---|---|---|
| callerNumber | String (PK) | Identifies the caller |
| blockDate | String (SK) | UTC calendar date |
| temporaryBlockCount | Number | Daily temporary-block count |

This table is persistent and does not use the temporary-block TTL.

The counter is updated atomically whenever a new frequency-threshold event creates a temporary block.

When the counter reaches three, the caller is added to `BlockedCallers`.

### 4. BlockedCallers

Maintains permanently blocked caller information.

| Attribute | Type | Purpose |
|---|---|---|
| callerNumber | String (PK) | Identifies the permanently blocked caller |
| reason | String | Reason for permanent blocking |
| blockedAt | String | Permanent block timestamp |
| dailyBlockCount | Number | Temporary blocks that triggered permanent blocking |

Permanent block records remain until a supervisor manually unblocks the caller.

## Processing Flow

1. Receive caller details.
2. Check the permanent block list.
3. Check whether an active temporary block exists.
4. Query previous attempts within the rolling 10-minute window.
5. Evaluate caller frequency.
6. If the threshold is exceeded, increment the daily temporary-block counter.
7. If the daily counter reaches three, create a permanent block.
8. Otherwise, create a temporary block with a one-hour expiry.
9. Return an ALLOW or BLOCK decision.
10. Record the current attempt in DynamoDB.

## Lambda Function: `SpamCallDetection`

The Lambda function checks permanent and temporary blocks before evaluating recent caller frequency.

When three previous attempts are found within the rolling 10-minute window, the current attempt triggers a temporary-block event.

The daily counter is incremented atomically. On the third temporary-block event, the caller is permanently blocked.

```python
import json
import boto3
import time
from datetime import datetime, timezone, timedelta
from boto3.dynamodb.conditions import Key

dynamodb = boto3.resource("dynamodb")

attempts_table = dynamodb.Table("CallAttempts")
blocked_table = dynamodb.Table("BlockedCallers")
temporary_table = dynamodb.Table("TemporaryBlocks")
stats_table = dynamodb.Table("CallerBlockStats")


def lambda_handler(event, context):

    caller_number = event["callerNumber"]
    contact_id = event["contactId"]

    now = datetime.now(timezone.utc)
    call_timestamp = now.isoformat()
    current_epoch = int(time.time())
    block_date = now.strftime("%Y-%m-%d")

    decision = "ALLOW"
    reason = "NORMAL_CALL"

    # 1. Check permanent block list.
    blocked_response = blocked_table.get_item(
        Key={"callerNumber": caller_number}
    )

    if "Item" in blocked_response:
        decision = "BLOCK"
        reason = "PERMANENTLY_BLOCKED"

    else:

        # 2. Check active temporary block.
        temp_response = temporary_table.get_item(
            Key={"callerNumber": caller_number}
        )

        temp_item = temp_response.get("Item")

        if temp_item and int(temp_item["expiresAt"]) > current_epoch:

            decision = "BLOCK"
            reason = "TEMPORARILY_BLOCKED"

        else:

            # 3. Check previous attempts within 10 minutes.
            ten_minutes_ago = (
                now - timedelta(minutes=10)
            ).isoformat()

            response = attempts_table.query(
                KeyConditionExpression=(
                    Key("callerNumber").eq(caller_number)
                    & Key("callTimestamp").between(
                        ten_minutes_ago,
                        call_timestamp
                    )
                ),
                Limit=3,
                ScanIndexForward=False
            )

            previous_calls = response["Count"]

            if previous_calls >= 3:

                decision = "BLOCK"
                reason = "FREQUENCY_THRESHOLD"

                # 4. Atomically increment daily block count.
                stats_response = stats_table.update_item(
                    Key={
                        "callerNumber": caller_number,
                        "blockDate": block_date
                    },
                    UpdateExpression=(
                        "ADD temporaryBlockCount :one"
                    ),
                    ExpressionAttributeValues={
                        ":one": 1
                    },
                    ReturnValues="UPDATED_NEW"
                )

                daily_count = int(
                    stats_response["Attributes"][
                        "temporaryBlockCount"
                    ]
                )

                if daily_count >= 3:

                    # 5. Permanently block caller.
                    blocked_table.put_item(
                        Item={
                            "callerNumber": caller_number,
                            "reason": (
                                "Three temporary blocks "
                                "within one day"
                            ),
                            "blockedAt": call_timestamp,
                            "dailyBlockCount": daily_count
                        }
                    )

                    reason = "PERMANENTLY_BLOCKED"

                else:

                    # 6. Create a one-hour temporary block.
                    expires_at = current_epoch + 3600

                    temporary_table.put_item(
                        Item={
                            "callerNumber": caller_number,
                            "expiresAt": expires_at,
                            "reason": "Repeated calls within 10 minutes"
                        }
                    )

    # 7. Record the current attempt.
    attempts_table.put_item(
        Item={
            "callerNumber": caller_number,
            "callTimestamp": call_timestamp,
            "contactId": contact_id,
            "decision": decision
        }
    )

    print(f"Caller: {caller_number}")
    print(f"Decision: {decision}")
    print(f"Reason: {reason}")

    return {
        "statusCode": 200,
        "body": json.dumps({
            "callerNumber": caller_number,
            "contactId": contact_id,
            "decision": decision,
            "reason": reason
        })
    }
```

**Implementation note:** This is the updated single-invocation logic. For production concurrency safety, the permanent-block transition should also use a conditional write or transaction so simultaneous threshold events cannot create conflicting decisions. The three-event counter must be incremented only once per new temporary-block event.

---

# Phase 2: Call Analytics Processing

## Problem

Call Trace Records contain useful information about contact lifecycle events, but raw records need to be processed to extract meaningful call metrics.

## Solution

Implemented an event-driven analytics pipeline using Amazon Kinesis Data Streams, AWS Lambda, and DynamoDB.

The pipeline consumes CTR records, extracts relevant timestamps, calculates call-duration metrics, and persists the processed information.

### AWS Components

| Service | Responsibility |
|---|---|
| Amazon Kinesis Data Streams | Ingests and retains CTR records |
| AWS Lambda | Consumes and processes incoming records |
| Amazon DynamoDB | Stores processed call analytics |
| Python / Boto3 | Generates and publishes test records |

### 1. Kinesis Data Stream

**Stream:** `CallAnalyticsStream`

| Configuration | Value |
|---|---|
| Capacity mode | On-demand |
| Retention period | 1 day |
| Partition key | Contact ID |
| Payload format | JSON |

The Contact ID is used as the partition key to distribute records across Kinesis shards.

### 2. CTR Data Ingestion

A Python producer script, `send_kinesis_test.py`, publishes simulated CTR records to Kinesis through the `PutRecords` API.

Example payload:

```json
{
  "ContactId": "CONTACT-4001",
  "InitiationTimestamp": "2026-12-31T11:00:00Z",
  "ConnectedToSystemTimestamp": "2026-12-31T11:00:15Z",
  "DisconnectTimestamp": "2026-12-31T11:03:15Z",
  "DisconnectReason": "CUSTOMER_DISCONNECT"
}
```

#### Producer Script: `send_kinesis_test.py`

The script creates two simulated CTR records and publishes them in one `PutRecords` request.

It uses the Contact ID as the Kinesis partition key and prints the publishing result for each record.

```python
import boto3
import json

kinesis = boto3.client(
    "kinesis",
    region_name="ap-southeast-2"
)

records = [
    {
        "ContactId": "CONTACT-3001",
        "InitiationTimestamp": "2026-12-31T10:00:00Z",
        "ConnectedToSystemTimestamp": "2026-12-31T10:00:05Z",
        "DisconnectTimestamp": "2026-12-31T10:02:05Z",
        "DisconnectReason": "CUSTOMER_DISCONNECT"
    },
    {
        "ContactId": "CONTACT-4001",
        "InitiationTimestamp": "2026-12-31T11:00:00Z",
        "ConnectedToSystemTimestamp": "2026-12-31T11:00:15Z",
        "DisconnectTimestamp": "2026-12-31T11:03:15Z",
        "DisconnectReason": "CUSTOMER_DISCONNECT"
    }
]

response = kinesis.put_records(
    StreamName="CallAnalyticsStream",
    Records=[
        {
            "Data": json.dumps(record),
            "PartitionKey": record["ContactId"]
        }
        for record in records
    ]
)

print("Records submitted:", len(records))
print("Records failed:", response["FailedRecordCount"])

for index, result in enumerate(response["Records"]):
    print(
        records[index]["ContactId"],
        "->",
        result.get("SequenceNumber", result.get("ErrorCode"))
    )

print("\nKinesis publishing test completed.")
```

### 3. Lambda-Based Processing

**Lambda function:** `CTRDurationAnalyzer`

An event source mapping connects the Lambda function to the Kinesis stream.

The Lambda function performs the following operations:

1. Reads records delivered from Kinesis.
2. Decodes Base64-encoded record payloads.
3. Parses the CTR JSON data.
4. Extracts the contact ID and relevant timestamps.
5. Calculates total call duration.
6. Calculates connected duration.
7. Extracts the disconnect reason.
8. Writes the processed analytics to DynamoDB.

#### Lambda Function: `CTRDurationAnalyzer`

```python
import boto3
import json
import base64
from datetime import datetime

dynamodb = boto3.resource("dynamodb")
table = dynamodb.Table("CallAnalytics")


def lambda_handler(event, context):

    processed_count = 0

    for record in event["Records"]:

        encoded_data = record["kinesis"]["data"]
        decoded_data = base64.b64decode(encoded_data)

        ctr = json.loads(decoded_data)

        start_time = datetime.fromisoformat(
            ctr["InitiationTimestamp"].replace("Z", "+00:00")
        )

        end_time = datetime.fromisoformat(
            ctr["DisconnectTimestamp"].replace("Z", "+00:00")
        )

        total_duration = (
            end_time - start_time
        ).total_seconds()

        connected_timestamp = ctr.get(
            "ConnectedToSystemTimestamp"
        )

        if connected_timestamp:

            connected_time = datetime.fromisoformat(
                connected_timestamp.replace("Z", "+00:00")
            )

            connected_duration = (
                end_time - connected_time
            ).total_seconds()

        else:
            connected_duration = 0

        table.put_item(
            Item={
                "contactId": ctr["ContactId"],
                "totalDurationSeconds": int(total_duration),
                "connectedDurationSeconds": int(
                    connected_duration
                ),
                "disconnectReason": ctr.get(
                    "DisconnectReason",
                    "UNKNOWN"
                )
            }
        )

        processed_count += 1

    return {
        "message": "Call analytics processed successfully",
        "recordsProcessed": processed_count
    }
```

### 4. Analytics Calculation

**Total Call Duration**

`DisconnectTimestamp - InitiationTimestamp`

**Connected Duration**

`DisconnectTimestamp - ConnectedToSystemTimestamp`

Example:

| Event | Timestamp |
|---|---|
| Call initiated | 11:00:00 |
| Connected to system | 11:00:15 |
| Call disconnected | 11:03:15 |

Calculated output:

| Metric | Value |
|---|---:|
| Total duration | 195 seconds |
| Connected duration | 180 seconds |
| Disconnect reason | CUSTOMER_DISCONNECT |

### 5. DynamoDB Analytics Storage

**Table:** `CallAnalytics`

**Partition key:** `contactId` (String)

| Attribute | Type | Description |
|---|---|---|
| contactId | String | Unique contact identifier |
| totalDurationSeconds | Number | Total call duration |
| connectedDurationSeconds | Number | Connected duration |
| disconnectReason | String | Call disconnect reason |

Example stored record:

```json
{
  "contactId": "CONTACT-4001",
  "totalDurationSeconds": 195,
  "connectedDurationSeconds": 180,
  "disconnectReason": "CUSTOMER_DISCONNECT"
}
```

---

# Phase 3: Supervisor Workspace Dashboard

## Problem

Although the spam detection and analytics workflows generate useful information, supervisors need a centralized view to monitor caller activity and make informed blocking decisions.

Without a consolidated dashboard, reviewing permanently blocked callers and understanding their associated call patterns can require separate database investigations.

## Solution

Implemented a Supervisor Workspace Dashboard that consolidates caller-blocking information and call-duration analytics.

The workspace provides supervisors with visibility into permanent blocking decisions and processed call records.

### Dashboard Capabilities

**1. Permanently Blocked Callers**

Displays information about callers automatically added to the permanent block list.

The view includes:

- Caller phone number.
- Permanent block reason.
- Blocked timestamp.
- Number of temporary blocks that triggered permanent blocking.
- Associated caller activity, where available.

**2. Call Duration Analytics**

Displays processed call analytics retrieved from the `CallAnalytics` DynamoDB table.

The view includes:

- Contact ID.
- Caller information, where associated with the contact.
- Total call duration.
- Connected duration.
- Disconnect reason.

**3. Permanent Block Management**

Supervisors can review permanent blocking decisions and take action.

Available actions:

- **Keep Blocked:** Retain the caller in the permanent block list.
- **Unblock Caller:** Remove the caller from the permanent block list.

When a supervisor unblocks a caller, the permanent block record is removed so that subsequent calls can undergo the normal spam detection process again.

The historical caller attempts and daily block statistics are retained separately.

### Supervisor Workspace Data Sources

| Dashboard View | DynamoDB Source |
|---|---|
| Permanently blocked callers | `BlockedCallers` |
| Daily temporary-block history | `CallerBlockStats` |
| Caller attempt history | `CallAttempts` |
| Call-duration analytics | `CallAnalytics` |

The dashboard consolidates these data sources to provide a unified operational view.

### Supervisor Workflow

1. Supervisor opens the workspace dashboard.
2. Reviews the permanently blocked caller list.
3. Selects a caller to inspect the blocking reason and history.
4. Reviews associated call analytics, where available.
5. Decides whether to retain or remove the permanent restriction.
6. The workspace updates the permanent block status accordingly.

**Outcome:** Supervisors can monitor suspicious caller activity, understand the reasons behind permanent blocking, and manage caller restrictions without directly investigating individual DynamoDB tables.

---

# Testing and Validation

## Phase 1 – Spam Caller Detection

Validated caller-frequency detection using simulated caller requests.

Test scenarios included:

- Normal call attempts within the allowed threshold.
- Repeated attempts exceeding the configured threshold.
- One-hour temporary blocking behaviour.
- Attempts during an active temporary block.
- Daily temporary-block counter updates.
- Automatic permanent blocking after three temporary-block events.
- Existing permanent block checks.

## Phase 2 – Call Analytics Testing

Published multiple simulated CTR records to Amazon Kinesis Data Streams and verified that the Lambda function processed the records and stored call analytics in DynamoDB.

### DynamoDB Results

| Contact ID | Total Duration | Connected Duration | Disconnect Reason |
|---|---:|---:|---|
| CONTACT-1001 | 125 sec | 120 sec | CUSTOMER_DISCONNECT |
| CONTACT-2001 | 125 sec | 120 sec | CUSTOMER_DISCONNECT |
| CONTACT-3001 | 125 sec | 120 sec | CUSTOMER_DISCONNECT |
| CONTACT-4001 | 195 sec | 180 sec | CUSTOMER_DISCONNECT |
| CONTACT-5001 | 125 sec | 120 sec | CUSTOMER_DISCONNECT |

### Verification

- Successfully published five simulated CTR records to Kinesis.
- Verified that Lambda decoded and processed the Kinesis records.
- Confirmed that total and connected call durations were calculated.
- Verified that processed analytics were stored in DynamoDB.
- Confirmed that disconnect reasons were recorded for all five contacts.

**Result:** All five test records were successfully processed and verified in DynamoDB.

The included `send_kinesis_test.py` script submits two sample records per execution. The five-record table represents combined test results, not a single execution.

## Phase 3 – Supervisor Workspace Testing

Validated the supervisor dashboard and its associated caller-management capabilities.

Test scenarios included:

- Viewing permanently blocked caller details.
- Reviewing temporary-block counts.
- Accessing processed call-duration analytics.
- Inspecting caller blocking reasons.
- Retaining existing permanent blocks.
- Unblocking a permanently blocked caller.
- Verifying that an unblocked caller can undergo normal frequency evaluation again.

---

# Failure and Recovery Validation

Additional tests were performed to understand record publishing, consumption, and storage behaviour.

- Verified successful Kinesis record submissions.
- Investigated records across different shards using the Data Viewer.
- Verified processed records in DynamoDB.
- Examined duplicate contact IDs.
- Observed Kinesis record retention after Lambda consumption.
- Investigated the relationship between Kinesis sequence numbers and record retrieval.

**Important observations:**

- Kinesis retains records independently of Lambda processing. Reading a record does not delete it from the stream.
- DynamoDB `PutItem` with an existing partition key replaces the existing item unless conditional writes or update operations are used.
- DynamoDB TTL deletion is asynchronous. Applications must check `expiresAt` to determine whether a temporary block is still active.
- Daily temporary-block statistics must be stored independently of temporary-block records to preserve the count after TTL expiry.

---

# Technology Stack

- **Language:** Python
- **Compute:** AWS Lambda
- **Streaming:** Amazon Kinesis Data Streams
- **Database:** Amazon DynamoDB
- **AWS SDK:** Boto3
- **Event Processing:** Kinesis Lambda Event Source Mapping
- **Data Format:** JSON
- **Workspace:** Supervisor Workspace Dashboard
- **Architecture:** Event-driven, serverless processing

---

# Integration Scope

The solution consists of three capabilities:

1. Spam caller detection with rolling-window frequency evaluation, one-hour temporary blocking, and automatic permanent blocking.
2. CTR-based call analytics processing using Kinesis Data Streams, Lambda, and DynamoDB.
3. A Supervisor Workspace Dashboard for reviewing permanent blocks, monitoring call analytics, and managing caller restrictions.

The implementation uses simulated caller requests and Python-generated CTR records for validation.

The supervisor workspace provides a consolidated operational view of the generated blocking and analytics data.

Native Amazon Connect Contact Flow integration and live CTR streaming can be considered additional integration enhancements.

---

# AWS Resource Cleanup

After completing implementation and testing:

- Disable the Kinesis Lambda event source mapping when the analytics pipeline is no longer required.
- Delete the Kinesis Data Stream to avoid ongoing stream charges.
- Review Lambda functions, DynamoDB tables, and other retained AWS resources for applicable charges.
- Review TTL configuration and retained data requirements before deleting any tables.

