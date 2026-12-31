# Automated Spam Caller Mitigation

An AWS serverless solution that detects repeated spam call attempts, applies temporary blocking, and automatically permanently blocks repeat offenders.

The solution also processes Call Trace Records (CTRs) through Amazon Kinesis Data Streams and AWS Lambda to generate call-duration analytics. A Supervisor Workspace Dashboard provides centralized visibility into blocked callers and call analytics, allowing supervisors to review and manage permanent blocking decisions.

## Problem Statement

Repeated calls from the same phone number can cause unnecessary system activity, increase agent workload, and affect contact centre efficiency.

Additionally, raw call records require processing to extract useful metrics such as call duration and disconnect reasons.

This solution addresses these challenges through three capabilities:

1. **Spam Detection:** Identifies repeated callers using a rolling 10-minute frequency window and applies temporary or permanent blocking.
2. **Call Analytics:** Processes CTR records through Kinesis and Lambda to calculate call durations and capture disconnect information.
3. **Supervisor Workspace:** Provides a centralized dashboard to monitor blocked callers, review call analytics, and manage permanent blocking decisions.

## Architecture

```mermaid
flowchart LR

    %% PHASE 1 - SPAM CALLER DETECTION
    subgraph P1["Phase 1 - Spam Caller Detection"]
        direction TB

        A["Incoming Caller Request"]
        B["SpamCallDetection Lambda"]

        C[("CallAttempts")]
        D[("TemporaryBlocks<br/>1-hour expiry<br/>Cumulative block counter")]
        E[("BlockedCallers<br/>Permanent blocks")]

        F{"Blocking Decision"}
        G["ALLOW"]
        H["BLOCK"]

        A --> B
        B <--> C
        B <--> D
        B <--> E
        B --> F

        F -->|Allowed| G
        F -->|Blocked| H
    end

    %% PHASE 2 - CALL ANALYTICS
    subgraph P2["Phase 2 - Call Analytics"]
        direction TB

        I["CTR Records"]
        J["Kinesis Data Streams"]
        K["CTRDurationAnalyzer Lambda"]
        L[("CallAnalytics")]

        I --> J
        J --> K
        K --> L
    end

    %% PHASE 3 - SUPERVISOR WORKSPACE
    subgraph P3["Phase 3 - Supervisor Workspace"]
        direction TB

        M["Supervisor Dashboard"]

        N["Blocked Caller Details"]
        O["Call Duration Analytics"]

        P{"Supervisor Action"}
        Q["Keep Blocked"]
        R["Unblock Caller"]

        M --> N
        M --> O
        N --> P
        P --> Q
        P --> R
    end

    %% DATA FLOW TO SUPERVISOR DASHBOARD
    D --> N
    E --> N
    L --> O

    %% SUPERVISOR ACTIONS
    Q --> E
    R --> E
    R --> D
```


### Architecture Overview

- **Phase 1:** Evaluates incoming caller requests, tracks call frequency, and manages temporary and permanent blocking.
- **Phase 2:** Processes CTR records through Kinesis and Lambda to generate call-duration analytics.
- **Phase 3:** Consolidates blocking information and call analytics into a supervisor-facing dashboard.

The three phases use DynamoDB as their shared data layer.

---

# Phase 1: Spam Caller Detection and Mitigation

## Detection Strategy

The system maintains caller attempt history in DynamoDB and evaluates incoming calls using a rolling 10-minute window.

| Configuration | Value |
|---|---|
| Maximum allowed attempts | 3 |
| Evaluation window | 10 minutes |
| Blocking threshold | 4th attempt |
| Temporary block duration | 1 hour |
| Permanent block threshold | 3 temporary-block events |
| Counter reset | Supervisor-initiated unblock |

### Call Frequency Detection

| Call Attempt | Decision |
|---|---|
| 1st attempt | ALLOW |
| 2nd attempt | ALLOW |
| 3rd attempt | ALLOW |
| 4th attempt | BLOCK |
| Subsequent attempts during active block | BLOCK |

## Temporary and Permanent Blocking Logic

1. The first three attempts within 10 minutes are allowed.
2. The fourth attempt triggers a temporary block.
3. The caller is blocked for one hour.
4. Each newly triggered temporary block increments `temporaryBlockCount` in the `TemporaryBlocks` table.
5. After one hour, the caller can attempt again and undergo frequency evaluation.
6. When the counter reaches three, the caller is added to `BlockedCallers`.
7. Permanently blocked callers remain blocked until a supervisor manually unblocks them.

### Blocking Example

| Temporary-block event | Counter | Action |
|---|---:|---|
| First occurrence | 1 | Temporary block – 1 hour |
| Second occurrence | 2 | Temporary block – 1 hour |
| Third occurrence | 3 | Permanent block |

**Important:** The counter accumulates across days. It does not reset automatically after one hour or at midnight. It resets only when a supervisor explicitly unblocks the caller.

## DynamoDB Data Model

The solution uses four DynamoDB tables.

### 1. CallAttempts

Stores individual caller attempt records.

| Attribute | Type | Purpose |
|---|---|---|
| `callerNumber` | String (PK) | Identifies the caller |
| `callTimestamp` | String (SK) | Records attempt timestamp |
| `contactId` | String | Identifies the contact |
| `decision` | String | ALLOW or BLOCK |

The caller number is the partition key, while the timestamp is the sort key, enabling time-based queries.

### 2. TemporaryBlocks

Maintains temporary blocking information and the cumulative temporary-block counter.

| Attribute | Type | Purpose |
|---|---|---|
| `callerNumber` | String (PK) | Identifies the caller |
| `expiresAt` | Number | Temporary block expiry timestamp |
| `temporaryBlockCount` | Number | Cumulative temporary-block count |
| `reason` | String | Blocking reason |

**Configuration:**

- Temporary block duration: 3,600 seconds (1 hour).
- `expiresAt` is checked by Lambda to determine whether a block is active.
- DynamoDB TTL is disabled for this table.
- Expired records are retained so the counter is preserved for future blocking events.

### 3. BlockedCallers

Maintains permanently blocked caller information.

| Attribute | Type | Purpose |
|---|---|---|
| `callerNumber` | String (PK) | Identifies the caller |
| `reason` | String | Reason for permanent blocking |
| `blockedAt` | String | Permanent block timestamp |
| `temporaryBlockCount` | Number | Count that triggered permanent blocking |

Permanent block records remain until a supervisor manually unblocks the caller.

### 4. CallAnalytics

Stores processed CTR analytics.

| Attribute | Type | Purpose |
|---|---|---|
| `contactId` | String (PK) | Unique contact identifier |
| `totalDurationSeconds` | Number | Total call duration |
| `connectedDurationSeconds` | Number | Connected duration |
| `disconnectReason` | String | Call disconnect reason |

---

## Lambda Function: `SpamCallDetection`

The Lambda function performs the following operations:

1. Checks whether the caller is permanently blocked.
2. Checks whether an active temporary block exists.
3. Queries previous ALLOW attempts within the last 10 minutes.
4. Evaluates caller frequency.
5. If the threshold is exceeded, increments `temporaryBlockCount`.
6. Creates or updates the one-hour temporary block.
7. Permanently blocks the caller when the counter reaches three.
8. Records the current attempt and returns the decision.

### Lambda Implementation

```python
import json
import boto3
import time
from datetime import datetime, timezone, timedelta
from boto3.dynamodb.conditions import Key
from botocore.exceptions import ClientError

dynamodb = boto3.resource("dynamodb")

attempts_table = dynamodb.Table("CallAttempts")
temporary_table = dynamodb.Table("TemporaryBlocks")
blocked_table = dynamodb.Table("BlockedCallers")


def count_previous_allowed_calls(
    caller_number,
    start_time,
    end_time
):

    count = 0
    last_key = None

    while True:

        params = {
            "KeyConditionExpression": (
                Key("callerNumber").eq(caller_number)
                & Key("callTimestamp").between(
                    start_time,
                    end_time
                )
            ),
            "ScanIndexForward": False
        }

        if last_key:
            params["ExclusiveStartKey"] = last_key

        response = attempts_table.query(**params)

        count += sum(
            1 for item in response["Items"]
            if item.get("decision") == "ALLOW"
        )

        last_key = response.get("LastEvaluatedKey")

        if not last_key:
            break

    return count


def lambda_handler(event, context):

    caller_number = event["callerNumber"]
    contact_id = event["contactId"]

    now = datetime.now(timezone.utc)
    timestamp = now.isoformat()
    current_epoch = int(time.time())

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

        if (
            temp_item
            and int(temp_item["expiresAt"]) > current_epoch
        ):

            decision = "BLOCK"
            reason = "TEMPORARILY_BLOCKED"

        else:

            # 3. Check previous ALLOW attempts.
            ten_minutes_ago = (
                now - timedelta(minutes=10)
            ).isoformat()

            previous_calls = count_previous_allowed_calls(
                caller_number,
                ten_minutes_ago,
                timestamp
            )

            if previous_calls >= 3:

                decision = "BLOCK"
                reason = "FREQUENCY_THRESHOLD"

                # 4. Create/update temporary block
                # and increment cumulative counter.
                try:

                    response = temporary_table.update_item(
                        Key={
                            "callerNumber": caller_number
                        },
                        UpdateExpression=(
                            "SET expiresAt = :expiry, "
                            "#reason = :reason "
                            "ADD temporaryBlockCount :one"
                        ),
                        ConditionExpression=(
                            "attribute_not_exists(expiresAt) "
                            "OR expiresAt <= :now"
                        ),
                        ExpressionAttributeNames={
                            "#reason": "reason"
                        },
                        ExpressionAttributeValues={
                            ":expiry": current_epoch + 3600,
                            ":now": current_epoch,
                            ":reason": (
                                "Repeated calls within 10 minutes"
                            ),
                            ":one": 1
                        },
                        ReturnValues="UPDATED_NEW"
                    )

                    block_count = int(
                        response["Attributes"][
                            "temporaryBlockCount"
                        ]
                    )

                    # 5. Permanently block after third event.
                    if block_count >= 3:

                        try:

                            blocked_table.put_item(
                                Item={
                                    "callerNumber": caller_number,
                                    "reason": (
                                        "Three temporary blocks"
                                    ),
                                    "blockedAt": timestamp,
                                    "temporaryBlockCount": block_count
                                },
                                ConditionExpression=(
                                    "attribute_not_exists(callerNumber)"
                                )
                            )

                        except ClientError as error:

                            if error.response["Error"]["Code"] != (
                                "ConditionalCheckFailedException"
                            ):
                                raise

                        reason = "PERMANENTLY_BLOCKED"

                except ClientError as error:

                    if error.response["Error"]["Code"] == (
                        "ConditionalCheckFailedException"
                    ):

                        # Another request created an active block.
                        reason = "TEMPORARILY_BLOCKED"

                    else:
                        raise

    # 6. Record the current attempt.
    attempts_table.put_item(
        Item={
            "callerNumber": caller_number,
            "callTimestamp": timestamp,
            "contactId": contact_id,
            "decision": decision
        }
    )

    print("Caller:", caller_number)
    print("Decision:", decision)
    print("Reason:", reason)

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

### Implementation Notes

- Only previous ALLOW attempts are counted toward the frequency threshold.
- Attempts during an active temporary block do not increment the temporary-block counter.
- The conditional DynamoDB update prevents concurrent requests from creating multiple temporary-block events while the same block is active.
- The third temporary-block event creates a permanent block.
- The code assumes sequential processing of caller events for accurate frequency decisions.

---

# Phase 2: Call Analytics Processing

## Solution

Implemented an event-driven analytics pipeline using Amazon Kinesis Data Streams, AWS Lambda, and DynamoDB.

The pipeline consumes CTR records, extracts relevant timestamps, calculates call durations, and stores the processed analytics.

## AWS Components

| Service | Responsibility |
|---|---|
| Amazon Kinesis Data Streams | Ingests CTR records |
| AWS Lambda | Processes incoming records |
| Amazon DynamoDB | Stores call analytics |
| Python / Boto3 | Generates and publishes test records |

### 1. Kinesis Data Stream

**Stream:** `CallAnalyticsStream`

| Configuration | Value |
|---|---|
| Capacity mode | On-demand |
| Retention period | 1 day |
| Partition key | Contact ID |
| Payload format | JSON |

### 2. CTR Data Ingestion

A Python producer script, `send_kinesis_test.py`, publishes simulated CTR records using the Kinesis `PutRecords` API.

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

The producer publishes multiple records in a single request, using Contact ID as the partition key.

### 3. Lambda-Based Processing

**Lambda function:** `CTRDurationAnalyzer`

An event source mapping connects the Lambda function to the Kinesis stream.

Processing steps:

1. Reads Kinesis records.
2. Decodes Base64-encoded payloads.
3. Parses CTR JSON.
4. Extracts contact ID and timestamps.
5. Calculates total call duration.
6. Calculates connected duration.
7. Extracts disconnect reason.
8. Stores processed analytics in DynamoDB.

### Lambda Function: `CTRDurationAnalyzer`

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

        if end_time < start_time:
            raise ValueError("Invalid CTR timestamps")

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

            if connected_time < start_time or connected_time > end_time:
                raise ValueError("Invalid connected timestamp")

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

Calculated results:

| Metric | Value |
|---|---:|
| Total duration | 195 seconds |
| Connected duration | 180 seconds |
| Disconnect reason | CUSTOMER_DISCONNECT |

### 5. DynamoDB Analytics Storage

**Table:** `CallAnalytics`

**Partition key:** `contactId` (String)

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

## Solution

Implemented a centralized Supervisor Workspace Dashboard that consolidates permanent blocking information and call-duration analytics.

The dashboard allows supervisors to review caller activity and manage permanent blocking decisions.

### Dashboard Capabilities

#### 1. Permanently Blocked Callers

Displays:

- Caller phone number.
- Permanent block reason.
- Blocked timestamp.
- Number of temporary blocks that triggered permanent blocking.

#### 2. Call Duration Analytics

Displays processed analytics from the `CallAnalytics` table:

- Contact ID.
- Total call duration.
- Connected duration.
- Disconnect reason.
- Associated caller information, where available.

#### 3. Permanent Block Management

Supervisors can:

- Review permanently blocked callers.
- Keep callers permanently blocked.
- Unblock callers when appropriate.

### Supervisor Unblock Workflow

When a supervisor manually unblocks a caller:

1. Remove the caller's record from `BlockedCallers`.
2. Reset `temporaryBlockCount` in `TemporaryBlocks` to zero.
3. Set `expiresAt` to an expired value so the caller is not still temporarily blocked.
4. Allow subsequent calls to undergo normal frequency evaluation.

Historical call-attempt records and call analytics remain available.

The unblock operation should be performed through an authorized backend operation with appropriate error handling and audit logging.

### Supervisor Workspace Data Sources

| Dashboard Information | DynamoDB Table |
|---|---|
| Permanent block details | `BlockedCallers` |
| Temporary block count | `TemporaryBlocks` |
| Caller attempt history | `CallAttempts` |
| Call duration analytics | `CallAnalytics` |

**Outcome:** Supervisors can monitor caller activity, review call analytics, and manage permanent restrictions through a single workspace.

---

# Testing and Validation

## Phase 1 – Spam Detection

Validated caller-frequency detection using simulated caller requests.

Test scenarios:

- Normal attempts within the allowed threshold.
- Fourth attempt triggering temporary blocking.
- One-hour temporary block expiry.
- Repeated attempts during active temporary blocking.
- Counter increment across separate temporary-block events.
- Automatic permanent blocking after the third event.
- Permanent block verification.
- Supervisor unblock and counter reset.

## Phase 2 – Call Analytics

Published simulated CTR records to Amazon Kinesis and verified Lambda processing and DynamoDB storage.

### DynamoDB Results

| Contact ID | Total Duration | Connected Duration | Disconnect Reason |
|---|---:|---:|---|
| CONTACT-1001 | 125 sec | 120 sec | CUSTOMER_DISCONNECT |
| CONTACT-2001 | 125 sec | 120 sec | CUSTOMER_DISCONNECT |
| CONTACT-3001 | 125 sec | 120 sec | CUSTOMER_DISCONNECT |
| CONTACT-4001 | 195 sec | 180 sec | CUSTOMER_DISCONNECT |
| CONTACT-5001 | 125 sec | 120 sec | CUSTOMER_DISCONNECT |

### Verification

- Successfully published five simulated CTR records.
- Verified Kinesis record consumption by Lambda.
- Confirmed duration calculations.
- Verified DynamoDB storage.
- Confirmed disconnect reasons for all five contacts.

**Result:** All five test records were successfully processed and verified in DynamoDB.

The producer script submits two records per execution. The five-record table represents combined test results.

## Phase 3 – Supervisor Workspace

Validated:

- Permanently blocked caller visibility.
- Temporary-block count visibility.
- Call-duration analytics visibility.
- Permanent block management.
- Keep-blocked functionality.
- Supervisor-initiated unblocking.
- Counter reset following unblocking.

---

# Important Technical Observations

- Kinesis retains records independently of Lambda processing. Reading a record does not delete it from the stream.
- DynamoDB `PutItem` replaces an existing item with the same primary key unless conditional writes are used.
- DynamoDB TTL deletion is asynchronous. The application must check `expiresAt` before deciding whether a temporary block is active.
- TTL is disabled on `TemporaryBlocks` to preserve the cumulative temporary-block counter.
- Kinesis and Lambda processing must account for duplicate events and retries to prevent duplicate analytics or blocking operations.

---

# Technology Stack

| Category | Technologies |
|---|---|
| Language | Python |
| Compute | AWS Lambda |
| Streaming | Amazon Kinesis Data Streams |
| Database | Amazon DynamoDB |
| AWS SDK | Boto3 |
| Event Processing | Kinesis Lambda Event Source Mapping |
| Data Format | JSON |
| Workspace | Supervisor Workspace Dashboard |
| Architecture | Serverless, event-driven processing |

---

# Implementation Scope

The solution consists of three integrated capabilities:

1. Caller-frequency detection with one-hour temporary blocking and automatic permanent blocking after three temporary-block events.
2. CTR-based call analytics using Kinesis Data Streams, Lambda, and DynamoDB.
3. A Supervisor Workspace Dashboard for monitoring blocked callers, reviewing call analytics, and managing permanent restrictions.

The implementation uses simulated caller requests and Python-generated CTR records for validation.

Native Amazon Connect Contact Flow integration and live CTR streaming are separate integration enhancements.

---

# AWS Resource Cleanup

After testing:

- Disable the Kinesis Lambda event source mapping when analytics processing is no longer required.
- Delete the Kinesis Data Stream to avoid ongoing stream charges.
- Review retained Lambda functions and DynamoDB tables for applicable charges.
- Review other AWS resources independently.
