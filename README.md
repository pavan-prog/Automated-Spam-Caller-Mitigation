# Automated Spam Caller Mitigation

An AWS serverless solution designed to detect and mitigate repeated spam
call attempts through caller-frequency analysis and temporary blocking.
It also processes call records using Kinesis and Lambda to generate
call-duration analytics and persist the results in DynamoDB.

## Problem Statement

Repeated calls from the same phone number can lead to call abuse,
unnecessary system activity, increased agent workload and inefficient
contact centre operations.

Traditional call handling systems may process repeated attempts without
considering the caller's recent call frequency.

Additionally, without structured call analytics, understanding call
duration and disconnect patterns can require manual investigation.

This project addresses these problems through two independent processing
phases:

1.  **Spam Caller Detection and Mitigation:** Identifies callers
    exceeding a defined call-frequency threshold and applies temporary
    blocking.
2.  **Call Analytics Processing:** Processes Call Trace Records (CTRs)
    to calculate call durations and capture disconnect information for
    monitoring and analysis.

## Architecture

``` mermaid
flowchart TB
    subgraph P1["Phase 1 - Spam Caller Mitigation"]
        A["Incoming Caller Request"]
        B["Spam Detection Lambda"]
        C[("DynamoDB<br/>CallAttempts")]
        D[("DynamoDB<br/>BlockedCallers<br/>(permanently blocked)")]
        E[("DynamoDB<br/>TemporaryBlocks")]
        F["ALLOW / BLOCK Decision"]

        A --> B
        B <--> C
        B --> D
        B --> E
        B --> F
    end

    subgraph P2["Phase 2 - Call Analytics"]
        G["CTR Records"]
        H["Kinesis Data Streams"]
        I["CTRDurationAnalyzer Lambda"]
        J[("DynamoDB<br/>CallAnalytics")]

        G --> H
        H --> I
        I --> J
    end
```

*Phase 1 and Phase 2 are separate workflows. Actual Amazon Connect
integration and native CTR streaming are planned enhancements; sample
records were used for development and validation.*

------------------------------------------------------------------------

## Phase 1: Spam Caller Detection and Mitigation

### Problem

Repeated call attempts from the same caller within a short period can
contribute to unnecessary traffic and consume contact centre resources.

### Solution

Implemented a caller-frequency detection mechanism using AWS Lambda and
DynamoDB.

The system maintains caller attempt history and evaluates the number of
attempts within a rolling 10-minute window.

### Detection Strategy

-   Maximum allowed attempts: 3.
-   Evaluation window: 10 minutes.
-   Fourth and subsequent attempts within the window are blocked.
-   Temporary blocking duration: 30 minutes.


## Call Frequency Detection – Test Results

The system monitors incoming call attempts within a rolling 10-minute window.

| Call Attempt | Decision |
|---|---|
| 1st attempt | ALLOW |
| 2nd attempt | ALLOW |
| 3rd attempt | ALLOW |
| 4th attempt | BLOCK |
| Subsequent attempts | BLOCK |

### Blocking Logic

- The first three call attempts within 10 minutes are allowed.
- Starting from the fourth attempt, the caller is blocked.
- A temporary block is created for 30 minutes.
- Further attempts during the active temporary block are blocked.
- After the temporary block expires, the caller can attempt to call again, subject to frequency checks.

### Block Reasons

| Condition | Decision | Reason |
|---|---|---|
| Caller is not blocked and is within the threshold | ALLOW | NORMAL_CALL |
| Caller exists in the permanent block list | BLOCK | PERMANENTLY_BLOCKED |
| Caller has an active temporary block | BLOCK | TEMPORARILY_BLOCKED |
| Caller exceeds the 10-minute frequency threshold | BLOCK | FREQUENCY_THRESHOLD |


### DynamoDB Data Model

**1. CallAttempts**

Stores individual caller attempt records.

  Attribute       Type          Purpose
  --------------- ------------- ------------------------------------
  callerNumber    String (PK)   Identifies the caller
  callTimestamp   String (SK)   Records attempt timestamp
  contactId       String        Identifies the contact
  decision        String        Stores the ALLOW or BLOCK decision

The caller number is used as the partition key, while the timestamp is
used as the sort key to support time-based queries.

**2. BlockedCallers**

Maintains permanently blocked caller information.

-   Partition key: `callerNumber` (String)

**3. TemporaryBlocks**

Maintains temporary caller restrictions.

-   Partition key: `callerNumber` (String)
-   `expiresAt`: Number containing the expiry time as a Unix timestamp.
-   DynamoDB TTL is configured using the `expiresAt` attribute to
    support automatic expiry of temporary block records.

### Processing Flow

1.  Receive caller details.
2.  Check the permanent block list.
3.  Check whether an active temporary block exists.
4.  Query previous attempts within the last 10 minutes.
5.  Evaluate the caller's attempt frequency.
6.  Return an ALLOW or BLOCK decision.
7.  Record the current attempt in DynamoDB.

### Lambda Function: `SpamCallDetection`

The Lambda function checks permanent and temporary blocks before
evaluating the caller's recent attempt frequency. When three previous
attempts are found in the rolling 10-minute window, the current attempt
is blocked and a 30-minute temporary block is created.

``` python
import json
import boto3
import time
from datetime import datetime, timezone, timedelta
from boto3.dynamodb.conditions import Key

dynamodb = boto3.resource("dynamodb")

attempts_table = dynamodb.Table("CallAttempts")
blocked_table = dynamodb.Table("BlockedCallers")
temporary_table = dynamodb.Table("TemporaryBlocks")


def lambda_handler(event, context):
    caller_number = event["callerNumber"]
    contact_id = event["contactId"]

    now = datetime.now(timezone.utc)
    call_timestamp = now.isoformat()
    current_epoch = int(time.time())

    decision = "ALLOW"
    reason = "NORMAL_CALL"

    # 1. Check the permanent block list.
    blocked_response = blocked_table.get_item(
        Key={"callerNumber": caller_number}
    )

    if "Item" in blocked_response:
        decision = "BLOCK"
        reason = "PERMANENTLY_BLOCKED"

    else:
        # 2. Check whether the caller has an active temporary block.
        temp_response = temporary_table.get_item(
            Key={"callerNumber": caller_number}
        )

        temp_item = temp_response.get("Item")

        if temp_item and int(temp_item["expiresAt"]) > current_epoch:
            decision = "BLOCK"
            reason = "TEMPORARILY_BLOCKED"

        else:
            # 3. Check call frequency within the previous 10 minutes.
            ten_minutes_ago = (
                now - timedelta(minutes=10)
            ).isoformat()

            response = attempts_table.query(
                KeyConditionExpression=(
                    Key("callerNumber").eq(caller_number)
                    & Key("callTimestamp").between(
                        ten_minutes_ago, call_timestamp
                    )
                )
            )

            previous_calls = response["Count"]

            # Three previous attempts means the current attempt
            # is the fourth attempt in the rolling 10-minute window.
            if previous_calls >= 3:
                decision = "BLOCK"
                reason = "FREQUENCY_THRESHOLD"

                # 4. Create a 30-minute temporary block.
                expires_at = current_epoch + (30 * 60)

                temporary_table.put_item(
                    Item={
                        "callerNumber": caller_number,
                        "expiresAt": expires_at,
                        "reason": "Repeated calls within 10 minutes",
                    }
                )

    # 5. Save the current call attempt.
    attempts_table.put_item(
        Item={
            "callerNumber": caller_number,
            "callTimestamp": call_timestamp,
            "contactId": contact_id,
            "decision": decision,
        }
    )

    print(f"Caller: {caller_number}")
    print(f"Decision: {decision}")
    print(f"Reason: {reason}")

    return {
        "statusCode": 200,
        "body": json.dumps(
            {
                "callerNumber": caller_number,
                "contactId": contact_id,
                "decision": decision,
                "reason": reason,
            }
        ),
    }
```

------------------------------------------------------------------------

## Phase 2: Call Analytics Processing

### Problem

Call Trace Records contain useful information about contact lifecycle
events, but raw records need to be processed to extract meaningful call
metrics.

### Solution

Implemented an event-driven analytics pipeline using Amazon Kinesis Data
Streams, AWS Lambda and DynamoDB.

The pipeline consumes CTR records, extracts relevant timestamps and
calculates call-duration metrics before persisting the processed
information.

### AWS Components

  Service                       Responsibility
  ----------------------------- -----------------------------------------
  Amazon Kinesis Data Streams   Ingests and retains CTR records
  AWS Lambda                    Consumes and processes incoming records
  Amazon DynamoDB               Stores processed call analytics
  Python / Boto3                Generates and publishes test records

### 1. Kinesis Data Stream

**Stream:** `CallAnalyticsStream`

  Configuration      Value
  ------------------ ------------
  Capacity mode      On-demand
  Retention period   1 day
  Partition key      Contact ID
  Payload format     JSON

The Contact ID is used as the partition key to distribute records across
Kinesis shards.

### 2. CTR Data Ingestion

A Python producer script, `send_kinesis_test.py`, was developed using
Boto3 to publish simulated CTR records to Kinesis through the
`PutRecords` API.

Example payload:

``` json
{
  "ContactId": "CONTACT-4001",
  "InitiationTimestamp": "2026-12-31T11:00:00Z",
  "ConnectedToSystemTimestamp": "2026-12-31T11:00:15Z",
  "DisconnectTimestamp": "2026-12-31T11:03:15Z",
  "DisconnectReason": "CUSTOMER_DISCONNECT"
}
```

#### Producer Script: `send_kinesis_test.py`

The script creates two simulated CTR records and publishes them in one
`PutRecords` request. It uses the Contact ID as the Kinesis partition
key and prints the publishing result for each record.

> Update the AWS region and stream name if your Kinesis stream is
> created in a different region or has a different name. The script
> below uses `ap-southeast-2` and `CallAnalyticsStream`, as in the
> submitted implementation.

``` python
import boto3
import json

# Connect to Kinesis in Sydney.
kinesis = boto3.client(
    "kinesis",
    region_name="ap-southeast-2"
)

# Two simulated Contact Trace Records (CTR).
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

# Publish both records in one PutRecords API request.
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

An event source mapping connects the Lambda function to the Kinesis
stream.

The Lambda function performs the following operations:

1.  Reads records delivered from Kinesis.
2.  Decodes Base64-encoded record payloads.
3.  Parses the CTR JSON data.
4.  Extracts the contact ID and relevant timestamps.
5.  Calculates total call duration.
6.  Calculates connected duration.
7.  Extracts the disconnect reason.
8.  Writes the processed analytics to DynamoDB.

#### Lambda Function: `CTRDurationAnalyzer`

``` python
import boto3
import json
import base64
from datetime import datetime

dynamodb = boto3.resource("dynamodb")
table = dynamodb.Table("CallAnalytics")


def lambda_handler(event, context):
    processed_count = 0

    for record in event["Records"]:
        # Decode the Kinesis record.
        encoded_data = record["kinesis"]["data"]
        decoded_data = base64.b64decode(encoded_data)

        # Convert decoded data into JSON.
        ctr = json.loads(decoded_data)

        # Read call timestamps.
        start_time = datetime.fromisoformat(
            ctr["InitiationTimestamp"].replace("Z", "+00:00")
        )

        end_time = datetime.fromisoformat(
            ctr["DisconnectTimestamp"].replace("Z", "+00:00")
        )

        # Calculate total call duration.
        total_duration = (end_time - start_time).total_seconds()

        # Calculate connected duration.
        connected_timestamp = ctr.get("ConnectedToSystemTimestamp")

        if connected_timestamp:
            connected_time = datetime.fromisoformat(
                connected_timestamp.replace("Z", "+00:00")
            )
            connected_duration = (
                end_time - connected_time
            ).total_seconds()
        else:
            connected_duration = 0

        # Save analytics in DynamoDB.
        table.put_item(
            Item={
                "contactId": ctr["ContactId"],
                "totalDurationSeconds": int(total_duration),
                "connectedDurationSeconds": int(connected_duration),
                "disconnectReason": ctr.get(
                    "DisconnectReason", "UNKNOWN"
                ),
            }
        )

        processed_count += 1

    return {
        "message": "Call analytics processed successfully",
        "recordsProcessed": processed_count,
    }
```

### 4. Analytics Calculation

**Total Call Duration**

`DisconnectTimestamp - InitiationTimestamp`

**Connected Duration**

`DisconnectTimestamp - ConnectedToSystemTimestamp`

Example:

  Event                 Timestamp
  --------------------- -----------
  Call initiated        11:00:00
  Connected to system   11:00:15
  Call disconnected     11:03:15

Calculated output:

  Metric                               Value
  -------------------- ---------------------
  Total duration                 195 seconds
  Connected duration             180 seconds
  Disconnect reason      CUSTOMER_DISCONNECT

### 5. DynamoDB Analytics Storage

**Table:** `CallAnalytics`

**Partition key:** `contactId` (String)

  Attribute                  Type     Description
  -------------------------- -------- ---------------------------
  contactId                  String   Unique contact identifier
  totalDurationSeconds       Number   Total call duration
  connectedDurationSeconds   Number   Connected duration
  disconnectReason           String   Call disconnect reason

Example stored record:

``` json
{
  "contactId": "CONTACT-4001",
  "totalDurationSeconds": 195,
  "connectedDurationSeconds": 180,
  "disconnectReason": "CUSTOMER_DISCONNECT"
}
```

------------------------------------------------------------------------

## Testing and Validation

### Phase 1

Validated caller-frequency detection using simulated caller requests.

Test scenarios included:

-   Normal call attempts within the allowed threshold.
-   Repeated attempts exceeding the configured threshold.
-   Temporary blocking behaviour.
-   Existing caller block checks.
-   DynamoDB record verification.


## Phase 2 – Testing Results

Published multiple simulated Contact Trace Records (CTRs) to Amazon Kinesis Data Streams and verified that the Lambda function processed the records and stored the call analytics in DynamoDB.

### DynamoDB Results

The following results were retrieved from the `CallAnalytics` DynamoDB table.

| Contact ID | Total Duration | Connected Duration | Disconnect Reason |
|---|---:|---:|---|
| CONTACT-1001 | 125 sec | 120 sec | CUSTOMER_DISCONNECT |
| CONTACT-2001 | 125 sec | 120 sec | CUSTOMER_DISCONNECT |
| CONTACT-3001 | 125 sec | 120 sec | CUSTOMER_DISCONNECT |
| CONTACT-4001 | 195 sec | 180 sec | CUSTOMER_DISCONNECT |
| CONTACT-5001 | 125 sec | 120 sec | CUSTOMER_DISCONNECT |

### Verification

- Successfully published 5 simulated CTR records to Kinesis.
- Verified that the Lambda function decoded and processed the Kinesis records.
- Confirmed that total and connected call durations were calculated.
- Verified that the processed analytics were stored in DynamoDB.
- Confirmed that the disconnect reason was recorded for all 5 contacts.

**Result:** All 5 test records were successfully processed and verified in DynamoDB.


**Note:** The included `send_kinesis_test.py` script submits two sample
records (`CONTACT-3001` and `CONTACT-4001`) per execution. The
five-record table above represents the combined test results recorded
during the project, not the output of a single execution of that script.

### Failure and Recovery Validation

Additional tests were performed to understand record publishing,
consumption and storage behaviour.

-   Verified successful Kinesis record submissions.
-   Investigated records across different shards using the Data Viewer.
-   Verified processed records in DynamoDB.
-   Examined duplicate contact IDs.
-   Observed Kinesis record retention after Lambda consumption.
-   Investigated the relationship between Kinesis sequence numbers and
    record retrieval.

**Important observation:** Kinesis retains records independently of
Lambda processing. Reading a record does not delete it from the stream.

DynamoDB `PutItem` with an existing partition key replaces the existing
item unless conditional writes or update operations are used.

------------------------------------------------------------------------

## Technology Stack

-   **Language:** Python
-   **Compute:** AWS Lambda
-   **Streaming:** Amazon Kinesis Data Streams
-   **Database:** Amazon DynamoDB
-   **AWS SDK:** Boto3
-   **Event Processing:** Kinesis Lambda Event Source Mapping
-   **Data Format:** JSON

------------------------------------------------------------------------

## Integration Scope

Phase 1 was validated using simulated caller requests, and Phase 2 was
validated using Python-generated CTR records.

Future integration will connect the spam detection workflow to Amazon
Connect Contact Flows and configure native CTR streaming into Kinesis.


------------------------------------------------------------------------

## AWS Resource Cleanup

After completing the implementation and testing:

-   Disable the Kinesis Lambda event source mapping.
-   Delete the Kinesis Data Stream to avoid ongoing stream charges.
-   Retain the Lambda functions and DynamoDB tables for future
    reference.

Other retained resources may have separate charges and should be
reviewed independently.
