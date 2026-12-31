# Automated Spam Caller Mitigation

An AWS serverless solution designed to detect and mitigate repeated spam call attempts through caller-frequency analysis and temporary blocking. It also processes call records using Kinesis and Lambda to generate call-duration analytics and persist the results in DynamoDB.

## Problem Statement

Repeated calls from the same phone number can lead to call abuse, unnecessary system activity, increased agent workload and inefficient contact centre operations.

Traditional call handling systems may process repeated attempts without considering the caller's recent call frequency.

Additionally, without structured call analytics, understanding call duration and disconnect patterns can require manual investigation.

This project addresses these problems through two independent processing phases:

1. **Spam Caller Detection and Mitigation:** Identifies callers exceeding a defined call-frequency threshold and applies temporary blocking.
2. **Call Analytics Processing:** Processes Call Trace Records (CTRs) to calculate call durations and capture disconnect information for monitoring and analysis.

## Architecture

```mermaid
flowchart TB
    subgraph P1["Phase 1 - Spam Caller Mitigation"]
        A["Incoming Caller Request"]
        B["Spam Detection Lambda"]
        C[("DynamoDB<br/>CallAttempts")]
        D[("DynamoDB<br/>BlockedCallers
        (permanently blocked)")]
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

*Phase 1 and Phase 2 are separate workflows. Actual Amazon Connect integration and native CTR streaming are planned enhancements; sample records were used for development and validation.*

---

## Phase 1: Spam Caller Detection and Mitigation

### Problem

Repeated call attempts from the same caller within a short period can contribute to unnecessary traffic and consume contact centre resources.

### Solution

Implemented a caller-frequency detection mechanism using AWS Lambda and DynamoDB.

The system maintains caller attempt history and evaluates the number of attempts within a rolling 10-minute window.

### Detection Strategy

- Maximum allowed attempts: 3.
- Evaluation window: 10 minutes.
- Fourth and subsequent attempts within the window are blocked.
- Temporary blocking duration: 30 minutes.

| Attempts within 10 minutes | Decision |
|---|---|
| 1st attempt | ALLOW |
| 2nd attempt | ALLOW |
| 3rd attempt | ALLOW |
| 4th attempt | BLOCK |
| Subsequent attempts | BLOCK |

### DynamoDB Data Model

**1. CallAttempts**

Stores individual caller attempt records.

| Attribute | Type | Purpose |
|---|---|---|
| callerNumber | String (PK) | Identifies the caller |
| callTimestamp | String (SK) | Records attempt timestamp |
| contactId | String | Identifies the contact |

The caller number is used as the partition key, while the timestamp is used as the sort key to support time-based queries.

**2. BlockedCallers**

Maintains permanently blocked caller information.

**3. TemporaryBlocks**

Maintains temporary caller restrictions.

DynamoDB TTL is configured using the `expiresAt` attribute to support automatic expiry of temporary block records.

### Processing Flow

1. Receive caller details.
2. Check the permanent block list.
3. Check whether an active temporary block exists.
4. Query previous attempts within the last 10 minutes.
5. Evaluate the caller's attempt frequency.
6. Return an ALLOW or BLOCK decision.
7. Record the current attempt in DynamoDB.

---

## Phase 2: Call Analytics Processing

### Problem

Call Trace Records contain useful information about contact lifecycle events, but raw records need to be processed to extract meaningful call metrics.

### Solution

Implemented an event-driven analytics pipeline using Amazon Kinesis Data Streams, AWS Lambda and DynamoDB.

The pipeline consumes CTR records, extracts relevant timestamps and calculates call-duration metrics before persisting the processed information.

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

A Python producer script, `send_kinesis_test.py`, was developed using Boto3 to publish simulated CTR records to Kinesis through the `PutRecords` API.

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

## Testing and Validation

### Phase 1

Validated caller-frequency detection using simulated caller requests.

Test scenarios included:

- Normal call attempts within the allowed threshold.
- Repeated attempts exceeding the configured threshold.
- Temporary blocking behaviour.
- Existing caller block checks.
- DynamoDB record verification.

### Phase 2

Published multiple simulated CTR records to Kinesis and verified their processing results in DynamoDB.

| Contact ID | Total Duration | Connected Duration | Disconnect Reason |
|---|---:|---:|---|
| CONTACT-1001 | 125 sec | 120 sec | CUSTOMER_DISCONNECT |
| CONTACT-2001 | 125 sec | 120 sec | CUSTOMER_DISCONNECT |
| CONTACT-3001 | 125 sec | 120 sec | CUSTOMER_DISCONNECT |
| CONTACT-4001 | 195 sec | 180 sec | CUSTOMER_DISCONNECT |
| CONTACT-5001 | 125 sec | 120 sec | CUSTOMER_DISCONNECT |

All five records were successfully verified in the DynamoDB analytics table.

### Failure and Recovery Validation

Additional tests were performed to understand record publishing, consumption and storage behaviour.

- Verified successful Kinesis record submissions.
- Investigated records across different shards using the Data Viewer.
- Verified processed records in DynamoDB.
- Examined duplicate contact IDs.
- Observed Kinesis record retention after Lambda consumption.
- Investigated the relationship between Kinesis sequence numbers and record retrieval.

**Important observation:** Kinesis retains records independently of Lambda processing. Reading a record does not delete it from the stream.

DynamoDB `PutItem` with an existing partition key replaces the existing item unless conditional writes or update operations are used.

---

## Technology Stack

- **Language:** Python
- **Compute:** AWS Lambda
- **Streaming:** Amazon Kinesis Data Streams
- **Database:** Amazon DynamoDB
- **AWS SDK:** Boto3
- **Event Processing:** Kinesis Lambda Event Source Mapping
- **Data Format:** JSON

---

## Implementation Status

| Component | Status |
|---|---|
| Caller-frequency detection | Implemented and tested |
| Caller attempt tracking | Implemented and tested |
| Temporary and permanent block storage | Implemented and tested |
| Kinesis stream configuration | Tested |
| Python CTR producer | Implemented and tested |
| CTR processing Lambda | Implemented and tested |
| DynamoDB analytics storage | Verified |
| Multiple record processing | Tested |
| Actual Amazon Connect Contact Flow integration | Pending |
| Actual Amazon Connect CTR streaming | Pending |

### Integration Scope

Phase 1 was validated using simulated caller requests, and Phase 2 was validated using Python-generated CTR records.

The current implementation does not yet demonstrate a complete live Amazon Connect integration.

Future integration will connect the spam detection workflow to Amazon Connect Contact Flows and configure native CTR streaming into Kinesis.

---

## Future Enhancements

- Integrate caller-frequency validation directly into Amazon Connect Contact Flows.
- Enable native Amazon Connect CTR streaming.
- Introduce more advanced caller behaviour analysis.
- Build dashboards for call-volume and duration monitoring.
- Improve failed-record handling and processing reliability.
- Automate AWS resource provisioning and deployment.

---

## Repository Structure

```text
automated-spam-caller-mitigation/
│
├── README.md
│
├── phase-1-spam-detection/
│   ├── lambda/
│   │   └── spam_detection.py
│   ├── dynamodb-schema.md
│   └── testing.md
│
├── phase-2-call-analytics/
│   ├── lambda/
│   │   └── ctr_duration_analyzer.py
│   ├── producer/
│   │   └── send_kinesis_test.py
│   ├── dynamodb-schema.md
│   └── testing.md
│
├── architecture/
│   └── architecture.png
│
└── screenshots/
    ├── phase-1/
    └── phase-2/
```

*Only add source files and screenshots after verifying and preparing the actual implementation.*

---

## AWS Resource Cleanup

After completing the implementation and testing:

- Disabled the Kinesis Lambda event source mapping.
- Deleted the Kinesis Data Stream to avoid ongoing stream charges.
- Retained the Lambda functions and DynamoDB tables for future reference.

Other retained resources may have separate charges and should be reviewed independently.
