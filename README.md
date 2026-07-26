# System Architecture Design: LLM-Automated Supply Chain Order Processing (v2)

## 1. Executive Summary
This document outlines the architecture for an event-driven, LLM-powered email automation system designed to handle B2B supply chain orders. The system connects a factory in Central America with global clients. It automates the parsing of incoming unstructured email requests across global timezones, manages missing information through conversational loops, resolves customer locations to standardized sea ports (UN/LOCODE) and airports (IATA), fetches real-time external logistics quotes, and stages finalized orders for Human-in-the-Loop (HITL) approval.

---

## 2. High-Level Architecture
The system is built entirely on AWS utilizing serverless infrastructure to minimize idle costs and handle variable email volume seamlessly.

**Core Workflow:**
1. **Ingestion & Queue Buffering:** Inbound emails are captured by AWS SES. The raw `.eml` payload (including SMTP headers like `Date`) is written to S3, which sends an event to an Amazon SQS Ingestion Queue.
2. **Asynchronous Batch Processing:** Leveraging a 1-hour email SLA, Lambda consumes messages from SQS in batches (10–20 messages or 5-minute batching windows) with concurrency limits (max 5–10 instances) to smooth traffic spikes and protect external API rate limits.
3. **State & Timezone Processing:** Lambda maintains state machine records in DynamoDB. It calculates customer time offsets via a multi-source resolution engine (explicit body text -> SMTP `Date` header offset -> DynamoDB customer profile fallback). If timezone cannot be resolved, state transitions to `AWAITING_MISSING_INFO`.
4. **Extraction & Location Translation:** The Lambda orchestrates LLM calls to extract structured parameters (Pydantic schema). Customer location strings are mapped to official UN/LOCODE (sea ports) or IATA (airports) via the SeaRates Location API with ElastiCache Redis caching.
5. **Validation & Enrichment:** After validating future dates, lead times, and port codes, the system queries the SeaRates API for shipping quotes (utilizing a Redis cache-aside pattern).
6. **Clarification or Fulfillment:** If information is missing/unresolvable, a targeted clarification email is dispatched. Otherwise, finalized quotes are emailed to the customer and queued for human approval upon customer acceptance.

### 2.1 High-Level System Architecture Diagram

```mermaid
flowchart TD
    subgraph Client ["External Clients"]
        Customer["Global B2B Customer"]
    end

    subgraph Ingestion ["1. Serverless Email Ingestion & Buffering"]
        SES["AWS SES (Email Receipt)"]
        S3Raw["S3 Raw Email Bucket (.eml + Headers)"]
        SQS["Amazon SQS Ingestion Queue (1-Hr SLA Buffer)"]
        DLQ["SQS Dead-Letter Queue (DLQ Alerting)"]
    end

    subgraph CoreEngine ["2. Core Processing & State Machine (AWS VPC)"]
        Lambda["AWS Lambda Core Processing Engine (Python 3.12, Max Concurrency 5-10)"]
        StateDB[("DynamoDB OrderStateTable (Thread States & GSI Order History)")]
        ProfileDB[("DynamoDB CustomerProfilesTable (Preferences & Re-Order Templates)")]
    end

    subgraph LLMOrchestration ["3. LLM Model Routing & Tool Calling"]
        HeavyLLM["Frontier Heavy LLM (Extraction & Tool Invocation)"]
        LightLLM["Lightweight LLM (Intent & Email Response Drafting)"]
        Tools["LLM Registered Tools (Cargo Math, Timezone Engine, Internal Cost)"]
    end

    subgraph CachingExternal ["4. External Logistics & Dual-Tier Caching"]
        Redis[("Amazon ElastiCache Redis (Tier 1 Port & Tier 2 Rate Cache)")]
        SeaRatesAPI["SeaRates API (Location & Spot Freight Rates)"]
    end

    subgraph Fulfilment ["5. Response, HITL & Observability"]
        Clarification["Clarification Email Loop (AWAITING_MISSING_INFO)"]
        QuoteEmail["Customer Quote Email (With Expiration Timestamp)"]
        HITLDashboard["HITL Management Dashboard (Real-World Overrides & Profit Margins)"]
        BookingAPI["Internal Container Booking API"]
        AthenaS3[("S3 Analytics Parquet Data Lake & Amazon Athena")]
        CloudWatch["AWS CloudWatch Alarms & AWS X-Ray Tracing"]
    end

    %% Flow Connections
    Customer -->|1. Sends Email Request| SES
    SES -->|Save Raw .eml| S3Raw
    S3Raw -->|S3 Event Notification| SQS
    SQS -->|Batch Pull 10-20 msgs| Lambda
    SQS -.->|Failed 3x Retries| DLQ

    Lambda <-->|Idempotency & State Updates| StateDB
    Lambda <-->|Query Profile & Past Orders| ProfileDB

    Lambda <-->|Structure Extraction & Tools| HeavyLLM
    HeavyLLM -->|Executes Registered Tools| Tools
    Tools <-->|Cache-Aside Pattern| Redis
    Redis <-->|Cache Miss HTTP GET| SeaRatesAPI

    Lambda <-->|Draft Responses| LightLLM
    Lambda -->|If Missing/Invalid Data| Clarification
    Clarification -->|Dispatches Reply| Customer

    Lambda -->|If Valid Quote| QuoteEmail
    QuoteEmail -->|Sends Quote| Customer

    Customer -->|Approve Quote| SES
    Lambda -->|Stage Approved Order| HITLDashboard
    HITLDashboard -->|Rep Overrides & Approval| BookingAPI
    Lambda -->|Stream Parquet Logs| AthenaS3

    Lambda -.->|Emit Metrics & Tracing| CloudWatch
```

---

## 3. Component Deep Dive

### 3.1 Event-Driven Ingestion & SQS Queue Buffering
*   **AWS SES & S3 Ingestion:** Inbound emails are captured by SES and written to the Raw Email S3 Bucket.
*   **Amazon SQS Buffer Queue:** Upon `S3:PutObject`, an S3 event notification pushes the event payload to an Amazon SQS Ingestion Queue (`EmailProcessingQueue`).
*   **Decoupled Processing & 1-Hour SLA Alignment:** Because B2B order emails tolerate up to 1 hour response latency, SQS acts as a shock absorber. It buffers email volume spikes, enabling batched and rate-smoothed Lambda processing instead of immediate 1:1 execution triggers.
*   **Header & Body Extraction:** The Lambda function fetches the raw `.eml` payload from S3, extracts the SMTP `Date` header (containing sender timestamp and explicit UTC offset, e.g., `+0200`), strips MIME/HTML data, and isolates the plaintext message body.

### 3.2 State Management & Customer Profiles (DynamoDB)
The system utilizes two Amazon DynamoDB tables for state management, idempotency, and customer retention:

1.  **`OrderStateTable` (Thread State Machine):** Maintains the lifecycle state for each email thread using the SES `Message-ID` or `Thread-ID`.
    *   **States:** `INIT`, `AWAITING_MISSING_INFO`, `QUOTE_READY`, `PENDING_APPROVAL`, `APPROVED`.
    *   **Global Secondary Index (`CustomerOrdersIndex`):** Indexed by `customer_id` (Partition Key) and `created_at` (Sort Key). Enables the `get_recent_customer_orders` tool to query past orders instantly without executing full-table scans.
    *   **Validation & Clarification Loop (`AWAITING_MISSING_INFO`):**
        The Lambda executes a multi-stage validation check prior to external quoting:
        1. **Timezone Check:** If timezone offset cannot be determined from text, headers, or profile.
        2. **Timeframe Check:** If `start_utc` is in the past or shorter than minimum factory lead time.
        3. **Port Check:** If location string cannot be resolved to a valid UN/LOCODE or IATA code.
        If any check fails, the thread transitions to `AWAITING_MISSING_INFO` and a consolidated clarification email is dispatched asking the customer for all missing/unclear details in a single loop.
    *   **Idempotency:** DynamoDB uses atomic conditional updates to prevent SES retries from processing duplicate API calls or sending duplicate emails.

2.  **`CustomerProfilesTable` (Recurring Preferences & Re-Order Memory):** Stores historical order patterns and saved preferences indexed by sender domain/email address.
    *   **Profile Attributes:** `customer_id`, `company_name`, `vip_tier`, `default_timezone`, `preferred_destination_port` (UN/LOCODE/IATA), `preferred_shipping_mode` (`FCL`/`LCL`/`AIR`), `frequent_skus`, and `reorder_templates` (past validated order configurations).
    *   **Smart Re-Order Resolution:** When a returning client sends a sparse email (e.g. "Please send another batch of SKU-102 to our Hamburg location"), Lambda queries their profile to auto-populate their preferred port (`DEHAM`), shipping mode (`FCL`), and timezone, replying with a smart confirmation: *"We've prepared a quote based on your usual FCL shipping to Port of Hamburg (DEHAM). Would you like to proceed?"*
    *   **Preference Capture & Retention:** In generated quote emails, the system invites customers to save their preferred delivery terms or establish recurring order schedules (e.g., "Would you like us to save Port of Hamburg as your default destination for future orders?").

### 3.3 LLM Orchestration & Tool Calling Framework
To optimize inference costs, accuracy, and operational logic, the system utilizes a model routing framework equipped with deterministic **LLM Tool Calling (Function Calling)** capabilities:

*   **Model Routing Strategy:**
    - **Complex Extraction & Tool Execution (Heavy LLM):** A frontier model (e.g. GPT-5.6, Gemini 3.6 flash, Claude Fable/Opus/Sonnet 5) is invoked with registered tool definitions to parse unstructured email bodies, execute functional tools, and construct validated Pydantic payloads.
    - **Intent Classification & Drafting (Lightweight LLM):** High-efficiency models handle initial intent classification ("Inquiry", "Approval", "Clarification") and draft final customer email responses.

*   **LLM Registered Tools:**

    1. **`calculate_cargo_for_shipment(items: list[CargoItem], shipping_type: Literal['FCL', 'LCL', 'AIR'])`**
       - **Trigger:** Invoked after extracting requested product SKUs and quantities from the customer email.
       - **Input Parameters:**
         - `items`: List of extracted products, including SKU ID, unit count, unit dimensions (L×W×H in cm), and unit gross weight (KG).
         - `shipping_type`: Target freight mode (`FCL`, `LCL`, or `AIR`).
       - **Mode-Specific Calculation Logic:**
         - **Sea Freight FCL (Full Container Load):** Computes total volume (CBM) and total weight (KG), evaluating container packing efficiency to determine container type and count (e.g., 20ft Standard: 33 CBM / 28,000 KG capacity vs 40ft High Cube: 76 CBM / 28,600 KG capacity). Calculates TEU utilization and flags overweight/overfilled containers.
         - **Sea Freight LCL (Less than Container Load):** Calculates gross volume in CBM and gross weight in metric tons. Applies minimum billing volume rules (e.g., 1 CBM / 1,000 KG ratio) to determine exact billable volume for SeaRates spot rate lookup.
         - **Air Freight (`AIR`):** Calculates gross physical weight (KG) versus IATA volumetric chargeable weight using the standard volumetric ratio ($1\text{ CBM} = 167\text{ KG}$, or $\frac{\text{Length} \times \text{Width} \times \text{Height}\text{ (cm)}}{6000}$). Returns the higher value as the `chargeable_weight_kg` for air freight quoting.
       - **Output:** Returns a structured `CargoCalculationResult` containing total CBM, gross weight, chargeable weight/container count, and payload status.

    2. **`resolve_location_to_port(raw_location: str, transport_mode: Literal['SEA', 'AIR'])`**
       - **Trigger:** Invoked on origin and destination location strings extracted from customer text.
       - **Functionality:** Calls the Location-to-Port module (SeaRates API + Redis cache) to return valid UN/LOCODE sea ports or IATA airports.

    3. **`resolve_timezone_offset(raw_time_expression: str, smtp_date_header: str, customer_id: Optional[str])`**
       - **Trigger:** Invoked on customer readiness or delivery date expressions.
       - **Functionality:** Executes the multi-source timezone resolution chain to produce normalized ISO-8601 UTC datetimes (`start_utc`, `end_utc`) and sender local offset.

    4. **`calculate_internal_cost_and_markup(raw_quote_usd: float, cargo: CargoCalculationResult, shipping_type: Literal['FCL', 'LCL', 'AIR'], customer_id: str)`**
       - **Trigger:** Invoked after retrieving the raw freight spot rate from SeaRates API to calculate the company's internal cost structure and determine final customer pricing.
       - **Internal Cost Components (Hidden from Customer):**
         - `raw_freight_cost`: Spot rate fetched from SeaRates API.
         - `factory_drayage_cost`: Internal trucking/drayage cost from Central America factory to origin sea port/airport.
         - `terminal_handling_fee`: Local port handling, customs documentation, and origin clearance costs.
         - `insurance_overhead`: Internal cargo insurance premium and currency fluctuation risk buffer.
         - `total_company_internal_cost`: Sum of raw freight + drayage + handling + insurance overhead.
       - **Markup & Pricing Calculation:**
         - Applies customer tier markup rates (e.g. standard B2B margin vs VIP volume discount) to calculate `customer_quoted_price_usd`.
         - Calculates projected net company profit: `net_profit_usd = customer_quoted_price_usd - total_company_internal_cost`.
       - **Strict Customer Isolation:** The internal cost breakdown fields (`total_company_internal_cost`, `factory_drayage_cost`, `net_profit_usd`) are strictly flagged as internal metadata. They are recorded in DynamoDB, displayed on the Human-in-the-Loop (HITL) dashboard, and logged to Athena, but **filtered out completely** from customer-facing email templates.

    5. **`manage_customer_preferences(customer_id: str, action: Literal['get_profile', 'save_preference', 'get_reorder_template'], preference_data: Optional[dict])`**
       - **Trigger:** Invoked when processing emails from returning clients or when a customer explicitly requests to save shipping preferences / re-order templates.
       - **Functionality:**
         - `get_profile`: Retrieves default timezone, preferred port/airport, and past SKU orders to pre-fill missing data or validate sparse email requests.
         - `save_preference`: Persists new customer preferences (e.g., preferred freight mode, delivery window preferences) into `CustomerProfilesTable`.
         - `get_reorder_template`: Loads exact past order specifications when a client requests "repeat our last order".

    6. **`get_recent_customer_orders(customer_id: str, limit: int = 5)`**
       - **Trigger:** Invoked when an incoming email contains vague, relative, or historical order references (e.g., *"Please send me the same order as last time in 1 month"* or *"Repeat my June shipment"*).
       - **Functionality:**
         - Queries the Global Secondary Index (`CustomerOrdersIndex`) on `OrderStateTable` using `customer_id` and sorted by `created_at` timestamp descending.
         - Returns a list of `HistoricalOrderSummary` objects containing past order dates, extracted SKUs, quantities, packaging configurations, destination ports (`resolved_code`), and shipping modes (`FCL`/`LCL`/`AIR`).
       - **LLM Product Extraction & Execution:**
         - The LLM parses the returned historical payload, identifies the target order (e.g. the most recent approved order), extracts the exact product SKUs and quantities, applies the new requested time window (e.g. "in 1 month"), and seamlessly feeds the extracted items into `calculate_cargo_for_shipment`.

### 3.4 Multi-Source Timezone Resolution Engine
Customers operate across different global timezones. To prevent incorrect time ranges:
1.  **Resolution Chain:**
    - **Step 1 (Explicit Text):** LLM extracts explicit timezone indicators in the email body (e.g., `15:00 EST`, `UTC+2`).
    - **Step 2 (SMTP Header):** Fallback to the UTC offset from the incoming email's `Date` header.
    - **Step 3 (Customer Profile):** Fallback to customer profile metadata stored in DynamoDB for registered clients.
    - **Step 4 (Missing Trigger):** If none of the above yield a valid offset, flag timezone as missing and trigger `AWAITING_MISSING_INFO`.
2.  **UTC Normalization:** All parsed time bounds are converted and stored as ISO-8601 UTC datetimes (`start_utc`, `end_utc`) while preserving the sender's original timezone offset string (`customer_tz_offset`) for localized email drafting.

### 3.5 Location-to-Port / Airport Translation Module
Customers specify locations as cities, addresses, or regions (e.g., "Hamburg, Germany" or "Chicago, USA"). Logistics quoting requires exact port codes:
*   **Ocean Freight (`FCL`, `LCL`):** Locations are translated into UN/LOCODE sea ports (e.g., `DEHAM` for Hamburg, `USCHI` for Port of Chicago).
*   **Air Freight (`AIR`):** Locations are translated into IATA airport codes (e.g., `FRA` for Frankfurt Airport, `ORD` for Chicago O'Hare).
*   **Translation Flow:**
    1. Pass raw location string and shipping mode to the translation module.
    2. Check Redis cache key `searates:port:<sha256(lowercase_location)>`.
    3. If cache miss, query SeaRates Location Lookup API to resolve UN/LOCODE or IATA code. Cache result with a 7-day TTL.

### 3.6 Strict Structured Extraction (Pydantic Schema)
The Lambda enforces structured outputs using Pydantic schemas during extraction and validation:

```python
from datetime import datetime
from typing import Optional, Literal
from pydantic import BaseModel, Field

class CustomerPreferenceProfile(BaseModel):
    customer_id: str
    company_name: Optional[str]
    vip_tier: Literal['STANDARD', 'GOLD', 'PLATINUM_VIP']
    preferred_destination_code: Optional[str]
    preferred_shipping_mode: Optional[Literal['FCL', 'LCL', 'AIR']]
    is_recurring_order_request: bool = False
    applied_reorder_template_id: Optional[str] = None

class TimeWindow(BaseModel):
    raw_expression: str
    start_utc: datetime
    end_utc: datetime
    customer_tz_offset: str  # e.g., "+02:00" or "EST"
    resolution_source: Literal['explicit_text', 'email_header', 'profile_fallback']

class PortMapping(BaseModel):
    raw_location: str
    resolved_code: str  # UN/LOCODE (e.g., 'DEHAM') or IATA (e.g., 'FRA')
    port_name: str
    transport_mode: Literal['SEA', 'AIR']
    is_cached: bool

class CargoCalculationResult(BaseModel):
    total_cbm: float
    gross_weight_kg: float
    chargeable_weight_kg: float
    container_count_20ft: int = 0
    container_count_40ft_hc: int = 0
    packaging_units: int

class InternalFinancialBreakdown(BaseModel):
    raw_freight_cost_usd: float
    factory_drayage_cost_usd: float
    terminal_handling_cost_usd: float
    insurance_risk_buffer_usd: float
    total_company_internal_cost_usd: float = Field(..., description="Internal cost - NEVER show to customer")
    customer_quoted_price_usd: float        = Field(..., description="Customer visible price")
    projected_net_profit_usd: float         = Field(..., description="Net margin - NEVER show to customer")
    margin_percentage: float

class LogisticsOrder(BaseModel):
    skus_requested: list[str]
    quantities: list[int]
    origin_location: PortMapping
    destination_location: PortMapping
    shipping_type: Literal['FCL', 'LCL', 'AIR']
    container_type: Optional[str]
    time_window: TimeWindow
    cargo_calculation: CargoCalculationResult
    financials: InternalFinancialBreakdown
    customer_profile: CustomerPreferenceProfile
    quote_valid_until_utc: datetime        = Field(..., description="Quote validity expiration timestamp (7-day TTL)")
    is_quote_expired: bool                 = False

*Note on Quote Expiration:* Every quote generated by the system includes an explicit validity window (`quote_valid_until_utc`). If a customer accepts a quote after expiration, the state machine triggers an automated re-quote to refresh SeaRates spot rates before HITL staging.
```

### 3.7 AWS Lambda Technical Specifications, SQS Batching & 1-Hour SLA Optimization

The processing engine is implemented as a containerized Python 3.12 AWS Lambda function architected specifically for asynchronous email workflows with up to 1-hour SLA response tolerance.

#### 1. SQS Queue Buffering & Asynchronous Batching
*   **Ingestion Pipeline:** `SES -> S3 (Raw Email) -> SQS Ingestion Queue -> Lambda`.
*   **Batch Size & Windowing:**
    - `BatchSize`: Set to 10–20 messages per Lambda invocation.
    - `MaximumBatchingWindowInSeconds`: Set to 300 seconds (5 minutes). Lambda waits up to 5 minutes to accumulate messages into a single batch before executing, drastically reducing invocation count and Redis/DB connection overhead.
*   **Concurrency Rate-Smoothing:**
    - **Maximum Concurrency (Event Source Mapping):** Capped at 5–10 concurrent executions.
    - **API Quota Protection:** Flattens sudden email bursts (e.g. 500 emails arriving simultaneously) into a steady, manageable stream of executions spread over the 1-hour SLA window. This guarantees compliance with OpenAI/Gemini and SeaRates API rate limits without purchasing expensive API concurrency tiers.

#### 2. Runtime Configuration & Cost Optimization
*   **Memory Allocation:** 512 MB – 1024 MB. Because sub-second execution is not required, memory is right-sized for Pydantic parsing and API calls, yielding a ~66% reduction in AWS compute costs compared to high-memory allocations.
*   **Timeout:** 60 seconds per batch execution.
*   **Zero Provisioned Concurrency ($0 Warm-Instance Cost):** Cold starts (1–3s) are completely imperceptible within a 60-minute email turnaround window. Provisioned concurrency is eliminated entirely.
*   **Dependencies Packaging:** Deployed as an ECR Container Image containing `boto3`, `pydantic-v2`, `redis-py`, `pandas`, `pyarrow`, and `httpx`.

#### 3. VPC Networking Architecture
To securely access ElastiCache Redis while maintaining outbound Internet connectivity for LLM provider and SeaRates APIs:
*   **VPC Placement:** Lambda is deployed in Private Subnets across two Availability Zones (AZs).
*   **NAT Gateway:** Outbound traffic (to SES, S3, OpenAI/Anthropic/Gemini APIs, and SeaRates API) routes through a VPC NAT Gateway attached to an Elastic IP.
*   **VPC Endpoints (AWS PrivateLink):** Inter-AWS service traffic (`s3`, `dynamodb`, `secretsmanager`) uses VPC Gateway/Interface Endpoints to bypass the NAT Gateway, reducing data transfer costs and decreasing latency.
*   **Security Group Rules:** 
    - Outbound: HTTPS (443) to `0.0.0.0/0` (for NAT Gateway) and TCP (6379) restricted to the ElastiCache Redis Security Group ID.

#### 4. IAM Security & Least-Privilege Access Controls
The Lambda Execution Role is scoped strictly to necessary resource actions:
*   **Amazon SQS:** `sqs:ReceiveMessage`, `sqs:DeleteMessage`, `sqs:GetQueueAttributes` on `EmailProcessingQueue`.
*   **AWS SES:** `ses:SendEmail`, `ses:SendRawEmail` (Restricted to verified domain identities).
*   **Amazon S3:** `s3:GetObject` on `arn:aws:s3:::raw-email-bucket/*`, `s3:PutObject` on `arn:aws:s3:::analytics-parquet-bucket/*`.
*   **Amazon DynamoDB:** `dynamodb:GetItem`, `dynamodb:PutItem`, `dynamodb:UpdateItem` on `arn:aws:dynamodb:*:table/OrderStateTable`.
*   **AWS Secrets Manager:** `secretsmanager:GetSecretValue` on `arn:aws:secretsmanager:*:secret:LogisticsApiKeys-*` to retrieve SeaRates and LLM API tokens securely.
*   **CloudWatch Logs:** `logs:CreateLogGroup`, `logs:CreateLogStream`, `logs:PutLogEvents`.

#### 5. Self-Healing Retries & Extended Backoff Window
With a 1-hour SLA, temporary external API outages or rate-limit throttles can heal automatically before impacting customer service:
*   **SQS Visibility Timeout:** Set to 15 minutes (`900 seconds`).
*   **Exponential Backoff Strategy:** If an external dependency (e.g. SeaRates API or LLM provider) returns HTTP 429 or 503, Lambda fails the batch item. SQS keeps the message invisible for 15 minutes before retrying.
*   **Self-Healing SLA Window:** 3 retries over a 45-minute window allow transient third-party API outages to resolve automatically without human intervention.
*   **Dead-Letter Queue (SQS DLQ):** If a message fails 3 retry cycles (after 45 minutes), it is moved to `EmailProcessingDLQ` for developer alerting.

---

## 4. External API Integration & Dual-Tier Caching Strategy

The system relies on the SeaRates API for location resolution and freight spot rates (FCL/LCL ocean and AIR).

### 4.1 Dual-Tier ElastiCache Redis Caching
To optimize latency and minimize API costs, Amazon ElastiCache (Serverless Redis) within an AWS VPC uses a cache-aside pattern with two deterministic key layers:

1.  **Tier 1: Location & Port Lookup Cache (`7-day TTL`):**
    - **Cache Key:** `searates:port:<sha256(lowercase_location)>`
    - Stores translated UN/LOCODE / IATA metadata to prevent repeated geocoding API calls.
2.  **Tier 2: Freight Rate Cache (`24-hour TTL`):**
    - **Cache Key:** `searates:rate:<shipping_type>:<container_type>:<origin_code>:<dest_code>:<date_bucket>`
    - **Cache Hit:** If quote exists and is within 24h TTL, Lambda injects pricing directly into LLM drafting prompt.
    - **Cache Miss:** Lambda makes HTTP GET call to SeaRates Rate API, applies internal business markup, and hydrates Redis.

*Note: Lambda timeout is configured to 30 seconds to handle external API latency spikes.*

---

## 5. System Observability, Operational Monitoring & Analytics Data Lake

To guarantee system reliability, protect the 1-hour SLA, monitor third-party API health, and extract business insights, the architecture embeds a multi-layered observability framework.

### 5.1 System Health & Operational Monitoring (AWS CloudWatch & X-Ray)

1. **Distributed Tracing (AWS X-Ray):**
   - Active tracing enabled across the serverless pipeline: `SES -> S3 Event -> SQS Queue -> Lambda Invocation -> ElastiCache Redis -> SeaRates API / LLM Providers -> DynamoDB`.
   - Generates service maps to pinpoint latency bottlenecks across LLM inference, Redis lookup, and SeaRates API HTTP calls.

2. **CloudWatch Metrics & Automated SLA Alarms:**
   - **SQS 1-Hour SLA Alarm (`QueueAgeWarning`):** Monitors `ApproximateAgeOfOldestMessage`. Triggers a P2 alert if message age exceeds **45 minutes** (leaving a 15-minute buffer before breaching the 1-hour SLA).
   - **Dead-Letter Queue Alarm (`DLQMessageDetected`):** Monitors `EmailProcessingDLQ`. Triggers an immediate P1 alert if `ApproximateNumberOfMessagesVisible >= 1`.
   - **Lambda Health Alarms:** Alarms configured for `Errors > 2%` over a 5-minute window or `Throttles > 0`.
   - **ElastiCache Redis Performance:** Tracks `CacheHitRate` (targeting > 80% hit rate on port lookups) and `CPUUtilization`.

3. **External API Health & Rate-Limit Circuit Breakers:**
   - **SeaRates & LLM Provider Error Tracking:** Monitors HTTP 429 (Rate Limit) and HTTP 5xx (Gateway/Server Error) rates in Lambda execution logs.
   - **Circuit Breaker Pattern:** If SeaRates API failure rate exceeds 20% over 5 minutes, Lambda engages a fallback mode that retrieves recent historical spot rates from `OrderStateTable` / Redis cache and flags the quote for mandatory HITL rep review with a notification badge.

### 5.2 Downstream Business & Operational Analytics (S3 Data Lake + Athena)

1. **Parquet Data Lake Architecture:**
   - **S3 Bucket Structure:** `s3://company-supply-chain-analytics/orders/year=YYYY/month=MM/day=DD/*.parquet`.
   - **Partitioning Strategy:** Partitioned by `year/month/day` to optimize SQL query execution speed and minimize Athena data scanning costs.
   - **Payload Serialization:** Upon thread completion (approved, abandoned, or expired), Lambda flattens the full `LogisticsOrder` JSON (including UTC datetimes, `customer_tz_offset`, UN/LOCODE, IATA, internal costs, and customer quote prices) into compressed Parquet files via `pyarrow`.

2. **Key Business & Technical Metrics Queryable via Amazon Athena:**
   - **LLM Performance & Accuracy:**
     - Extraction Accuracy & Clarification Rate (% of emails triggering `AWAITING_MISSING_INFO`).
     - LLM Token Usage & Cost per quote (tracked per model tier).
     - Tool Invocation Frequencies (`calculate_cargo_for_shipment`, `get_recent_customer_orders`, `manage_customer_preferences`).
   - **Logistics & Financial Intelligence:**
     - Quote-to-Order Conversion Rate (%) across customer VIP tiers.
     - Average Net Profit Margin % by shipping lane (origin-destination port pair).
     - Global freight rate volatility trends across ocean ports (UN/LOCODE) and airports (IATA).
     - Average SLA turnaround time (time from email ingestion to final quote dispatch).

---

## 6. Execution: Human-in-the-Loop (HITL) Handoff
When a customer accepts a generated quote:
1.  System transitions thread state in DynamoDB to `PENDING_APPROVAL`.
2.  The validated `LogisticsOrder` payload (containing normalized UTC time windows, UN/LOCODE/IATA port codes, agreed SKUs, customer quote price, quote expiration timestamp, and `InternalFinancialBreakdown`) is published to the internal management dashboard.
3.  **Real-World Situation Tracking & Representative Overrides:**
    A human logistics representative reviews the payload against raw email context and real-world operational conditions:
    - **Real-World Disruptions:** Reps monitor active port labor strikes, carrier blank sailings, canal/chokepoint delays, or sudden fuel/geopolitical surcharges not reflected in API spot rates.
    - **Interactive Dashboard Overrides:** Reps can use dashboard UI controls to edit quote prices, adjust factory lead times, override target ocean ports/airports, or attach custom surcharge line items before final booking execution.
    - **Financial Audit:** Reps verify `Customer Quoted Price` vs `Total Company Internal Cost` and ensure the `Projected Net Profit Margin %` meets company thresholds.
4.  Upon clicking "Execute," internal booking systems dispatch container bookings and local drayage, mitigating automated financial risk while eliminating manual data entry.

---

## 7. Future Enhancements & Product Roadmap

The following product capabilities are documented for future roadmap implementation:

### 7.1 Container Optimization & Sales Upselling Engine
*   **Concept:** When a customer's requested product volume approaches container capacity thresholds (e.g. 26–29 CBM for a 20ft FCL container or 65–70 CBM for a 40ft HC container), the LLM can generate an intelligent upsell proposal in the quote email.
*   **Upsell Calculation:** *"Your current order utilizes 82% of a 20ft container. Adding 5 CBM more of SKU-102 will fully utilize the container, reducing your freight cost per unit by 14%."*

### 7.2 Proactive Customer Retention & Replenishment Reminders
*   **Concept:** Leverage historical ordering frequencies tracked in `CustomerProfilesTable` to send automated, personalized re-order invitations before a customer runs out of stock.
*   **Automated Email Prompt:** *"Hello [Client], based on your typical 60-day ordering schedule, it may be time to restock SKU-102. Click reply to approve a staged quote using your saved FCL shipping preferences to Port of Hamburg."*
