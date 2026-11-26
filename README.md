# TP06 – Real-Time Data Processing Using Apache Spark Structured Streaming and Apache Flink

## Cover Page

**University of Echahid Hamma Lakhdar – El Oued**  
**Faculty of Exact Sciences**  
**Department of Computer Science**

**Practical Work TP06**

# Real-Time Data Processing Using Apache Spark Structured Streaming and Apache Flink

**Prepared by:** [Student Name]  
**Academic Level:** [Study Level]  
**Supervised by:** [Instructor Name]  
**Academic Year:** 2026/2027

---

# Abstract

This practical work focuses on real-time data processing using Apache Kafka, Apache Spark Structured Streaming, and Apache Flink. The main objective is to build a streaming data pipeline capable of receiving, processing, and analyzing campus events in real time.

Kafka is used as the event streaming platform to transport and store events. Spark Structured Streaming consumes these events, parses their JSON structure, filters specific event types, and performs event-time window aggregations. Different configurations are tested, including tumbling windows, sliding windows, processing-time triggers, watermarks, and checkpoint recovery.

The practical work also explores the handling of late-arriving events, the detection of late student check-ins, and the processing of multiple event types. Finally, Apache Flink SQL is used to perform event-time window aggregations on the same Kafka topic.

The experiments demonstrate how distributed streaming technologies can be combined to build reliable and fault-tolerant real-time data processing systems.

**Keywords:** Apache Kafka, Apache Spark, Structured Streaming, Apache Flink, Event Time, Watermark, Tumbling Window, Sliding Window, Checkpoint.

---

# 1. Introduction

Modern applications continuously generate large volumes of data. Examples include sensor measurements, online transactions, student attendance records, and application logs.

Unlike traditional batch processing, stream processing handles data continuously as it arrives. This allows applications to analyze events and produce results with low latency.

The objective of this practical work is to develop a real-time streaming pipeline using three technologies:

- **Apache Kafka:** Used to receive and distribute streaming events.
- **Apache Spark Structured Streaming:** Used to process and analyze incoming events.
- **Apache Flink:** Used to execute event-time SQL queries on streaming data.

The project simulates a university campus monitoring system in which student events are continuously generated and processed.

---

# 2. Objectives

The main objectives of this practical work are:

1. Create a Kafka topic with three partitions.
2. Generate synthetic campus events using a Python producer.
3. Consume Kafka messages using Spark Structured Streaming.
4. Parse JSON messages using an explicit schema.
5. Filter student check-in events.
6. Perform event-time aggregations using tumbling and sliding windows.
7. Understand the role of watermarks in handling late-arriving events.
8. Configure processing-time triggers.
9. Test checkpointing and query recovery.
10. Detect late student check-ins.
11. Process multiple event types.
12. Compare Spark Structured Streaming and Apache Flink.
13. Execute event-time window aggregations using Flink SQL.

---

# 3. Technologies and Environment

The project was implemented using the following technologies:

| Technology | Role |
|---|---|
| Apache Kafka 3.9.1 | Event streaming platform |
| Apache Spark 3.5.3 | Stream processing engine |
| Apache Flink 1.20.5 | SQL-based stream processing |
| Python | Event generation and application scripts |
| PySpark | Spark Structured Streaming API |
| Docker | Container management |
| Ubuntu / WSL | Development environment |

Additional components:

- `kafka-python-ng` for producing Kafka messages.
- Spark Kafka connector for reading Kafka topics.
- Flink Kafka SQL connector for connecting Flink to Kafka.
- JSON for event serialization.

---

# 4. System Architecture

The implemented architecture consists of three main stages.

## 4.1 Event Generation

A Python producer generates synthetic campus events. Each event contains information about a student, the event type, the department, and the event timestamp.

## 4.2 Event Streaming

Apache Kafka receives the generated events and stores them in the `campus-events` topic. The topic contains three partitions, allowing messages to be distributed across multiple partitions.

## 4.3 Stream Processing

Apache Spark Structured Streaming reads messages from Kafka, converts JSON messages into structured records, filters events, and performs event-time aggregations.

Apache Flink is also connected to Kafka to execute SQL queries over the streaming events.

**Architecture overview:**

```text
Python Event Producer
         |
         v
   Apache Kafka
  campus-events
  3 partitions
         |
         +----------------------+
         |                      |
         v                      v
 Spark Structured           Apache Flink
    Streaming                SQL Client
         |                      |
         v                      v
 JSON Parsing              JSON Parsing
         |                      |
         v                      v
 Filtering                 Event-Time SQL
         |                      |
         v                      v
 Watermarks                Watermarks
         |                      |
         v                      v
 Window Aggregations       Tumbling Windows
         |                      |
         v                      v
   Streaming Results       SQL Results
```

---

# 5. Kafka Configuration and Event Generation

## 5.1 Creating the Kafka Topic

A Kafka topic named `campus-events` was created with three partitions.

The topic is used to store campus events generated by the Python producer.

The three partitions allow Kafka to distribute messages and support parallel consumption.

**Screenshot:**

![Kafka Topic](screenshots/kafka_topic.png)

## 5.2 Event Structure

Each event is represented as a JSON object containing the following fields:

| Field | Description |
|---|---|
| eventId | Unique identifier of the event |
| studentId | Student identifier |
| eventType | Type of event |
| department | Student department |
| eventTime | Timestamp indicating when the event occurred |

Example:

```json
{
  "eventId": "E001",
  "studentId": "S701",
  "eventType": "check-in",
  "department": "Computer Science",
  "eventTime": "2026-11-23T08:10:00+01:00"
}
```

The producer also generates events with out-of-order timestamps to simulate realistic streaming conditions.

## 5.3 Running the Producer

The producer sends synthetic events to the Kafka topic.

Example command:

```bash
python producer.py
```

The producer generates events with different timestamps, student identifiers, departments, and event types.

**Screenshot:**

![Producer Execution](screenshots/producer_output.png)

---

# 6. Spark Structured Streaming Implementation

## 6.1 Reading Data from Kafka

Spark Structured Streaming connects to the Kafka topic using the Kafka source.

The application reads the messages from the topic and extracts the JSON value.

The Kafka source is configured using:

- `subscribe`: Specifies the Kafka topic.
- `startingOffsets`: Specifies the initial offsets for a new streaming query.

The application uses an explicit JSON schema to define the expected structure of each event.

## 6.2 JSON Schema

The schema defines the fields and their corresponding data types.

```python
schema = StructType([
    StructField("eventId", StringType(), True),
    StructField("studentId", StringType(), True),
    StructField("eventType", StringType(), True),
    StructField("department", StringType(), True),
    StructField("eventTime", StringType(), True)
])
```

Using an explicit schema avoids relying on automatic schema inference and makes the data structure clear.

## 6.3 Filtering Check-in Events

The application filters events to keep only records whose event type is `check-in`.

This allows the system to focus on student attendance events.

## 6.4 Event-Time Processing

Event time represents the actual time when an event occurred.

It is different from processing time, which represents when the streaming application receives or processes the event.

The event timestamp is converted into a timestamp data type before performing window aggregations.

## 6.5 Tumbling Window Aggregation

A one-minute tumbling window is used to count check-in events for each department.

A tumbling window has a fixed duration and does not overlap with other windows.

The aggregation groups events according to:

- The one-minute event-time window.
- The department.

The application uses a 30-second watermark to handle out-of-order events.

**Screenshot:**

![Spark Streaming Output](screenshots/spark_output3.png)

---

# 7. Watermarks and Checkpointing

## 7.1 Watermark Concept

A watermark is used to track the progress of event time and manage late-arriving events.

In this project, the watermark is configured to 30 seconds.

This means that the streaming application allows a certain amount of event-time delay before considering older windows sufficiently complete for state management.

A watermark helps balance two important requirements:

- Handling events that arrive out of order.
- Limiting the amount of state maintained by the streaming application.

A watermark does not guarantee that every late event will be processed. Events arriving too late may not contribute to the final aggregation, depending on the query configuration and execution progress.

## 7.2 Checkpointing

Checkpointing is used to preserve the progress and state of a streaming query.

The checkpoint directory stores information required for recovery, including source progress and stateful processing information.

The main aggregation query uses a checkpoint directory similar to:

```text
./checkpoint/counts_1minute_None_30seconds_None
```

The late-check-in query uses a separate directory:

```text
./checkpoint/late-checkins
```

Using different checkpoint directories is important when running independent streaming queries.

## 7.3 Recovery Experiment

The checkpoint recovery experiment verifies that a streaming query can resume from its saved progress after being restarted, provided that the same compatible checkpoint directory and query configuration are reused.

**Screenshot:**

![Checkpoint Recovery](screenshots/checkpoint_or_recovery.png)

---

# 8. Experiments and Results

## 8.1 Experiment A: Processing-Time Trigger

The first experiment uses a five-second processing-time trigger.

The trigger is configured as follows:

```python
.trigger(processingTime="5 seconds")
```

This configuration requests Spark to start processing micro-batches at approximately five-second intervals.

However, the trigger interval does not mean that every event is processed exactly five seconds after arrival.

If a micro-batch takes longer than five seconds to execute, the next batch may be delayed.

During the experiment, Spark displayed warnings indicating that some batches required more than the configured trigger interval.

For example, the processing times included approximately 14.65 seconds and 15.90 seconds.

This demonstrates that the trigger interval is a scheduling target rather than a guaranteed per-event processing delay.

**Screenshot:**

![Five-Second Trigger](<screenshots/Trigger = 5 secondsb1andb2.png>)

## 8.2 Experiment B: Two-Minute Tumbling Window

The second experiment changes the window duration from one minute to two minutes.

The configuration is:

```python
WINDOW_DURATION = "2 minutes"
SLIDE_DURATION = None
```

A two-minute tumbling window groups events into fixed, non-overlapping intervals.

Each event belongs to one window.

This experiment demonstrates how changing the window duration affects the aggregation results.

**Screenshot:**

![Two-Minute Tumbling Window](screenshots/exp_window_2min.png)

## 8.3 Experiment C: Sliding Window

The third experiment uses a two-minute window with a one-minute slide.

The configuration is:

```python
WINDOW_DURATION = "2 minutes"
SLIDE_DURATION = "1 minute"
```

Unlike tumbling windows, sliding windows can overlap.

An event may therefore contribute to more than one window.

For example, a two-minute window that slides every minute produces overlapping intervals such as:

- 18:59–19:01
- 19:00–19:02
- 19:01–19:03

The experiment confirmed that the same event can contribute to multiple overlapping windows.

**Screenshots:**

![Sliding Window – Batch 1](<screenshots/Sliding Window2Minutes1Minuteb1.png>)

![Sliding Window – Batch 2](<screenshots/Sliding WindowMinutes1Minutebatch2.png>)

## 8.4 Experiment D: Watermark Comparison

Two watermark configurations were studied:

- 30 seconds.
- 2 minutes.

Additional experiments also examined 10-second and 60-second watermarks.

A shorter watermark provides a smaller tolerance for late-arriving events and may allow state to be cleaned up earlier.

A longer watermark provides more time for out-of-order events to arrive, but it can increase the amount of state maintained and delay the finalization of windows.

The results depend on event-time progress, event arrival order, trigger configuration, and output mode.

The comparison demonstrates the trade-off between handling late data and managing streaming state.

**Screenshots:**

![30-Second Watermark](screenshots/exp_watermark_30s.png)

![Two-Minute Watermark](screenshots/exp_watermark_2min.png)

![10-Second Watermark](<screenshots/Watermark Comparison (10 Seconds).png>)

![60-Second Watermark](<screenshots/watermark 60 seconds.png>)

## 8.5 Experiment E: Checkpoint Recovery

The checkpoint experiment tests the recovery behavior of Spark Structured Streaming.

The application uses a persistent checkpoint directory to save its progress.

After restarting the application with the same compatible checkpoint directory, Spark can recover the saved query progress rather than treating the query as a completely new execution.

Each independent query must use its own checkpoint directory.

**Screenshot:**

![Checkpoint Recovery](screenshots/checkpoint_or_recovery.png)

---

# 9. Further Investigation

## 9.1 Processing at Least 100 Events

A producer was used to generate 100 synthetic events.

The events were distributed across three departments:

| Department | Number of Events |
|---|---:|
| Computer Science | 34 |
| Mathematics | 33 |
| Physics | 33 |
| **Total** | **100** |

The Spark application processed the generated events and displayed the aggregation results.

During the experiment, one micro-batch processed 99 records, while another processed one record.

The observed input and processing rates were:

| Metric | Example Observation |
|---|---:|
| Input rate | 4.80 events/second |
| Processing rate | 11.93 events/second |

Another small batch showed different rates because the metrics are calculated for individual micro-batches.

These values should not be interpreted as the overall average throughput of the entire experiment.

**Screenshot:**

![Processing 100 Events](<screenshots/100 Event.png>)

## 9.2 Adding a New Event Type: library-entry

A new event type named `library-entry` was added to the producer.

The application now processes two event types:

- `check-in`
- `library-entry`

The aggregation groups events by:

- Event-time window.
- Event type.
- Department.

The experiment generated 100 events, divided equally between the two event types.

| Event Type | Number of Events |
|---|---:|
| check-in | 50 |
| library-entry | 50 |
| **Total** | **100** |

The results confirmed that Spark can process multiple event types and group them independently.

**Screenshot:**

![Multiple Event Types](screenshots/library-entry.png)

## 9.3 Tumbling and Sliding Window Comparison

Two windowing strategies were compared.

| Property | Tumbling Window | Sliding Window |
|---|---|---|
| Window duration | Fixed | Fixed |
| Slide interval | Equal to window duration | Can be shorter than window duration |
| Overlap | No | Possible |
| Event membership | One window | May belong to multiple windows |

A tumbling window is appropriate when non-overlapping time intervals are required.

A sliding window is useful when the application needs more frequent and overlapping aggregation results.

## 9.4 Out-of-Order Events and Watermarks

The producer generated events with timestamps that were not strictly increasing.

This simulates a real streaming environment in which messages may arrive later than expected.

The application was tested with different watermark durations, including 10 seconds and 60 seconds.

The results illustrate that a larger watermark allows a greater tolerance for late events, while a smaller watermark can finalize windows sooner.

The exact number of accepted or excluded late events depends on the event-time progress and the execution conditions.

## 9.5 Independent Streaming Queries

Two independent Spark streaming queries were configured:

1. The main aggregation query.
2. The late-check-in detection query.

Each query uses a separate checkpoint directory.

This separation prevents the queries from sharing incompatible progress and state information.

## 9.6 Session Windows

A session window groups events according to periods of activity separated by inactivity gaps.

Unlike tumbling and sliding windows, session windows do not have a fixed start and end duration.

In this investigation, a five-minute inactivity gap was considered.

Example:

| Event Time | Result |
|---|---|
| 10:00 | First event |
| 10:02 | Same session |
| 10:06 | Same session |
| 10:15 | New session |

The first three events belong to the same session because the inactivity gaps are shorter than five minutes.

The event at 10:15 starts a new session because the gap from the previous event is greater than five minutes.

Session windows are useful for analyzing user activity, student visits, and other event sequences.

---

# 10. Late Check-in Detection

The project includes an additional streaming query to detect students who check in after 08:15.

The query compares each event timestamp with the campus threshold.

Events occurring after 08:15 are considered late check-ins.

During the experiment, the application detected examples including:

| Student ID | Event Time | Result |
|---|---|---|
| S703 | 08:20 | Late check-in |
| S704 | 08:45 | Late check-in |

This experiment demonstrates how real-time stream processing can be used to monitor student attendance and generate alerts.

**Screenshot:**

![Late Check-in Detection](screenshots/late_checkins.png)

---

# 11. Apache Flink SQL Implementation

## 11.1 Flink Environment

Apache Flink was deployed using Docker.

The environment includes:

- Flink JobManager.
- Flink TaskManager.
- Flink SQL Client.

The Flink SQL Client connects to the JobManager and executes SQL statements.

**Screenshot:**

![Flink Environment](screenshots/flink.png)

## 11.2 Creating the Kafka Table

A Flink SQL table named `campus_events` was created to read events from the Kafka topic.

The table uses the Kafka connector and JSON format.

The event timestamp is initially received as a string.

A computed timestamp field named `event_time` is derived from the original `eventTime` field.

## 11.3 Event-Time and Watermark Definition

The computed field `event_time` is used as the event-time attribute.

The watermark is defined as:

```sql
WATERMARK FOR event_time
AS event_time - INTERVAL '30' SECOND
```

This configuration allows Flink to handle events that arrive out of order within the configured time tolerance.

## 11.4 Tumbling Window Query

A one-minute tumbling window is used to count check-in events by department.

The query uses:

```sql
TUMBLE(
    TABLE campus_events,
    DESCRIPTOR(event_time),
    INTERVAL '1' MINUTE
)
```

The query groups events by department and window boundaries.

The output includes:

- `window_start`
- `window_end`
- `department`
- `count`

The `window_start` and `window_end` fields identify the time interval represented by each aggregation result.

**Screenshot:**

![Flink SQL Results](screenshots/flink_tumbling_window_results.png)

---

# 12. Answers to the Report Questions

## Question 1: What is the role of Kafka compared with Spark or Flink?

Apache Kafka is a distributed event streaming platform. It receives, stores, and distributes events through topics and partitions.

Apache Spark and Apache Flink are stream processing engines. They consume events from Kafka and perform operations such as filtering, transformation, aggregation, and windowing.

Therefore, Kafka is responsible for event transportation and storage, while Spark and Flink are responsible for processing and analyzing the data.

## Question 2: How does Spark Structured Streaming model streaming data?

Spark Structured Streaming represents streaming data as an unbounded table.

New events are continuously added as new rows. Spark executes the query incrementally and updates the result table as new data arrives.

This model allows developers to use familiar DataFrame and SQL operations on streaming data.

## Question 3: What is micro-batch processing? What are its advantages and limitations?

Micro-batch processing divides incoming streaming data into small batches.

Spark processes each batch periodically according to the configured trigger.

Advantages include:

- Efficient distributed processing.
- Fault tolerance through checkpointing.
- Integration with Spark SQL and DataFrames.
- Support for stateful aggregations.

A limitation is that processing latency depends on the trigger interval and the time required to execute each batch.

A five-second trigger does not guarantee that every event will be processed exactly five seconds after arrival.

## Question 4: What is the purpose of `startingOffsets` and `subscribe`?

The `subscribe` option specifies the Kafka topic or topics from which Spark reads data.

The `startingOffsets` option determines the initial Kafka offsets for a new streaming query.

Common values include:

- `earliest`: Start from the earliest available offsets.
- `latest`: Start from the latest offsets.

When a compatible checkpoint is used to recover an existing query, Spark uses the saved progress rather than simply applying the initial starting-offset configuration again.

## Question 5: Why is an explicit schema important?

An explicit schema defines the expected structure and data types of incoming JSON messages.

It provides several advantages:

- Avoids automatic schema inference.
- Makes the expected data structure clear.
- Supports reliable transformations.
- Helps identify invalid or missing values.
- Improves consistency in data processing.

## Question 6: What is the difference between event time and processing time?

Event time is the timestamp indicating when an event actually occurred.

Processing time is the time when the streaming application receives or processes the event.

For example, a student may check in at 08:10, but the event may arrive at Spark at 08:12.

In this case:

- Event time: 08:10.
- Processing time: 08:12.

Event-time processing is important when events arrive late or out of order.

## Question 7: What is a watermark and why is it useful?

A watermark tracks the progress of event time and helps Spark manage late-arriving data.

It provides a threshold for deciding when older event-time windows can be considered sufficiently complete for state management.

Watermarks are useful because they:

- Support out-of-order event processing.
- Limit the amount of state maintained.
- Help determine when windows can be finalized.

However, events arriving too late may not be included in the aggregation.

## Question 8: What is the difference between tumbling, sliding, and session windows?

**Tumbling windows:**

- Have a fixed duration.
- Do not overlap.
- Each event belongs to one window.

**Sliding windows:**

- Have a fixed duration.
- Move forward according to a slide interval.
- Can overlap, allowing an event to belong to multiple windows.

**Session windows:**

- Group events according to periods of activity.
- Are separated by inactivity gaps.
- Do not require a fixed window duration.

## Question 9: What is the purpose of checkpointing?

Checkpointing saves the progress and state of a streaming query.

It allows Spark to recover from failures and continue processing from previously saved progress.

For reliable recovery, the same compatible checkpoint directory must be reused.

Independent streaming queries should use separate checkpoint directories.

## Question 10: What are the main differences between Spark Structured Streaming and Flink?

| Feature | Spark Structured Streaming | Apache Flink |
|---|---|---|
| Processing model | Commonly micro-batch | Continuous stream processing |
| API | DataFrame and SQL | DataStream and SQL |
| Event-time processing | Supported | Strong event-time support |
| Watermarks | Supported | Supported |
| State management | Supported | Supported |
| Main strength | Integration with the Spark ecosystem | Dedicated stream processing capabilities |

Both technologies support fault-tolerant stream processing, event-time operations, and window aggregations.

Their actual performance depends on workload, configuration, and deployment environment.

## Question 11: Which technology is more suitable for this project?

Spark Structured Streaming was suitable for this practical work because it provides a simple integration with Kafka, Python, DataFrames, and SQL operations.

It also provides checkpointing and event-time window processing.

Flink is also a strong choice, especially for applications that require continuous stream processing and detailed event-time control.

The choice depends on the application requirements and operational environment.

---

# 13. Flink SQL Questions

## Question 12: Which field is used as the event-time attribute?

The computed field `event_time` is used as the event-time attribute.

It is derived from the original string field `eventTime` by converting the value into a timestamp.

The original `eventTime` field is not directly used as the event-time attribute because it is initially represented as a string.

## Question 13: What does the watermark definition mean?

The watermark definition is:

```sql
WATERMARK FOR event_time
AS event_time - INTERVAL '30' SECOND
```

It indicates that the watermark trails the event-time value by 30 seconds.

This provides tolerance for out-of-order events and helps Flink determine the progress of event-time windows.

## Question 14: What is the duration of the tumbling window?

The tumbling window duration is one minute.

Each window covers a separate one-minute interval without overlapping the next window.

## Question 15: Why are `window_start` and `window_end` useful?

These fields identify the beginning and end of each aggregation window.

They make the results easier to interpret because each count is associated with a specific time interval.

They are also useful for displaying, comparing, and analyzing time-based results.

---

# 14. Problems Encountered and Solutions

During implementation, several technical problems were encountered.

## 14.1 Kafka Connection

The Spark and Flink applications needed to use the correct Kafka bootstrap server depending on where they were executed.

The host environment used:

```text
localhost:9092
```

Docker containers used the internal service address:

```text
tp05-kafka:9092
```

Using the correct address was necessary to establish communication with Kafka.

## 14.2 Spark Kafka Connector

Spark required the Kafka connector package to communicate with Kafka.

The connector used was:

```text
org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3
```

## 14.3 Processing-Time Trigger Delays

Some micro-batches took longer than the configured five-second trigger interval.

This produced warnings indicating that the processing time exceeded the requested trigger interval.

The result demonstrated that the trigger is not a strict guarantee of event processing latency.

## 14.4 Late-Arriving Events

Events with older timestamps were used to test watermark behavior.

Different watermark durations were tested to understand their effect on late-event handling and state management.

## 14.5 Flink SQL Connection and Table Configuration

The Flink SQL environment required the correct Kafka connector and JSON format dependencies.

The table also needed a valid event-time timestamp field and watermark definition before executing window queries.

These configurations were adjusted to execute the tumbling-window query successfully.

---

# 15. Conclusion

This practical work demonstrated how to build a real-time data processing pipeline using Apache Kafka, Apache Spark Structured Streaming, and Apache Flink.

Kafka was used to receive and distribute campus events. Spark Structured Streaming processed the events using JSON parsing, filtering, event-time windows, watermarks, triggers, and checkpointing.

The experiments demonstrated the differences between tumbling and sliding windows, the impact of watermark duration on late-event handling, and the importance of checkpointing for fault tolerance.

The project also implemented late student check-in detection and processing of multiple event types, including `check-in` and `library-entry`.

Finally, Apache Flink SQL was used to perform event-time tumbling-window aggregations on Kafka data.

Overall, the practical work provided an understanding of the main concepts of distributed stream processing and demonstrated how these technologies can be combined to build reliable real-time applications.

---

# 16. References

1. Apache Spark Documentation – Structured Streaming Programming Guide.  
   https://spark.apache.org/docs/3.5.3/structured-streaming-programming-guide.html

2. Apache Spark Documentation – Kafka Integration Guide.  
   https://spark.apache.org/docs/3.5.3/structured-streaming-kafka-integration.html

3. Apache Flink Documentation – Version 1.20.  
   https://nightlies.apache.org/flink/flink-docs-release-1.20/

4. Apache Kafka Documentation.  
   https://kafka.apache.org/documentation/

5. Apache Spark SQL Functions – Window Operations.  
   https://spark.apache.org/docs/3.5.3/api/python/reference/pyspark.sql/api/pyspark.sql.functions.window.html

---

# Appendix: Screenshot Evidence

The following screenshots document the main implementation steps and experimental results:

| Screenshot | Description |
|---|---|
| `kafka_topic.png` | Kafka topic creation and partitions |
| `producer_output.png` | Python producer execution |
| `spark_output3.png` | Spark streaming output |
| `exp_window_2min.png` | Two-minute tumbling window |
| `Sliding Window2Minutes1Minuteb1.png` | Sliding window, first batch |
| `Sliding WindowMinutes1Minutebatch2.png` | Sliding window, second batch |
| `Trigger = 5 secondsb1andb2.png` | Five-second trigger experiment |
| `exp_watermark_30s.png` | 30-second watermark |
| `exp_watermark_2min.png` | Two-minute watermark |
| `Watermark Comparison (10 Seconds).png` | 10-second watermark experiment |
| `watermark 60 seconds.png` | 60-second watermark experiment |
| `checkpoint_or_recovery.png` | Checkpoint recovery |
| `late_checkins.png` | Late check-in detection |
| `100 Event.png` | Processing 100 events |
| `library-entry.png` | Multiple event types |
| `flink.png` | Flink environment |
| `flink_tumbling_window_results.png` | Flink SQL aggregation results |

**End of Report**
