## AWS Kinesis Streams
Focused on ingesting, stores data for 24h by default and up to 7 days optionally.
Streaming data to broader set of destinations, including **Spark** and these linked vis KCL ( Kinesis Client Library). 

## AWS Kinesis Firehose

A fully managed part of AWS Kinesis Streams.
No data storage.
Streaming data to predefined destinations such as Amazon S3, Amazon Redshift, Amazon OpenSearch Service, and **Splunk**. Kinesis Data Firehose also supports any custom HTTP endpoint or HTTP endpoints owned by supported third-party service providers, including Datadog, MongoDB, and New Relic.
[[https://youtu.be/814aUb5n_Fk]]
[[https://github.com/GregLinthicum/Attachments/blob/main/Kinesis.PNG]]
[Kinesis Agent](https://youtu.be/8L3lLSPPxpY?t=1547) watches the source and, eventually pre-processes the data (builds **JSON** file for example)) before putting it into Kinesis Stream or Firehose. 
