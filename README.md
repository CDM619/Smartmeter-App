\# Smart Meter Monitoring and Anomaly Detection



An end-to-end smart meter monitoring system that processes electricity consumption readings in a streaming pipeline and identifies unusual consumption patterns using Machine Learning.



The project integrates \*\*Apache Kafka, Apache Spark Structured Streaming, Isolation Forest, MySQL and Grafana\*\* to ingest, process, classify and visualize smart meter readings.



\## Project Overview



Traditional meter monitoring systems can make it difficult to identify unusual consumption patterns as data arrives. This project implements a streaming pipeline that continuously processes smart meter readings and flags statistically unusual observations.



A Python producer publishes meter readings to Kafka. Spark consumes these events, applies an Isolation Forest model to detect anomalies, and stores the processed results in MySQL. Grafana provides dashboards for monitoring consumption patterns and detected anomalies.



\## Architecture



```text

&#x20;          Smart Meter Dataset (CSV)

&#x20;                      |

&#x20;                      v

&#x20;            Python Kafka Producer

&#x20;                      |

&#x20;                      v

&#x20;               Apache Kafka

&#x20;            Topic: smartmeter-events

&#x20;                      |

&#x20;                      v

&#x20;         Apache Spark Structured Streaming

&#x20;                      |

&#x20;                      v

&#x20;              Isolation Forest

&#x20;               Anomaly Detection

&#x20;                      |

&#x20;                      v

&#x20;                   MySQL

&#x20;              meter\_readings

&#x20;                      |

&#x20;                      v

&#x20;                   Grafana

&#x20;             Monitoring Dashboard

```



\## Technologies Used



| Technology | Purpose |

|---|---|

| Python | Data production and ML integration |

| Apache Kafka | Real-time event streaming |

| Apache Spark Structured Streaming | Stream processing |

| Scikit-learn | Isolation Forest anomaly detection |

| Pandas | Historical dataset preparation |

| MySQL | Persistent storage of processed readings |

| Grafana | Data visualization and monitoring |

| Docker | Containerized Kafka and Spark services |



\## How the Project Works



\### 1. Data Ingestion



The Python producer reads historical smart meter records from `smart\_meter\_data.csv`.



Each record is converted into JSON and published to the Kafka topic:



`smartmeter-events`



The producer transmits the following information:



\- Timestamp

\- Electricity consumed

\- Temperature

\- Humidity

\- Wind speed

\- Average past consumption



A delay between messages simulates a continuous stream of meter readings.



\### 2. Stream Processing



Apache Spark Structured Streaming subscribes to the Kafka topic and continuously consumes incoming events.



The JSON messages are parsed into structured fields, and the timestamp is converted into an event-time column.



\### 3. Anomaly Detection Using Isolation Forest



The project uses the Isolation Forest algorithm from Scikit-learn.



The model is trained on historical smart meter data using five features:



1\. Electricity consumed

2\. Temperature

3\. Humidity

4\. Wind speed

5\. Average past consumption



Model configuration:



```python

model = IsolationForest(

&#x20;   contamination=0.01,

&#x20;   random\_state=42

)



model.fit(training\_df\[features])

```



\*\*Why Isolation Forest?\*\*



Isolation Forest is an unsupervised anomaly detection algorithm. It does not require pre-labelled examples of normal and anomalous readings for training.



It identifies unusual observations by isolating data points through randomly constructed trees. Observations that are easier to isolate are considered potential anomalies.



Prediction output:



\- `-1`: Anomaly

\- `1`: Normal



The predictions are converted into a binary flag:



\- `1`: Anomaly

\- `0`: Normal



The contamination parameter is configured to 0.01 (1%). This is an estimated proportion used by the model, not proof that every flagged record is a real-world fault or abnormality.



\### 4. MySQL Storage



Spark uses `foreachBatch` to write processed micro-batches into MySQL.



Database: `smartmeter`



Table: `meter\_readings`



The table stores:



\- Timestamp

\- Electricity consumed

\- Temperature

\- Humidity

\- Wind speed

\- Average past consumption

\- Anomaly classification



\### 5. Grafana Dashboard



Grafana connects to MySQL and visualizes the stored readings.



The dashboard includes monitoring panels for:



\- Current power consumption

\- Total anomaly count

\- Peak power consumption

\- Historical electricity consumption

\- Temperature

\- Humidity

\- Wind speed

\- Average past consumption



\## Project Structure



```text

Smartmeter-App/

│

├── smartmeter\_producer.py

├── spark\_processor.py

├── smart\_meter\_data.csv

│

├── docker-compose.yml

├── Dockerfile.smartmeter

├── requirements.txt

│

├── .dockerignore

├── .gitignore

└── README.md

```



\## Setup and Execution



\### Prerequisites



\- Python installed on Windows or Linux

\- Docker Desktop with the Linux container engine running

\- MySQL Server

\- Grafana (optional, for dashboard visualization)



\### 1. Clone the Repository



```bash

git clone https://github.com/CDM619/Smartmeter-App.git

cd Smartmeter-App

```



\### 2. Install Python Dependencies



```bash

pip install -r requirements.txt

```



\### 3. Configure MySQL



Create the database:



```sql

CREATE DATABASE smartmeter;

```



Create the table:



```sql

USE smartmeter;



CREATE TABLE meter\_readings (

&#x20;   id INT AUTO\_INCREMENT PRIMARY KEY,

&#x20;   timestamp DATETIME,

&#x20;   electricity\_consumed DOUBLE,

&#x20;   temperature DOUBLE,

&#x20;   humidity DOUBLE,

&#x20;   wind\_speed DOUBLE,

&#x20;   avg\_past\_consumption DOUBLE,

&#x20;   is\_anomaly TINYINT

);

```



Configure a MySQL application user with permission to insert and read records from this table.



\### 4. Configure Environment Variables



Create a `.env` file in the project root:



```env

MYSQL\_USER=smartmeter\_app

MYSQL\_PASSWORD=your\_mysql\_password

```



The password should be your own MySQL application user's password.



\*\*Never commit `.env` or actual credentials to GitHub.\*\*



The Spark application connects to MySQL through:



`jdbc:mysql://host.docker.internal:3306/smartmeter`



Ensure MySQL is accessible from Docker through this host address.



\### 5. Start Kafka and ZooKeeper



```bash

docker compose up -d zookeeper kafka

```



Create the Kafka topic:



```bash

docker exec -it smartmeter-kafka kafka-topics \\

&#x20; --create \\

&#x20; --topic smartmeter-events \\

&#x20; --bootstrap-server kafka:29092 \\

&#x20; --partitions 3 \\

&#x20; --replication-factor 1

```



\### 6. Start Spark Processing



```bash

docker compose up -d --build spark

```



View Spark logs:



```bash

docker compose logs -f spark

```



Spark loads the historical dataset, trains the Isolation Forest model and starts consuming Kafka events.



\### 7. Run the Python Producer



Open another terminal in the project directory:



```bash

python smartmeter\_producer.py

```



The producer sends meter readings to Kafka, where Spark processes them.



\### 8. Visualize Results in Grafana



Configure a MySQL data source in Grafana:



| Setting | Value |

|---|---|

| Host | `host.docker.internal:3306` |

| Database | `smartmeter` |

| User | `smartmeter\_app` |

| Password | Your MySQL application password |



Create dashboard panels using the `meter\_readings` table to visualize consumption and anomaly classifications.



Grafana is configured separately and is not included as a service in the current Docker Compose file.



\## Results



In one observed database snapshot, the anomaly classification query returned:



| Classification | Records |

|---|---:|

| Normal | 6,903 |

| Anomalies | 70 |

| Total | 6,973 |



The observed anomaly proportion was approximately 1%.



These are observed results from one execution snapshot, not fixed output guaranteed on every run.



\## Important Considerations



\- Isolation Forest identifies statistical outliers; an anomaly does not automatically indicate electricity theft, meter failure or equipment malfunction.

\- The model uses an unsupervised approach and does not currently provide labelled fault classification.

\- The current Kafka configuration uses a single broker and replication factor of one.

\- The Spark consumer uses `startingOffsets=latest`, so it processes new Kafka messages rather than replaying all earlier messages when first started.

\- The current checkpoint directory is inside the Spark container and is not configured as a persistent volume.



\## Future Improvements



\- Add persistent Spark checkpoint storage.

\- Introduce automated model evaluation using labelled anomaly data.

\- Experiment with alternative anomaly detection algorithms.

\- Add alerts for unusual consumption patterns.

\- Containerize MySQL and Grafana within a complete deployment.

\- Improve model monitoring and performance evaluation.



\## Author



\*\*Chetan Deric Misquith\*\*



B.Tech – Computer Science and Engineering (AI \& ML)



GitHub: \[CDM619](https://github.com/CDM619)

