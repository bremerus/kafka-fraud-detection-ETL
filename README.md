# Real-Time Credit Card Fraud Detection Pipeline

A real-time streaming ETL pipeline built with **Apache Kafka**, **Python**, and **Docker**. Many credit card frauds can be detected using basic transaction details. This repository simulates a real-time transaction stream to detect suspicious activity on the fly and send instant fraud alerts via Discord webhooks.

---

## Architecture

```text
[CSV Dataset] 
      │
      ▼
[Producer: credit_transaction_producer.py]
      │  (Topic: raw_transaction | 3 Partitions, RF=3)
      ▼
[3-Broker Apache Kafka Cluster (Docker)]
      │
      ▼
[Detector Consumer: transaction_detector_consumer.py]
      │  (Topic: fraud_alerts | 1 Partition, RF=3)
      ▼
[Alert Consumer: fraud_discord_notification_consumer.py]
      │  (HTTP POST / Rich Embeds + Rate-Limit Handling)
      ▼
[Discord Channel Alert]
```
<p align="center">
  <img src="https://github.com/user-attachments/assets/b3eef8d8-53f9-4c9e-bd32-7cc40b68d2cb" alt="Discord Fraud Alert" width="343" height="424">
</p>

### Components
* **Kafka Cluster (Docker Compose):** 3 Kafka brokers (`localhost:9092`, `9093`, `9094`) with a `kafka-init` container that automatically provisions topics and partitions on startup.
* **Transaction Producer (`credit_transaction_producer.py`):** Reads transaction records and streams them as JSON events into the `raw_transaction` topic.
* **Fraud Detector (`transaction_detector_consumer.py`):** Consumes `raw_transaction`, applies rule-based validation (e.g., CVV mismatch, insufficient deposit, anomalous transaction rules), and publishes flagged events to `fraud_alerts`.
* **Discord Notifier (`fraud_discord_notification_consumer.py`):** Listens to `fraud_alerts` under an isolated consumer group (`discord-alert-group`) and formats alerts into color-coded Discord Embed cards with automatic `429` rate-limit backoff.

---

## Tech Stack
* **Streaming:** Apache Kafka (3-Broker Cluster)
* **Containerization:** Docker & Docker Compose
* **Language & Libraries:** Python 3.10+, `confluent-kafka`, `requests`, `pandas`
* **Alerting:** Discord Webhooks API

---

## How to Run

### 1. Prerequisites
* [Docker Desktop](https://www.docker.com/products/docker-desktop/) installed and running
* Python 3.9 or higher
* A Discord server with a Webhook URL

### 2. Clone the Repository & Install Dependencies
```bash
git clone https://github.com/bremerus/kafka-fraud-detection-ETL.git
cd kafka-fraud-detection-ETL

# Create and activate a virtual environment
python -m venv venv
# Windows:
venv\Scripts\activate
# macOS/Linux:
source venv/bin/activate

# Install required Python packages
pip install -r requirements.txt
```

### 3. Configure Discord Webhook & Dataset
1. In your Discord server, go to **Channel Settings (⚙️) ➔ Integrations ➔ Webhooks ➔ New Webhook** and copy the Webhook URL.
2. Open `fraud_discord_notification_consumer.py` and replace the placeholder with your URL:
   ```python
   DISCORD_WEBHOOK_URL = "YOUR_DISCORD_WEBHOOK_URL_HERE"
   ```
3. Place your credit card transactions `.csv` dataset in the project directory (or adjust the file path inside `credit_transaction_producer.py`).

### 4. Start the Kafka Cluster
Spin up the 3 Kafka brokers and wait ~15–20 seconds for `kafka-init` to finish creating the topics:
```bash
docker compose up -d
```
*(Optional) Verify topic initialization:*
```bash
docker logs kafka-init
```

### 5. Run the Pipeline
Open **three separate terminals** (with the virtual environment activated in each) and run the services:

**Terminal 1 – Start the Discord Alert Consumer:**
```bash
python fraud_discord_notification_consumer.py
```

**Terminal 2 – Start the Fraud Detector Consumer:**
```bash
python transaction_detector_consumer.py
```

**Terminal 3 – Start Streaming Transactions:**
```bash
python credit_transaction_producer.py
```

As soon as a suspicious transaction is detected, an alert card will appear in your Discord channel.

---

## Stopping the Cluster
To stop and remove the Kafka containers:
```bash
docker compose down
```
