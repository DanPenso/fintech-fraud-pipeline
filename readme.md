# 🛡️ Real-Time Financial Fraud Detection Pipeline

An event-driven architecture that detects suspicious financial transactions in real-time using **Kafka (Redpanda)**, **Python**, and **Streamlit**.

## 🚀 Architecture
1.  **Transaction Engine (Producer):** Generates high-velocity synthetic financial data (transactions).
2.  **Message Broker (Redpanda):** Decouples services using an immutable log.
3.  **Risk Engine (Consumer):** Consumes the stream, applies fraud rules (e.g., Amounts > $50k), and persists alerts to PostgreSQL.
4.  **Dashboard:** A Streamlit frontend for real-time monitoring.

## 🛠️ Tech Stack
* **Language:** Python 3.11
* **Streaming:** Apache Kafka Protocol (via Redpanda)
* **Database:** PostgreSQL (running on Docker)
* **Infrastructure:** Docker Compose
* **Visualization:** Streamlit & Plotly

## ⚡ How to Run

### 1. Start the Infrastructure
```bash
docker compose up -d