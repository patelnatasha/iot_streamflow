# iot_streamflow

# 🚀 IoT StreamFlow – Real-Time Ingestion Pipeline with Schema Drift Handling

An end-to-end real-time data engineering project that collects IoT sensor data, streams events through Redpanda, processes incoming records using Python, handles schema changes, and stores structured data in PostgreSQL for analytics and visualization.

## 📌 Project Overview

IoT StreamFlow is a real-time data ingestion and transformation pipeline designed to simulate an IoT data engineering environment.

The project demonstrates how streaming data can be collected, validated, transformed, and stored while handling schema evolution and unexpected changes in incoming data.

It uses Python for ingestion and processing, Redpanda for event streaming, PostgreSQL for persistent storage, and Streamlit for interactive data visualization.

## 🎯 Project Objectives

- Build a real-time IoT data ingestion pipeline.
- Stream sensor events using Redpanda (Kafka-compatible).
- Process and transform incoming JSON records using Python.
- Handle schema evolution and unexpected field changes.
- Store processed data in PostgreSQL.
- Visualize sensor information through a Streamlit dashboard.
- Containerize services using Docker Compose.

## 🛠️ Technology Stack

| Technology | Purpose |
|---|---|
| Python | Data ingestion and processing |
| Redpanda | Real-time event streaming |
| PostgreSQL | Structured data storage |
| Streamlit | Interactive dashboard |
| Docker | Containerization |
| Docker Compose | Multi-container orchestration |
| Open-Meteo API | External weather data source |
| Git & GitHub | Version control and collaboration |

## 🏗️ System Architecture

```text
       IoT / Weather Data Source
                  |
                  v
          Python Producer
                  |
                  v
             Redpanda
          (Kafka Streaming)
                  |
                  v
          Python Consumer
                  |
                  v
        Schema Validation
        & Drift Handling
                  |
                  v
             PostgreSQL
                  |
                  v
          Streamlit Dashboard
                  |
                  v
           Data Visualization
```

## ✨ Key Features

### 1. Real-Time Data Ingestion
- Collects incoming sensor or weather data.
- Produces structured JSON events.
- Publishes events to a streaming platform.

### 2. Event Streaming
- Uses Redpanda as a Kafka-compatible streaming platform.
- Supports communication between producers and consumers.
- Separates data ingestion from downstream processing.

### 3. Schema Drift Handling
- Handles changes in incoming data structures.
- Supports validation of incoming records.
- Allows the pipeline to accommodate evolving data fields and schema versions.

### 4. Data Transformation
- Processes incoming streaming events.
- Validates
