# Kafka Fintech Platform

A production-grade real-time streaming platform built with Apache Kafka.

## Projects Built

### 1. Credit Card Fraud Detection
- Real-time transaction streaming
- Rule-based fraud detection engine
- AI-powered anomaly detection using Isolation Forest
- Fraud alerts fired to dedicated Kafka topic

### 2. Bloomberg Market Data Injection
- Live equity price streaming (AAPL, JPM, GS, XOM, CVX)
- FX rate monitoring (EUR/USD, GBP/USD, USD/JPY, USD/NGN)
- News event streaming with impact scoring
- Risk alert engine for price movements and news events

### 3. Endur ETRM Integration
- Energy trade simulation (Crude Oil, Natural Gas, Power)
- Position monitoring and PnL tracking
- Bloomberg price variance detection
- Unknown counterparty flagging

## Kafka Topics
- credit-card-transactions
- fraud-alerts
- bloomberg-prices
- bloomberg-fx
- bloomberg-news
- risk-alerts
- endur-trades
- endur-positions
- endur-risk

## Tech Stack
- Apache Kafka
- Python
- Docker
- Scikit-learn (Isolation Forest)
- kafka-python

## Architecture
All services communicate through Kafka topics.
Producers publish events, consumers process them in real time.
Built by Olujide Stephen Adesina - Solution Architect
