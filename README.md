# Real-Time Streaming Pipeline

## Overview
A production-style real-time data streaming pipeline using Kafka, Spark Structured Streaming, Redis, and Docker.

## Architecture
Producer → Kafka → Spark Streaming → Redis  
                      ↓  
                   MinIO (optional cold storage)

## How to Run
```bash
docker-compose up --build
