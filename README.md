# Amazon Cell Phones & Accessories Reviews Sentiment Analysis

## 📌 Project Overview

This project is an end-to-end Big Data, NLP, Data Engineering, and MLOps pipeline built on the Amazon Reviews 2023 dataset. The goal is to analyze customer reviews from the **Cell Phones & Accessories** category and predict sentiment using a fine-tuned DistilBERT model while processing large-scale review data through a scalable data pipeline.

The project demonstrates how modern data engineering and machine learning technologies can be integrated to handle millions of reviews, perform sentiment analysis, track experiments, automate workflows, and visualize business insights.

---

## 🚀 Features

* Large-scale review processing using PySpark
* Real-time data streaming with Kafka
* Sentiment classification using DistilBERT
* Automated workflow orchestration using Airflow
* Experiment tracking and model management using MLflow
* Cloud data warehousing with BigQuery
* Interactive business dashboards using Power BI
* End-to-end MLOps workflow

---

## 🏗️ Architecture

```text
Amazon Reviews Dataset
          │
          ▼
    PySpark ETL
(Data Cleaning & Processing)
          │
          ▼
      Apache Kafka
    (Data Streaming)
          │
          ▼
      Google BigQuery
   (Data Warehouse)
          │
          ▼
     DistilBERT Model
 (Sentiment Prediction)
          │
          ▼
         MLflow
 (Experiment Tracking)
          │
          ▼
       Apache Airflow
 (Workflow Automation)
          │
          ▼
        Power BI
 (Business Dashboard)
```

---

## 📊 Dataset

### Source

Amazon Reviews 2023 Dataset by McAuley Lab

Dataset Website:
[https://amazon-reviews-2023.github.io/](https://amazon-reviews-2023.github.io/)

### Category Used

* Cell Phones & Accessories

### Dataset Size

* Approximately 20.8 Million Reviews

### Sample Fields

* asin
* overall
* reviewText
* reviewTime
* reviewerID
* reviewerName
* style
* summary
* verified

---

## 🛠️ Technology Stack

### Data Engineering

* PySpark
* Apache Kafka
* Google BigQuery
* Apache Airflow

### Machine Learning & NLP

* Python
* Hugging Face Transformers
* DistilBERT
* Scikit-learn

### MLOps

* MLflow

### Visualization

* Power BI

---

## 🔄 Data Pipeline

### 1. Data Ingestion

Raw review data is collected from the Amazon Reviews 2023 dataset.

### 2. Data Processing

PySpark is used for:

* Data cleaning
* Missing value handling
* Feature extraction
* Brand detection
* Data transformation

### 3. Streaming Layer

Processed data is streamed through Kafka producers and consumers for scalable processing.

### 4. Data Storage

Cleaned and processed records are loaded into Google BigQuery for analytics and querying.

### 5. Sentiment Analysis

DistilBERT is fine-tuned on review data to classify customer sentiment.

### 6. Experiment Tracking

MLflow tracks:

* Hyperparameters
* Training runs
* Evaluation metrics
* Model versions

### 7. Workflow Automation

Apache Airflow automates the entire ETL and model pipeline.

### 8. Visualization

Power BI dashboards provide insights into:

* Sentiment distribution
* Product performance
* Brand performance
* Customer review trends

---

## 🤖 Model Details

### Model

DistilBERT

### Training Environment

* Google Colab
* NVIDIA T4 GPU

### Performance

| Metric   | Score  |
| -------- | ------ |
| Accuracy | 85.84% |
| F1 Score | 85.84% |

---

## 📈 Business Insights

The project helps businesses:

* Understand customer sentiment at scale
* Monitor product performance
* Identify customer pain points
* Compare brand sentiment
* Improve customer satisfaction
* Support data-driven decision making

---

## 📂 Project Structure

```text
amazon-sentiment-analysis/
│
├── data/
│   ├── raw/
│   └── processed/
│
├── notebooks/
│   ├── pyspark_etl.ipynb
│   ├── distilbert_training.ipynb
│
├── kafka/
│   ├── producer.py
│   └── consumer.py
│
├── airflow/
│   └── sentiment_pipeline_dag.py
│
├── mlflow/
│   └── experiments/
│
├── powerbi/
│   └── dashboard.pbix
│
├── models/
│   └── distilbert_model/
│
├── requirements.txt
│
└── README.md
```

---

## ⚙️ Installation

### Clone Repository

```bash
git clone https://github.com/your-username/amazon-sentiment-analysis.git

cd amazon-sentiment-analysis
```

### Create Virtual Environment

```bash
python -m venv venv

source venv/bin/activate
```

### Install Dependencies

```bash
pip install -r requirements.txt
```

---

## ▶️ Run Pipeline

### Start Kafka

```bash
zookeeper-server-start.sh config/zookeeper.properties

kafka-server-start.sh config/server.properties
```

### Run Producer

```bash
python producer.py
```

### Run Consumer

```bash
python consumer.py
```

### Train DistilBERT

```bash
python train.py
```

### Start MLflow

```bash
mlflow ui
```

### Run Airflow DAG

```bash
airflow scheduler

airflow webserver
```

---

## 📸 Dashboard Outputs

The Power BI dashboard provides:

* Sentiment Analysis Overview
* Brand-wise Sentiment Distribution
* Review Trends Over Time
* Product Rating Analysis
* Customer Feedback Insights

---

## 🎯 Future Improvements

* Real-time sentiment prediction API
* Multi-language sentiment analysis
* LLM-powered review summarization
* Deployment using Docker and Kubernetes
* Advanced monitoring and alerting

---

## 👨‍💻 Author

**Adesh Chougale**

MCA Student | Data Science & AI Enthusiast

Skills: Python, SQL, PySpark, Kafka, AWS, Machine Learning, NLP, BigQuery, Airflow, MLflow

---

## ⭐ If you found this project useful, please give it a star on GitHub.
