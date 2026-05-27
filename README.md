# E-commerce Anomaly Monitoring & Fraud Investigation Strategy

## 1. Objective & North Star Metric
* **Business Objective:** I built this framework to reduce fraud and anomaly-related losses (promo abuse, card testing, fake COD orders, and high RTO) while keeping "False Positives" to a minimum so we don't block legitimate customers. The goal is to shift from reactive investigations to an "always-on" proactive monitoring system.
* **North Star Metric:** **Net Fraud Savings (₹)**.

 I chose this because it accounts for the operational cost of the investigation and the financial impact of false positives, giving Finance and Ops the most honest representation of the project's bottom-line value.

## 2. Core Definitions
* **Fraud / Anomaly:** Malicious customer activities including reseller hoarding, fake COD orders, high-ticket return fraud, card testing bots, and promo abuse rings.
* **Loss Proxy:** Defined as "Total Financial Exposure (₹)"- the combined sum of direct refund losses and the net revenue lost to Return-to-Origin (RTO) logistics costs. 
* **Risk Score:** A rule-based, additive scoring engine (0-100 scale) that assigns risk weights to behavioral anomalies (e.g., payment fail counts, device reuse etc.). It categorizes orders into High, Medium, and Low risk bands to determine if an order should be auto-approved, manually verified, or auto-canceled.

## 3. How to Run the ETL End-to-End
To reproduce the data engineering pipeline locally:
1. Make sure all raw data/project data files (e.g., `orders.csv`, `users.csv`) are placed in the `/data/` directory.
2. Run the ETL script located at `/etl/etl_pipeline.py`.
3. The script will automatically load the raw data, clean it, execute the necessary joins, engineer the behavioral features, and calculate the final risk scores for every order.

## 4. Curated Outputs
Running the pipeline generates three curated analytical datasets in `/data/` folder:
* **`fact_orders_enriched.csv`**: The master granular dataset containing individual orders joined with their shipment status and loss proxies.
* **`fact_user_risk_weekly.csv`**: An aggregated tracking table rolling up user behavior to monitor velocity metrics over time.
* **`investigation_queue.csv`**: The operational routing table filtering the enriched data down to only the flagged orders that require human intervention.

## 5. Dashboard Tool & Usage
* **Dataset used:** The dashboard runs on **`final_fraud_dashboard_data.csv`** located in the `/dashboard/` folder.
* **Tool Used:** Microsoft Power BI Desktop.
* **How to Open:**
  1. Navigate to the `/dashboard/` folder.
  2. Open the **`dashboard.pbix`** file in Power BI Desktop to interact with the slicers, charts, and investigation queue.
  3. ***Note:** A static export of all four dashboard views is also available in the same folder as **`dashboard.pdf`** for quick reference.*
