# Freshmart_Dataset_Panda_Coding

Lovable interactive Dashboard:
https://basket-growth-compass.lovable.app/


# 🛒 FreshMart Supermarkets – Business Analysis Project
### Why Is Our Basket Getting Smaller?

## 📌 Project Overview

FreshMart Supermarkets is a fictional South African grocery retail chain operating 42 stores across Gauteng, Western Cape and KwaZulu-Natal.

This project investigates a business problem facing FreshMart: customer footfall has increased, but revenue growth has remained relatively flat. Management suspects that customers are spending less per shopping visit, resulting in smaller shopping baskets.

As a Business Analyst, my objective is to investigate this concern using data-driven analysis, identify the factors contributing to declining basket value, and provide actionable recommendations to improve business performance.

The project focuses on transforming raw retail data into meaningful business insights that support better operational and commercial decision-making.

## 🎯 Business Problem

FreshMart management has identified three concerning trends:

- Customer footfall has increased by approximately 6% year-on-year.
- Revenue has remained relatively flat or declined slightly.
- Customers appear to be spending less per shopping visit.

The investigation aims to establish:

- Whether the decline in basket value is real.
- Which stores, provinces and store formats are most affected.
- Whether customer shopping behaviour has changed.
- Whether product availability and nearby competitors influence basket value.
- What actions FreshMart can take to improve transaction value and revenue performance.

## 📊 Dataset Overview

The project uses a representative extract of FreshMart's 2025 retail operations.

The dataset consists of three interconnected tables:

| Dataset | Description |
|---|---|
| Transactions | Approximately 64,000 shopping transactions, including basket value, item count, customer information and payment methods. |
| Stores | Information about 42 stores, including province, store format, floor area and nearby competitors. |
| Stockouts | Records of product category stockout events, including affected stores, dates and stockout duration. |

The tables are connected through the `store_id` field.

**Important:** The dataset represents a sample of transactions, not every sale made by FreshMart. Findings are therefore used to identify patterns and compare performance rather than calculate the retailer's exact total turnover.

## 🛠️ Tools & Technologies

The project uses data analytics tools and techniques to investigate the business problem.

- **SQL:** Data extraction, cleaning, aggregation and table joins.
- **Python:** Data analysis, manipulation and statistical investigation.
- **Pandas:** Data cleaning and transformation.
- **Power BI:** Data visualisation and interactive business reporting.
- **Excel:** Data exploration and validation.

## 🔍 Project Methodology

The analysis follows a structured Business Analysis approach.

### 1. Data Exploration and Understanding
- Inspect the available datasets and their structures.
- Understand the relationships between transactions, stores and stockouts.
- Examine data types, distributions and date coverage.
- Identify relevant business metrics.

### 2. Data Cleaning and Preparation
- Identify missing and duplicate records.
- Investigate anomalous transaction values.
- Validate customer loyalty information.
- Check date consistency and data types.
- Create derived analytical fields.
- Document data-quality issues and cleaning decisions.

### 3. SQL Data Analysis
- Join Transactions, Stores and Stockouts.
- Calculate average basket value.
- Analyse transaction volumes and revenue trends.
- Aggregate results by month, store, province and format.
- Compare loyalty and non-loyalty customers.

### 4. Exploratory Data Analysis (EDA)
Investigate patterns across:

- Monthly sales and transaction trends.
- Average basket value.
- Number of items per basket.
- Customer loyalty status.
- Store formats and provinces.
- Payment methods and shopping days.
- Product availability and stockout events.
- Nearby competitor openings.

### 5. Root Cause Analysis
Test competing hypotheses to understand what may be contributing to smaller shopping baskets.

These include:
- Changes in customer shopping behaviour.
- Increased competition.
- Product availability issues.
- Differences between loyalty and non-loyalty shopping patterns.
- Store format and geographical differences.

The analysis distinguishes correlation from evidence that supports a credible explanation.

### 6. Business Recommendations
Translate analytical findings into practical recommendations.

Recommendations consider:
- Expected business impact.
- Implementation effort and cost.
- Responsible stakeholders.
- Risks and limitations.
- Success metrics and ongoing monitoring.

## 📈 Key Business Metrics

The investigation focuses on the following metrics:

| Metric | Description |
|---|---|
| Average Basket Value | Average rand value spent per transaction. |
| Average Items per Basket | Average number of items purchased per transaction. |
| Total Revenue | Sum of sampled basket values. |
| Transaction Volume | Number of transactions recorded. |
| Loyalty Participation | Proportion of transactions made by loyalty members. |
| Average Basket Value by Store | Average transaction value segmented by store. |
| Average Basket Value by Province | Comparison of transaction values across provinces. |

These metrics help determine whether changes in customer spending, transaction mix or store performance explain the business concern.

## 📊 Dashboard

An interactive business intelligence dashboard is intended to communicate the findings to FreshMart management.

The dashboard focuses on:

- Overall retail performance.
- Monthly revenue and transaction trends.
- Average basket value.
- Store and provincial performance.
- Loyalty versus non-loyalty comparisons.
- Stockout and competitor analysis.

The objective is to make complex analytical findings accessible to business stakeholders and support informed decision-making.

## 💡 Expected Business Value

The analysis aims to help FreshMart:

1. Understand the extent of declining basket value.
2. Identify stores and customer segments requiring attention.
3. Understand the potential impact of stockouts and competition.
4. Identify opportunities to improve customer spending per visit.
5. Develop measurable strategies to improve retail performance.

## 📁 Project Structure

```text
FreshMart-Business-Analysis/
│
├── data/
│   ├── Transactions.csv
│   ├── Stores.csv
│   └── Stockouts.csv
│
├── sql/
│   ├── 01_data_exploration.sql
│   ├── 02_data_cleaning.sql
│   ├── 03_table_joins.sql
│   └── 04_business_analysis.sql
│
├── notebooks/
│   └── exploratory_data_analysis.ipynb
│
├── dashboard/
│   └── FreshMart_Dashboard.pbix
│
├── reports/
│   └── business_analysis_report.pdf
│
├── presentation/
│   └── FreshMart_Presentation.pptx
│
└── README.md
```

*The structure above is a suggested organisation for the project.*

## 🚀 Project Status

Project stages:

- [ ] Data exploration and profiling.
- [ ] Data cleaning and quality assessment.
- [ ] SQL table joins and transformations.
- [ ] Exploratory data analysis.
- [ ] Business hypothesis testing.
- [ ] Root cause investigation.
- [ ] Dashboard development.
- [ ] Business recommendations.
- [ ] Final report and presentation.

## 👩‍💻 Author

**Nomvano Princess Malatha**

Data Analyst | Business Analysis | SQL | Python | Power BI



---

*Project developed as part of the BrightLearn Data & AI Academy – Business Analysis Programme.*

