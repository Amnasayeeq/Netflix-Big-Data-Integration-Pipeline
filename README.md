 Netflix Big Data Integration Pipeline
### B142 — Data Integration | Gisma University of Applied Sciences

> **Student:** Amna | **ID:** GH1039590 | **June 2026**

[![Databricks](https://img.shields.io/badge/Platform-Databricks-FF3621?logo=databricks)](https://databricks.com)
[![PySpark](https://img.shields.io/badge/Engine-PySpark%203.x-E25A1C?logo=apache-spark)](https://spark.apache.org)
[![Python](https://img.shields.io/badge/Language-Python%203.10-3776AB?logo=python)](https://python.org)
[![License](https://img.shields.io/badge/License-MIT-green)](LICENSE)

---

##  Project Overview

A production-quality **Apache Spark ETL pipeline** built on **Databricks Community Edition** that analyses the Netflix content catalogue enriched with IMDb, Rotten Tomatoes, and Metacritic ratings.

The pipeline ingests a pre-merged Unity Catalog dataset, applies systematic data cleaning and feature engineering, persists results as a partitioned Delta table, and produces **10 data visualisation charts** from **8 Spark SQL analytical queries**.

**Video Demo:** 
**Dataset:** [Kaggle — netflix-rotten-tomatoes-metacritic-imdb](https://www.kaggle.com/datasets/ashishgup/netflix-rotten-tomatoes-metacritic-imdb)

---

## Repository Structure

```
netflix-data-integration/
│
├── notebooks/
│   └── Explore_workspace_default_netflix_...ipynb   ← Main Databricks notebook
│
├── report/
│   └── Netflix_DataIntegration_Report.docx          ← Full project report
│
├── charts/                                           ← Generated chart PNGs
│   ├── chart1_top_countries.png
│   ├── chart2_movies_vs_tvshows.png
│   ├── chart3_top_genres.png
│   ├── chart4_annual_trend.png
│   ├── chart5_rating_tier.png
│   ├── chart6_imdb_vs_age.png
│   ├── chart7_content_by_decade.png
│   ├── chart8_imdb_histogram.png
│   ├── chart9_genre_bubble.png
│   └── chart10_imdb_by_country.png
│
└── README.md
```

---

## 🏗️ Pipeline Architecture

```
┌──────────────────────────────────────────────────────────┐
│                        EXTRACT                           │
│   Unity Catalog Table:                                   │
│   workspace.default.netflix_rotten_tomatoes_metacritic   │
└────────────────────────┬─────────────────────────────────┘
                         │
┌────────────────────────▼─────────────────────────────────┐
│                       TRANSFORM                          │
│  ① Null Handling  →  fill defaults, drop nullTitle rows  │
│  ② Text Standardise  →  trim(), upper() on key columns   │
│  ③ Feature Engineering  →  6 derived columns             │
│  ④ Spark SQL Analytics  →  8 aggregation queries         │
└────────────────────────┬─────────────────────────────────┘
                         │
┌────────────────────────▼─────────────────────────────────┐
│                         LOAD                             │
│   workspace.default.netflix_gold                         │
│   Partitioned by: Series or Movie                        │
│   Compression: Snappy   Format: Delta/Parquet            │
└────────────────────────┬─────────────────────────────────┘
                         │
┌────────────────────────▼─────────────────────────────────┐
│                    ANALYSE & VISUALISE                   │
│   8 Spark SQL Queries  +  10 matplotlib/seaborn charts   │
└──────────────────────────────────────────────────────────┘
```

---

## 📦 Dataset

| Field | Detail |
|-------|--------|
| **Source** | Kaggle: `ashishgup/netflix-rotten-tomatoes-metacritic-imdb` |
| **Platform** | Loaded from Databricks Unity Catalog |
| **Table** | `workspace.default.netflix_rotten_tomatoes_metacritic_imdb` |
| **Key Columns** | Title, Series or Movie, IMDb Score, IMDb Votes, Genre, Country Availability, View Rating, Runtime, Director, Summary |
| **Content** | Netflix catalogue merged with IMDb, Rotten Tomatoes & Metacritic ratings |

---

## 🔧 How to Run

### Prerequisites
- Databricks workspace with Unity Catalog enabled
- Dataset uploaded as table: `workspace.default.netflix_rotten_tomatoes_metacritic_imdb`
- Cluster with Spark 3.x (Databricks Runtime 13.x or higher recommended)

### Steps

1. **Clone this repository**
   ```bash
   git clone https://github.com/YOUR_USERNAME/netflix-data-integration.git
   ```

2. **Import the notebook into Databricks**
   - Go to your Databricks workspace → Import
   - Upload `notebooks/Explore_workspace_default_netflix_...ipynb`

3. **Attach to a running cluster** (any Databricks cluster with Spark 3.x)

4. **Run All Cells** — the notebook is designed to be run top-to-bottom
   - Part 1: Data Exploration
   - Part 2: Preprocessing & Analysis
   - Part 3: Visualisation & Advanced Analysis

5. **Charts** are saved to `os.getcwd()/` in your Databricks workspace files

---

## Data Preprocessing

| Step | Detail |
|------|--------|
| **Null Filling** | Director → 'Unknown', Genre → 'Unknown', View Rating → 'Not Rated', Country → 'Unknown' |
| **Drop Rows** | Rows where Title is null (primary identifier) |
| **Text Normalise** | `trim()` + `upper()` on Series or Movie; `trim()` on all join-key columns |

### Derived Columns (Feature Engineering)

| Column | Source | Logic |
|--------|--------|-------|
| `primary_genre` | Genre | First item from `split(',')` |
| `primary_country` | Country Availability | First country from `split(',')` |
| `duration_value` | Runtime | Numeric extraction via `regexp_replace('[^0-9]', '')` |
| `rating_tier` | View Rating | Family Friendly / Teen / Adult / Not Rated |
| `summary_length` | Summary | `F.length(col('Summary'))` — proxy for content detail |
| `multi_country` | Country Availability | 1 if contains `,` else 0 |

---

## Spark SQL Queries

| # | Query | Key Finding |
|---|-------|-------------|
| 1 | Top 15 Countries by Content Volume | US, India, UK lead |
| 2 | Top 20 Genres by Title Count | Drama dominates; Docs score highest IMDb |
| 3 | Rating Tier × Content Type | TV-MA is most common rating |
| 4 | Annual Content Trend 2000–2023 | Peak 2019, plateau post-2020 |
| 5 | Top Directors (min 3 titles, avg IMDb) | High quality niche directors emerge |
| 6 | Content by Decade | Explosive growth post-2010 |
| 7 | IMDb Score by Rating Tier | Adult content has widest score range |
| 8 | Multi-Country vs Single-Country | Multi-country titles avg slightly higher IMDb |

---

## Visualisations

All 10 charts are **generated by the code** using `matplotlib` and `seaborn`. No static images are hardcoded.

| Chart | Type | Insight |
|-------|------|---------|
| 1 — Top 15 Countries | Horizontal Bar | US content dominates volume |
| 2 — Movies vs TV per Country | Grouped Bar | India skews heavily to movies |
| 3 — Top 15 Genres + IMDb | Horizontal Bar (RdYlGn) | Drama leads; Docs score highest |
| 4 — Annual Trend 2000–2023 | Dual Line + Fill | TV growth outpaced movies 2017–2020 |
| 5 — Rating Tier by Type | Stacked Bar | Adult rating is the largest segment |
| 6 — IMDb Score vs Age | Scatter + Trend | Slight positive correlation (survivorship) |
| 7 — Content by Decade | Stacked Bar | Post-2010 explosion in content |
| 8 — IMDb Score Distribution | Histogram | Mean ~6.5; positive skew |
| 9 — Genre Bubble Chart | Bubble Scatter | Drama/Comedy dominate; coolwarm TV ratio |
| 10 — Avg IMDb by Country | Horizontal Bar (Viridis) | Quality varies significantly by origin |

---

## Challenges & Solutions

### 1. DBFS Root Disabled
**Problem:** `[DBFS_DISABLED]` error when trying to write to `dbfs:/FileStore/`  
**Solution:** Used Unity Catalog `.saveAsTable()` instead of DBFS writes. Charts saved to `os.getcwd()`.

### 2. Spaces in Column Names  
**Problem:** Columns like `IMDb Score`, `Series or Movie` cause syntax errors in PySpark and Spark SQL  
**Solution:** Backtick escaping applied consistently — `` `IMDb Score` `` in SQL; `col("`IMDb Score`")` in DataFrame API.

### 3. Multi-Valued Comma Fields  
**Problem:** Genre and Country columns hold multiple comma-separated values — naive GROUP BY fragments results  
**Solution:** `primary_genre` = first element for grouping; `split() + explode()` for full tag-level analysis.

### 4. NameError Variable Ordering  
**Problem:** Variables like `yearly_pd`, `decade_pd` referenced in visualisation cells before definition  
**Solution:** All SQL queries and `.toPandas()` conversions moved to a single cell before the chart section.

---

## Key Technologies

| Technology | Version | Purpose |
|-----------|---------|---------|
| Apache Spark (PySpark) | 3.x | Distributed data processing |
| Databricks Community Edition | Latest | Managed Spark runtime + Unity Catalog |
| Delta Lake | Latest | Partitioned gold layer storage |
| Matplotlib | 3.x | Chart generation |
| Seaborn | 0.12+ | Statistical visualisation |
| NumPy / Pandas | Latest | Spark-to-Pandas conversion for plotting |

---

## References

1. Apache Software Foundation. (2024). *PySpark 3.5.x API*. https://spark.apache.org/docs/latest/api/python
2. Databricks. (2024). *Unity Catalog overview*. https://docs.databricks.com/en/data-governance/unity-catalog
3. Databricks. (2023). *Adaptive Query Execution*. https://docs.databricks.com/en/optimizations/aqe.html
4. Kaggle. (2023). *Netflix, Rotten Tomatoes, Metacritic, IMDb — ashishgup*. https://www.kaggle.com/datasets/ashishgup/netflix-rotten-tomatoes-metacritic-imdb
5. Zaharia, M. et al. (2012). *Resilient Distributed Datasets*. NSDI '12.
6. Hunter, J. D. (2007). *Matplotlib: A 2D Graphics Environment*. Computing in Science & Engineering, 9(3), 90–95.
7. Waskom, M. (2021). *Seaborn: Statistical Data Visualization*. JOSS, 6(60), 3021.

---

## 📄 License

This project is submitted as part of the B142 Data Integration module at Gisma University of Applied Sciences. All code is original work by the student.

---

*Generated as part of B142 Individual Project — Data Integration, Gisma University, June 2026*
