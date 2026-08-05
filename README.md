# 📈 Real-Time Quantitative Trading Signal Processing Pipeline

An end-to-end, high-performance concurrent Web Scraping and Analytics Pipeline engineered to harvest financial commentary from X (formerly Twitter) regarding the Indian stock market (`#nifty50`, `#sensex`, `#intraday`, `#banknifty`). It processes text components sequentially and transforms unstructured market data into clear algorithmic trading signals.

---

## 🏗️ Architecture Blueprint
- **Ingestion Strategy:** A decoupled two-step production workflow. Step 1 drives Chrome natively to extract raw feed cards directly into a flat text verification CSV layer. Step 2 instantly ingests that CSV to apply multilingual script normalization, handle cryptographic hashing, and output an optimized binary storage schema.
- **Deduplication Engine:** Generates unique, memory-efficient 32-byte SHA-256 cryptographic hashes for text body structures to guarantee O(1) duplicate elimination.
- **Storage Tier:** Columns are dictionary-encoded and compressed using Snappy directly into Apache Parquet schemas, optimizing storage and reducing file sizes by up to 75%.
- **Text-to-Signal Engineering:** Merges localized Indian financial sentiment keyword arrays with sparse TF-IDF vectors to generate rolling, Z-score normalized trading indicators bounded by a 95% statistical confidence margin.

---

## ⚡ Environment & Setup Instructions

### Prerequisites
- Operating System: macOS (Optimized for MacBook Pro architecture)
- Python Runtime Environment: Version 3.14 (Via Miniforge/Conda core layers)
- Google Chrome Application: Version 150.0.7871.187 (or modern stable equivalent releases)

### Step 1: Clone Workspace & Activate Environment
```bash
git clone https://github.com
cd quode-assignment

# Activate your assignment environment setup
conda activate quota-env
```

### Step 2: Install Required Libraries
```bash
python -m pip install -r requirements.txt
```

### Step 3: Run the Ingestion Pipeline
1. Open Google Chrome on your Mac, navigate to `x.com`, right click -> **Inspect** -> **Application** -> **Cookies** -> Copy the long string value matching `auth_token`.
2. Open `src/scraper.py` inside VS Code, go to line 31, and paste your active token inside the quotes: `X_AUTH_TOKEN = "your_token_here"`.
3. Run this terminal command to clear out background processes and start scraping:
```bash
pkill -f chromedriver && python src/scraper.py
```

### Step 4: Execute the Quantitative Analytics Engine
Once `concurrent_trading_signals.parquet` compiles inside your `data/outputs/` folder directory, execute the data science processor module to run your analytics:
```bash
python src/analytics.py
```

---

## 📊 Sample Output Data Records
The pipeline transforms messy, unstructured social media content into highly structured, mathematically normalized data arrays:

| Column Name | Data Type | Analytical Description | Example Entry Value |
| :--- | :--- | :--- | :--- |
| **username** | String | The account handle of the publisher | `@NiftyScalper_Pro` |
| **timestamp** | Datetime | Standardized millisecond time indicator | `2026-08-04 09:15:22.102` |
| **content** | String | Cleaned multilingual text body array | `Nifty50 call option breakout target achieved.` |
| **likes / replies** | Int64 | Normalized integer engagement counters | `1420` / `85` |
| **is_bullish / bearish**| Int64 | Boolean lexical classification flags | `1` / `0` |
| **raw_signal** | Float64 | Z-score normalized sentiment alpha signal | `1.4285` |
| **confidence_lower** | Float64 | 95% dynamic standard error lower boundary | `0.6102` |
| **trading_action** | Int64 | Final algorithmic signal output choice mapping | `1` (Strong Buy Execution) |
