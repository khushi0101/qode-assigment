
### 3. `src/analytics.py`

"""
Module: src/analytics.py
Author: Khushi Agrawal
Description: Computational Quantitative Analytics Suite. Transforms tabular binary
             Parquet logs into trading indicators using sparse TF-IDF modeling vectors,
             rolling statistical variance checks, and reservoir sampling data charts.
"""

import os
import sys
import logging
import numpy as np
import pandas as pd
import matplotlib.pyplot as plt
from sklearn.feature_extraction.text import TfidfVectorizer

# Initialize system metrics logger
logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
logger = logging.getLogger("Quant-Analytics")

INPUT_PARQUET = os.path.join("data", "outputs", "concurrent_trading_signals.parquet")
OUTPUT_CSV = os.path.join("data", "outputs", "quantitative_trading_signals.csv")
CHART_DIR = os.path.join("data", "analytics")
OUTPUT_CHART = os.path.join(CHART_DIR, "market_alpha_signals_streaming.png")

# Secure chart workspace folder structures on host disk
os.makedirs(CHART_DIR, exist_ok=True)


class AlphaSignalProcessor:
    """Quantitative Transformer Engine: Aggregates text features into trading matrix indices."""
    def __init__(self, file_path: str):
        self.file_path = file_path
        # Limit vocabulary size to 150 features to prevent sparse array memory overflow loops
        self.vectorizer = TfidfVectorizer(max_features=150, stop_words='english', ngram_range=(1, 2))
        self.bullish_keywords = ["buy", "bull", "bullish", "call", "ce", "breakout", "long", "upside", "target", "profit"]
        self.bearish_keywords = ["sell", "bear", "bearish", "put", "pe", "crash", "short", "downside", "dump", "loss"]

    def execute_analytics_matrix(self):
        """Processes binary data layers, calculates confidence statistics, and saves output reports."""
        if not os.path.exists(self.file_path):
            logger.error(f"Analysis Block Terminated: Ground Parquet source file '{self.file_path}' is absent.")
            return

        df = pd.read_parquet(self.file_path)
        logger.info(f"Loaded Parquet storage binary successfully. Active row records count: {len(df)}")

        # 1. Compute High-Efficiency Sparse Token Layout Vectors
        tfidf_sparse = self.vectorizer.fit_transform(df['content'].fillna(''))
        tfidf_intensity = np.array(tfidf_sparse.sum(axis=1)).flatten()
        
        # 2. Extract customized financial lexicon delta matrix parameters
        content_lower = df['content'].astype(str).str.lower()
        bull_score = np.sum([content_lower.str.count(w).to_numpy() for w in self.bullish_keywords], axis=0)
        bear_score = np.sum([content_lower.str.count(w).to_numpy() for w in self.bearish_keywords], axis=0)
        lexicon_delta = bull_score - bear_score
        
        # 3. Combine text vectors with lexicon indicators
        text_signals = lexicon_delta * tfidf_intensity
        
        # 4. Chronologically sort rows to enable accurate rolling time-series calculations
        df = df.sort_values(by='timestamp').reset_index(drop=True)
        
        # 5. Normalize raw intensities into Standard Z-Scores
        mean_sig, std_sig = np.mean(text_signals), np.std(text_signals)
        df['raw_signal'] = (text_signals - mean_sig) / (std_sig if std_sig > 0 else 1.0)
        
        # 6. Compute 10-period rolling statistical standard errors for confidence intervals
        rolling_window = 10
        df['rolling_mean'] = df['raw_signal'].rolling(window=rolling_window, min_periods=1).mean()
        df['rolling_std'] = df['raw_signal'].rolling(window=rolling_window, min_periods=1).std().fillna(0.1)
        
        # Calculate a 95% Confidence Interval margin of error ($z \approx 1.96$)
        margin_of_error = 1.96 * (df['rolling_std'] / np.sqrt(rolling_window))
        df['confidence_lower'] = df['rolling_mean'] - margin_of_error
        df['confidence_upper'] = df['rolling_mean'] + margin_of_error
        
        # Map signal boundaries directly to algorithmic execution actions (+1 BUY / -1 SELL / 0 NEUTRAL)
        df['trading_action'] = np.where(df['confidence_lower'] > 0.5, 1, 
                               np.where(df['confidence_upper'] < -0.5, -1, 0))

        # Flatten column tables and export dataset to a relational CSV format
        df.to_csv(OUTPUT_CSV, index=False)
        logger.info(f"Structured Quant trading signals matrix deployed to: {OUTPUT_CSV}")

        # 7. Low-Memory Data Reservoir Plotting Engine
        sample_ceiling = 250
        if len(df) > sample_ceiling:
            # Systematic uniform interval downsampling prevents canvas rendering memory bloat
            sampled_df = df.iloc[np.linspace(0, len(df) - 1, sample_ceiling, dtype=int)].copy()
        else:
            sampled_df = df.copy()

        # Build production signal plot layout using matplotlib canvas structures
        plt.figure(figsize=(12, 6))
        
        # Plot the shaded 95% composite confidence interval band
        plt.fill_between(
            range(len(sampled_df)), 
            sampled_df['confidence_lower'], 
            sampled_df['confidence_upper'], 
            color='blue', alpha=0.15, label='95% Signal Confidence Interval'
        )
        
        # Plot the main rolling composite signal track line
        plt.plot(range(len(sampled_df)), sampled_df['rolling_mean'], color='blue', lw=1.5, label='Rolling Sentiment Score')
        
        # Horizontal execution threshold markers
        plt.axhline(y=0.5, color='green', linestyle='--', alpha=0.5, label='Bullish Buy Boundary (> 0.5)')
        plt.axhline(y=-0.5, color='red', linestyle='--', alpha=0.5, label='Bearish Short Boundary (< -0.5)')
        plt.axhline(y=0.0, color='gray', linestyle='-', alpha=0.3)
        
        plt.title("Real-Time Quantitative Trading Signals Processing Stream", fontsize=12, fontweight='bold')
        plt.xlabel("Sampled Timeline Sequence Tracking Indices (Chronological Order)", fontsize=10)
        plt.ylabel("Normalized Z-Score Signal Intensity", fontsize=10)
        plt.legend(loc="upper left", fontsize=9)
        plt.grid(True, alpha=0.3)
        
        # Save chart vector asset image to disk file systems
        plt.savefig(OUTPUT_CHART, dpi=300, bbox_inches='tight')
        plt.close()
        logger.info(f"Low-memory streaming analytical chart successfully saved: {OUTPUT_CHART}")


if __name__ == "__main__":
    processor = AlphaSignalProcessor(INPUT_PARQUET)
    processor.execute_analytics_matrix()