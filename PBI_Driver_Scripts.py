#!/bin/bash
# ======================================================
# 🚀 DRIVER SHELL SCRIPT - Run all Python scripts in sequence
# ======================================================

# --- List of Python scripts ---
PY_SCRIPTS=(
    "BQ_Connection_MRO_Validation.py"
    "BQ_Connection_UITables.py"
    "Historical_Consumption.py"
    "List_of_Materials_with_Planned_Orders.py"
    "Material_Categories.py"
    "Material_Current_Stock_Status.py"
    "Materials_Below_ROPs.py"
    "OPR_OPO_tables.py"
    "Stock_Movement.py"
    "Volume_of_PO_PR_Materials.py"
    "Inventory_KPI.py"
    
)

# --- Python interpreter ---
PYTHON_EXEC=python3

# --- Log directory setup ---
LOG_DIR="Logs_PBI_Driverscript"
mkdir -p "$LOG_DIR"

# --- Master log file for centralized logging ---
MASTER_LOG="$LOG_DIR/run_pipeline_$(date +'%Y%m%d_%H%M%S').log"

# --- Export log path for Python scripts to use ---
export PIPELINE_LOG_FILE="$MASTER_LOG"

# --- Create logger_setup_enhanced.py with IDENTICAL Terminal & File Logging ---
cat > logger_setup_enhanced.py << 'EOF'
# ================================================================
# logger_setup_enhanced.py – IDENTICAL Terminal & File Logging
# ================================================================

import logging
import os
import sys
import pandas as pd
import warnings
from datetime import datetime
from logging.handlers import RotatingFileHandler
import colorama
from colorama import Fore, Style

# Initialize colorama for cross-platform colored output
colorama.init()

# Suppress warnings
warnings.filterwarnings('ignore', category=UserWarning)
warnings.filterwarnings('ignore', category=DeprecationWarning)
warnings.filterwarnings('ignore', category=FutureWarning)

class StreamToLogger:
    """
    Redirect stdout and stderr to logger to capture ALL print() statements
    """
    def __init__(self, logger, log_level=logging.INFO):
        self.logger = logger
        self.log_level = log_level
        self.linebuf = ''

    def write(self, buf):
        for line in buf.rstrip().splitlines():
            # Skip empty lines and color codes
            if line.strip() and not line.startswith('\x1b['):
                self.logger.log(self.log_level, line.rstrip())

    def flush(self):
        pass

class UnifiedFormatter(logging.Formatter):
    """
    Formatter that works for both console (colored) and file (clean)
    """
    
    COLORS = {
        'DEBUG': Fore.CYAN,
        'INFO': Fore.GREEN,
        'WARNING': Fore.YELLOW,
        'ERROR': Fore.RED,
        'CRITICAL': Fore.RED + Style.BRIGHT,
    }
    
    def __init__(self, use_color=True):
        super().__init__(
            fmt="%(asctime)s | %(levelname)-7s | %(message)s",
            datefmt="%H:%M:%S"
        )
        self.use_color = use_color
    
    def format(self, record):
        # Format the message
        formatted_message = super().format(record)
        
        # Add color only for console output
        if self.use_color and record.levelname in self.COLORS:
            return f"{self.COLORS[record.levelname]}{formatted_message}{Style.RESET_ALL}"
        return formatted_message

def get_logger(script_name: str = ""):
    """
    Get a logger with IDENTICAL output in terminal and file
    
    Args:
        script_name: Name of the script for logging identification
    
    Returns:
        Configured logger instance
    """
    # Use script filename if no name provided
    if not script_name:
        script_name = os.path.basename(sys.argv[0]).replace('.py', '')
    
    logger = logging.getLogger(script_name)
    
    # Clear existing handlers to prevent duplicates
    if logger.handlers:
        logger.handlers.clear()

    logger.setLevel(logging.DEBUG)
    logger.propagate = False  # Prevent propagation to root logger
    
    # Get log file from environment or use default
    log_file = os.environ.get("PIPELINE_LOG_FILE", "pipeline_default.log")
    
    # Create logs directory if it doesn't exist
    log_dir = os.path.dirname(log_file)
    if log_dir and not os.path.exists(log_dir):
        os.makedirs(log_dir)

    # ===========================================
    # FILE HANDLER - Logs EVERYTHING (DEBUG+)
    # ===========================================
    try:
        # Rotating file handler (max 10MB per file, keep 5 backup files)
        fh = RotatingFileHandler(
            log_file,
            maxBytes=10*1024*1024,  # 10MB
            backupCount=5,
            encoding='utf-8'
        )
        fh.setLevel(logging.DEBUG)  # Capture ALL levels including DEBUG
        
        # File formatter - CLEAN format (no colors)
        file_formatter = UnifiedFormatter(use_color=False)
        fh.setFormatter(file_formatter)
        logger.addHandler(fh)
    except Exception as e:
        print(f"⚠️  Could not create file handler: {e}")

    # ===========================================
    # CONSOLE HANDLER - Colored output (INFO+)
    # ===========================================
    ch = logging.StreamHandler()
    ch.setLevel(logging.INFO)  # Only show INFO and above in console
    
    # Console formatter - COLORED format
    console_formatter = UnifiedFormatter(use_color=True)
    ch.setFormatter(console_formatter)
    logger.addHandler(ch)

    # ===========================================
    # REDIRECT STDOUT/STDERR TO CAPTURE PRINT()
    # ===========================================
    # Redirect stdout to capture print() statements
    sys.stdout = StreamToLogger(logger, logging.INFO)
    # Redirect stderr to capture error messages
    sys.stderr = StreamToLogger(logger, logging.ERROR)

    return logger

# ===========================================
# ENHANCED LOGGING FUNCTIONS
# ===========================================

def section(logger, title):
    """Create a section header in logs"""
    logger.info("")
    logger.info("=" * 80)
    logger.info(f"📌 {title}")
    logger.info("=" * 80)

def df_info(logger, df: pd.DataFrame, name: str):
    """Log DataFrame information"""
    logger.info(f"✓ Loaded {name}: {len(df):,} rows × {len(df.columns)} columns")
    if logger.level <= logging.DEBUG:
        cols_preview = ', '.join(df.columns[:10])
        if len(df.columns) > 10:
            cols_preview += f" ... +{len(df.columns)-10} more"
        logger.debug(f"   Columns: {cols_preview}")

def warn_dupes(logger, dupes, cols, name):
    """Log duplicate warnings"""
    if not dupes.empty:
        logger.warning(f"⚠️  {name}: Found {len(dupes):,} duplicate rows on keys {cols}")
    return dupes

def log_table_upload(logger, df, table_name, operation="upload"):
    """Log table upload details"""
    logger.info(f"📊 {operation.upper()}: {table_name}")
    logger.info(f"   • Shape: {df.shape[0]:,} rows × {df.shape[1]} columns")
    mem_usage = df.memory_usage(deep=True).sum() / 1024**2
    logger.info(f"   • Memory: {mem_usage:.2f} MB")
    null_cols = df.isnull().sum()
    cols_with_nulls = null_cols[null_cols > 0]
    if len(cols_with_nulls) > 0:
        logger.info(f"   • Columns with nulls: {len(cols_with_nulls)}")

def log_merge_result(logger, df_left, df_right, df_result, merge_cols, operation="merge"):
    """Log merge operation results"""
    logger.info(f"🔗 {operation.upper()} on {merge_cols}")
    logger.info(f"   • Left: {len(df_left):,} → Right: {len(df_right):,} → Result: {len(df_result):,} rows")

def log_filter_result(logger, df_before, df_after, filter_desc):
    """Log filter operation results"""
    removed = len(df_before) - len(df_after)
    logger.info(f"🔍 FILTER: {filter_desc}")
    logger.info(f"   • Before: {len(df_before):,} → After: {len(df_after):,} (removed {removed:,})")

def log_calculation(logger, column_name, description=""):
    """Log calculation operations"""
    logger.info(f"🧮 CALCULATE: {column_name}" + (f" - {description}" if description else ""))

def log_success(logger, message):
    """Log success messages"""
    logger.info(f"✅ {message}")

def log_warning(logger, message):
    """Log warning messages"""
    logger.warning(f"⚠️  {message}")

# ===========================================
# NEW: EXCEPTION HANDLING FUNCTIONS
# ===========================================

def log_exception(logger, message, exc_info=True):
    """
    Log exception with full traceback - USE THIS INSTEAD OF logger.error()
    
    Args:
        logger: Logger instance
        message: Custom error message
        exc_info: Whether to include exception info (default: True)
    """
    logger.exception(f"❌ {message}", exc_info=exc_info)

def safe_execute(logger, operation_name, func, *args, **kwargs):
    """
    Safely execute a function and log any exceptions with full traceback
    
    Args:
        logger: Logger instance
        operation_name: Name of the operation for logging
        func: Function to execute
        *args, **kwargs: Arguments to pass to function
    
    Returns:
        Function result or None if exception occurred
    """
    try:
        result = func(*args, **kwargs)
        logger.info(f"✅ {operation_name} completed successfully")
        return result
    except Exception as e:
        logger.exception(f"❌ {operation_name} failed")
        raise  # Re-raise the exception after logging

def log_dataframe_operation(logger, operation_name, df_before, df_after=None):
    """
    Log DataFrame operation with before/after stats
    
    Args:
        logger: Logger instance
        operation_name: Name of the operation
        df_before: DataFrame before operation
        df_after: DataFrame after operation (optional)
    """
    if df_after is None:
        logger.info(f"📊 {operation_name}: {len(df_before):,} rows")
    else:
        change = len(df_after) - len(df_before)
        change_str = f"+{change}" if change > 0 else str(change)
        logger.info(f"📊 {operation_name}: {len(df_before):,} → {len(df_after):,} rows ({change_str})")

# ===========================================
# MIGRATION HELPER FUNCTIONS
# ===========================================

def migrate_error_to_exception(logger, old_message, e):
    """
    Helper function to migrate from old logger.error() to new logger.exception()
    
    Usage:
        # OLD: logger.error(f"Error message: {e}")
        # NEW: migrate_error_to_exception(logger, "Error message", e)
    """
    logger.exception(f"❌ {old_message}")

# ===========================================
# INITIALIZATION AND CLEANUP
# ===========================================

def initialize_logging():
    """Initialize logging system - call this at the start of your main script"""
    print("🚀 Enhanced logging system initialized")
    print("   • Full traceback capture in log files")
    print("   • Colorized console output")
    print("   • Rotating file handler (10MB max)")
    print("   • Automatic script name detection")

def cleanup_logging():
    """Clean up logging resources - call this at the end of your script"""
    logging.shutdown()
    colorama.deinit()

# Export the main functions for backward compatibility
__all__ = [
    'get_logger', 'section', 'df_info', 'warn_dupes', 'log_table_upload',
    'log_merge_result', 'log_filter_result', 'log_calculation',
    'log_success', 'log_warning', 'log_exception', 'safe_execute',
    'log_dataframe_operation', 'migrate_error_to_exception',
    'initialize_logging', 'cleanup_logging'
]
EOF

echo "✅ Created logger_setup_enhanced.py with IDENTICAL Terminal & File Logging"

echo "=============================================="
echo "🚀 Starting Pipeline Execution"
echo "📅 $(date)"
echo "📁 Log file: $MASTER_LOG"
echo "=============================================="
echo ""

# --- Loop through and run each script ---
for script in "${PY_SCRIPTS[@]}"; do
    echo ""
    echo "=============================================================="
    echo "▶️  STARTING: $script"
    echo "📅  $(date)"
    echo "=============================================================="
    echo ""

    # Run script - let Python centralized logger handle ALL logging
    $PYTHON_EXEC "$script"

    echo ""
    echo "--------------------------------------------------------------"
    
    if [ $? -eq 0 ]; then
        echo "✅ COMPLETED: $script"
    else
        echo "❌ ERROR in: $script"
        echo "⚠️  Check details in $MASTER_LOG"
        echo "--------------------------------------------------------------"
        exit 1
    fi
    echo "--------------------------------------------------------------"
    echo ""
done

echo "=============================================================="
echo "🎉 All scripts executed successfully!"
echo "🕒 Finished at $(date)"
echo "📄 Log saved to: $MASTER_LOG"
echo "=============================================================="
