
#!/usr/bin/env python3
"""
CORRECTED Complete Multi-Account TradeLocker Trading Bot with PARALLEL EXECUTION
Handles Discord webhook format signals with lightning-fast parallel processing
- Entry signals: Places LIMIT orders on ALL accounts simultaneously
- Exit signals: Cancels orders OR closes positions on ALL accounts simultaneously
Saves all trade details to SQLite database
"""

# Load environment variables
from dotenv import load_dotenv
load_dotenv('../.env')  # Load from parent directory

from flask import Flask, request, jsonify
from flask_cors import CORS
import sqlite3
import logging
import json
import os
from datetime import datetime
from contextlib import contextmanager
import requests
import time
import pandas as pd
from tradelocker import TLAPI
from concurrent.futures import ThreadPoolExecutor, as_completed
import threading

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s',
    handlers=[
        logging.FileHandler('trading_bot.log'),
        logging.StreamHandler()
    ]
)
logger = logging.getLogger(__name__)

# Initialize Flask app
app = Flask(__name__)
CORS(app)

# Configuration
DB_FILE = os.getenv('DB_FILE', 'trades.db')
PORT = int(os.getenv('FLASK_PORT', '3000'))

# Account Configuration - Add your TradeLocker accounts here
# Load account configuration from environment variables
def load_accounts_from_env():
    """Load trading accounts from environment variables"""
    accounts = []

    # Support for multiple accounts via environment variables
    # Expected format: ACCOUNT_1_NAME, ACCOUNT_1_USERNAME, ACCOUNT_1_PASSWORD, ACCOUNT_1_SERVER
    i = 1
    while True:
        name = os.getenv(f'ACCOUNT_{i}_NAME')
        if not name:
            break

        username = os.getenv(f'ACCOUNT_{i}_USERNAME')
        password = os.getenv(f'ACCOUNT_{i}_PASSWORD')
        server = os.getenv(f'ACCOUNT_{i}_SERVER', 'HEROFX')
        environment = os.getenv(f'ACCOUNT_{i}_ENVIRONMENT', 'https://demo.tradelocker.com')

        if username and password:
            accounts.append({
                "name": name,
                "environment": environment,
                "username": username,
                "password": password,
                "server": server
            })
            logger.info(f"✅ Loaded account config for: {name}")
        else:
            logger.warning(f"⚠️ Incomplete credentials for account {i}, skipping")

        i += 1

    return accounts

# Account Configuration - Load from environment
ACCOUNTS = load_accounts_from_env()

if not ACCOUNTS:
    logger.error("❌ No trading accounts configured! Please set environment variables.")
    logger.error("Expected format: ACCOUNT_1_NAME, ACCOUNT_1_USERNAME, ACCOUNT_1_PASSWORD, etc.")

# Global variables
tl_accounts = {}  # Store TradeLocker API instances
active_accounts = []  # List of successfully connected accounts

def init_database():
    """Initialize SQLite database with trades table including exit fields"""
    try:
        with sqlite3.connect(DB_FILE) as conn:
            conn.execute('''
                CREATE TABLE IF NOT EXISTS trades (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    trade_id TEXT NOT NULL,
                    account_name TEXT NOT NULL,
                    symbol TEXT NOT NULL,
                    side TEXT NOT NULL,
                    lot_size REAL NOT NULL,
                    entry_price REAL NOT NULL,
                    sl_price REAL DEFAULT 0,
                    order_id TEXT,
                    position_id TEXT,
                    status TEXT DEFAULT 'PENDING',
                    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                    metadata TEXT,
                    close_timestamp TIMESTAMP,
                    close_position_id TEXT,
                    close_order_id TEXT,
                    realized_pnl REAL DEFAULT 0,
                    close_method TEXT,
                    UNIQUE(trade_id, account_name)
                )
            ''')

            # Create indexes for faster queries
            conn.execute('''
                CREATE INDEX IF NOT EXISTS idx_trade_id ON trades(trade_id)
            ''')
            conn.execute('''
                CREATE INDEX IF NOT EXISTS idx_account_status ON trades(account_name, status)
            ''')
            conn.execute('''
                CREATE INDEX IF NOT EXISTS idx_status ON trades(status)
            ''')
            conn.execute('''
                CREATE INDEX IF NOT EXISTS idx_symbol_side_lot ON trades(symbol, side, lot_size, status)
            ''')

            conn.commit()
            logger.info("✅ Database initialized successfully")

    except Exception as e:
        logger.error(f"❌ Database initialization failed: {e}")
        raise

@contextmanager
def get_db_connection():
    """Context manager for database connections"""
    conn = sqlite3.connect(DB_FILE)
    conn.row_factory = sqlite3.Row  # Access columns by name
    try:
        yield conn
    finally:
        conn.close()

def save_trade_to_db(trade_id, account_name, symbol, side, lot_size, entry_price, sl_price=0, order_id=None, metadata=None):
    """Save trade information to database"""
    try:
        with get_db_connection() as conn:
            conn.execute('''
                INSERT OR REPLACE INTO trades
                (trade_id, account_name, symbol, side, lot_size, entry_price, sl_price,
                 order_id, status, metadata, updated_at)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, 'PENDING', ?, CURRENT_TIMESTAMP)
            ''', (trade_id, account_name, symbol, side, lot_size, entry_price, sl_price,
                  order_id, json.dumps(metadata) if metadata else None))

            conn.commit()
            logger.info(f"💾 Saved trade {trade_id} to database for {account_name}")

    except Exception as e:
        logger.error(f"❌ Error saving trade to database: {e}")
        raise

def update_trade_status(trade_id, account_name, status, position_id=None, metadata=None):
    """Update trade status in database"""
    try:
        with get_db_connection() as conn:
            if position_id:
                conn.execute('''
                    UPDATE trades
                    SET status = ?, position_id = ?, metadata = ?, updated_at = CURRENT_TIMESTAMP
                    WHERE trade_id = ? AND account_name = ?
                ''', (status, position_id, json.dumps(metadata) if metadata else None, trade_id, account_name))
            else:
                conn.execute('''
                    UPDATE trades
                    SET status = ?, metadata = ?, updated_at = CURRENT_TIMESTAMP
                    WHERE trade_id = ? AND account_name = ?
                ''', (status, json.dumps(metadata) if metadata else None, trade_id, account_name))

            conn.commit()
            logger.info(f"💾 Updated trade {trade_id} status to {status} for {account_name}")

    except Exception as e:
        logger.error(f"❌ Error updating trade status: {e}")

def close_trade_in_db(account_name, symbol, side, lot_size, close_method, position_id=None, order_id=None, realized_pnl=0):
    """Update database when a trade is closed"""
    try:
        with get_db_connection() as conn:
            conn.execute('''
                UPDATE trades
                SET status = 'CLOSED',
                    close_timestamp = CURRENT_TIMESTAMP,
                    close_position_id = ?,
                    close_order_id = ?,
                    realized_pnl = ?,
                    close_method = ?,
                    updated_at = CURRENT_TIMESTAMP
                WHERE account_name = ? AND symbol = ? AND side = ? AND lot_size = ?
                  AND status IN ('PENDING', 'FILLED')
                  AND close_timestamp IS NULL
                ORDER BY created_at DESC
                LIMIT 1
            ''', (position_id, order_id, realized_pnl, close_method, account_name, symbol, side, lot_size))

            if conn.rowcount > 0:
                conn.commit()
                logger.info(f"💾 Closed trade in database: {account_name} {symbol} {side} {lot_size}")
                return True
            else:
                logger.warning(f"⚠️ No matching trade found to close: {account_name} {symbol} {side} {lot_size}")
                return False

    except Exception as e:
        logger.error(f"❌ Error closing trade in database: {e}")
        return False

def initialize_accounts():
    """Initialize all TradeLocker accounts"""
    global tl_accounts, active_accounts

    logger.info("🔐 Initializing TradeLocker Accounts...")
    connection_results = {}

    for account_config in ACCOUNTS:
        account_name = account_config["name"]
        try:
            logger.info(f"Connecting to {account_name}...")

            # Initialize TradeLocker API
            tl_instance = TLAPI(
                environment=account_config["environment"],
                username=account_config["username"],
                password=account_config["password"],
                server=account_config["server"]
            )

            # Test connection
            try:
                accounts_info = tl_instance.get_all_accounts()
                if accounts_info is not None:
                    tl_accounts[account_name] = tl_instance
                    active_accounts.append(account_name)
                    connection_results[account_name] = "✅ CONNECTED"
                    logger.info(f"✅ {account_name} connected successfully")
                else:
                    connection_results[account_name] = "❌ FAILED - No account data"
                    logger.error(f"❌ {account_name} failed - No account data received")

            except Exception as conn_error:
                connection_results[account_name] = f"❌ FAILED - {str(conn_error)}"
                logger.error(f"❌ {account_name} connection test failed: {conn_error}")

        except Exception as e:
            connection_results[account_name] = f"❌ FAILED - {str(e)}"
            logger.error(f"❌ {account_name} initialization failed: {e}")

    # Display connection summary
    print("\n" + "="*60)
    print("📊 ACCOUNT CONNECTION SUMMARY")
    print("="*60)
    for account_config in ACCOUNTS:
        account_name = account_config["name"]
        status = connection_results.get(account_name, "❌ FAILED")
        server = account_config["server"]
        print(f"{account_name:<20} ({server:<15}) - {status}")
    print("="*60)
    print(f"📈 RESULT: {len(active_accounts)}/{len(ACCOUNTS)} accounts connected")
    print("")

    return len(active_accounts) > 0

def determine_signal_type(description):
    """Determine signal type from description"""
    description = description.lower()
    if "buy signal" in description or "🔵 buy signal" in description:
        return "BUY"
    elif "sell signal" in description or "🔴 sell signal" in description:
        return "SELL"
    elif "close signal" in description or "exit signal" in description or "close" in description:
        return "CLOSE"
    else:
        return "UNKNOWN"

def validate_trade_parameters(lot_size, entry_price, trade_id):
    """Validate trade parameters"""
    errors = []

    if not trade_id or trade_id.strip() == "":
        errors.append("Trade ID is required")

    if lot_size <= 0:
        errors.append(f"Invalid lot size: {lot_size}")

    if entry_price <= 0:
        errors.append(f"Invalid entry price: {entry_price}")

    return errors

def validate_exit_parameters(symbol, side, lot_size):
    """Validate exit signal parameters"""
    errors = []

    if not symbol or symbol.strip() == "":
        errors.append("Symbol is required")

    if side not in ["buy", "sell", "BUY", "SELL"]:
        errors.append(f"Invalid side: {side}")

    if lot_size <= 0:
        errors.append(f"Invalid lot size: {lot_size}")

    return errors

def get_auth_token_from_tl_instance(tl_instance):
    """Extract the authentication token from TradeLocker instance"""
    try:
        if hasattr(tl_instance, '_access_token'):
            return tl_instance._access_token
        elif hasattr(tl_instance, 'access_token'):
            return tl_instance.access_token
        elif hasattr(tl_instance, 'token'):
            return tl_instance.token
        else:
            logger.error("Cannot extract auth token from TradeLocker instance")
            return None
    except Exception as e:
        logger.error(f"Error extracting auth token: {e}")
        return None

def get_symbol_from_instrument_id(tl_instance, instrument_id):
    """Get symbol from instrument ID"""
    try:
        instruments = tl_instance.get_all_instruments()

        if instruments is not None and isinstance(instruments, pd.DataFrame):
            matching = instruments[instruments['tradableInstrumentId'] == instrument_id]

            if not matching.empty:
                symbol = matching.iloc[0]['name']
                return symbol

        return None

    except Exception as e:
        logger.error(f"Error mapping instrument ID: {e}")
        return None

def place_limit_order(tl_instance, symbol, side, lot_size, entry_price, sl_price=0):
    """Place a LIMIT order via TradeLocker API"""
    try:
        # Get instrument ID from symbol
        instrument_id = tl_instance.get_instrument_id_from_symbol_name(symbol)
        if not instrument_id:
            raise Exception(f"Symbol {symbol} not found")

        # Prepare order parameters
        order_params = {
            "instrument_id": instrument_id,
            "quantity": lot_size,
            "side": side,
            "price": entry_price,  # This makes it a LIMIT order
            "type_": "limit",      # Explicitly set as limit order
            "validity": "GTC"      # Good Till Cancelled
        }

        # Add stop loss if provided
        if sl_price > 0:
            order_params["stop_loss"] = sl_price
            order_params["stop_loss_type"] = "absolute"

        # Place the order
        order_id = tl_instance.create_order(**order_params)

        if order_id:
            logger.info(f"📤 LIMIT order placed: ID {order_id}")
            return order_id
        else:
            raise Exception("Order placement returned None")

    except Exception as e:
        logger.error(f"❌ Error placing LIMIT order: {e}")
        raise

def cancel_pending_order(tl_instance, order_id):
    """Cancel pending order using TradeLocker instance method - from working original code"""
    try:
        logger.info(f"🚫 Cancelling pending order: ID {order_id}")

        # Use the working method from original code
        success = tl_instance.delete_order(order_id)

        if success:
            logger.info(f"✅ Order cancelled successfully: ID {order_id}")
            return True
        else:
            logger.error(f"❌ Order cancellation failed: ID {order_id}")
            return False

    except Exception as e:
        logger.error(f"❌ Error cancelling order: {e}")
        return False

def close_filled_position(position_id, auth_token):
    """Close filled position using DELETE API method - the tested working method"""
    try:
        logger.info(f"🎯 Closing position: ID {position_id}")

        url = f"https://demo.tradelocker.com/backend-api/trade/positions/{position_id}"

        headers = {
            'accept': 'application/json',
            'content-type': 'application/json',
            'Authorization': f'Bearer {auth_token}',
            'accNum': '1'  # Required header
        }

        response = requests.delete(url, headers=headers, timeout=30)

        logger.info(f"📊 Close Position Response: Status {response.status_code}, Text: {response.text}")

        if response.status_code == 200:
            logger.info(f"✅ Position closed successfully: ID {position_id}")
            return True
        else:
            logger.error(f"❌ Position close failed: Status {response.status_code}")
            return False

    except Exception as e:
        logger.error(f"❌ Error closing position: {e}")
        return False

# PARALLEL EXECUTION FUNCTIONS FOR ENTRY SIGNALS
def execute_entry_signal_for_account_parallel(account_name, symbol, signal_type, trade_id, lot_size, entry_price, sl_price, description):
    """Execute entry signal for a single account - used in parallel execution"""
    try:
        logger.info(f"📤 {account_name}: Placing {signal_type} order...")
        tl = tl_accounts[account_name]

        # Determine order side
        side = "buy" if signal_type == "BUY" else "sell"

        # Place LIMIT order
        order_id = place_limit_order(tl, symbol, side, lot_size, entry_price, sl_price)

        # Save to database
        metadata = {
            "signal_type": signal_type,
            "description": description,
            "entry_timestamp": datetime.now().isoformat()
        }

        save_trade_to_db(
            trade_id=trade_id,
            account_name=account_name,
            symbol=symbol,
            side=side,
            lot_size=lot_size,
            entry_price=entry_price,
            sl_price=sl_price,
            order_id=str(order_id),
            metadata=metadata
        )

        logger.info(f"✅ {account_name}: Order placed successfully (ID: {order_id})")

        return {
            "status": "SUCCESS",
            "order_id": order_id,
            "trade_id": trade_id,
            "message": "LIMIT order placed and saved to database"
        }

    except Exception as e:
        logger.error(f"❌ {account_name}: Order failed - {e}")
        return {
            "status": "FAILED",
            "error": str(e),
            "trade_id": trade_id
        }

# PARALLEL EXECUTION FUNCTIONS FOR EXIT SIGNALS
def execute_exit_signal_for_account_parallel(account_name, symbol, side, lot_size):
    """Execute exit signal for a single account - used in parallel execution"""
    try:
        logger.info(f"🔍 {account_name}: Processing FIXED exit...")
        tl = tl_accounts[account_name]
        auth_token = get_auth_token_from_tl_instance(tl)

        if not auth_token:
            raise Exception("Could not extract auth token")

        # Step 1: Check for and cancel pending orders using FIXED method
        order_cancelled = False
        try:
            # Get all pending orders
            orders = tl.get_all_orders()

            if orders is not None and not orders.empty:
                for _, order in orders.iterrows():
                    # Get symbol from instrument ID
                    order_instrument_id = order['tradableInstrumentId']
                    order_symbol = get_symbol_from_instrument_id(tl, order_instrument_id)
                    order_side = order['side']
                    order_qty = order['qty']

                    # Match criteria: symbol + side + lot size
                    if (order_symbol == symbol and
                        order_side == side and
                        abs(order_qty - lot_size) < 0.001):  # Handle floating point precision

                        logger.info(f"📋 {account_name}: Found matching pending order: {order['id']}")

                        # Cancel the order using FIXED method (TradeLocker instance)
                        if cancel_pending_order(tl, order['id']):
                            # Update database
                            close_trade_in_db(account_name, symbol, side, lot_size,
                                            "ORDER_CANCELLED", order_id=str(order['id']))

                            order_cancelled = True
                            return {
                                "status": "SUCCESS",
                                "action": "ORDER_CANCELLED",
                                "message": f"{symbol} {side.upper()} {lot_size} - Order ID {order['id']} cancelled",
                                "order_id": str(order['id'])
                            }
                        else:
                            raise Exception(f"Failed to cancel order {order['id']}")

        except Exception as order_error:
            logger.warning(f"⚠️ {account_name}: Order processing failed: {order_error}")

        # Step 2: If no order was cancelled, check for and close positions
        if not order_cancelled:
            try:
                # Get all positions
                positions = tl.get_all_positions()

                if positions is not None and not positions.empty:
                    for _, position in positions.iterrows():
                        # Get symbol from instrument ID
                        pos_instrument_id = position['tradableInstrumentId']
                        pos_symbol = get_symbol_from_instrument_id(tl, pos_instrument_id)
                        pos_side = position['side']
                        pos_qty = position['qty']
                        pos_unrealized_pnl = position.get('unrealizedPl', 0)

                        # Match criteria: symbol + side + lot size
                        if (pos_symbol == symbol and
                            pos_side == side and
                            abs(pos_qty - lot_size) < 0.001):  # Handle floating point precision

                            logger.info(f"📍 {account_name}: Found matching position: {position['id']}")

                            # Close the position using working DELETE API
                            if close_filled_position(position['id'], auth_token):
                                # Update database
                                close_trade_in_db(account_name, symbol, side, lot_size,
                                                "POSITION_CLOSED", position_id=str(position['id']),
                                                realized_pnl=pos_unrealized_pnl)

                                return {
                                    "status": "SUCCESS",
                                    "action": "POSITION_CLOSED",
                                    "message": f"{symbol} {side.upper()} {lot_size} - Position ID {position['id']} closed",
                                    "position_id": str(position['id']),
                                    "realized_pnl": pos_unrealized_pnl
                                }
                            else:
                                raise Exception(f"Failed to close position {position['id']}")

                # No matching position found
                return {
                    "status": "NO_POSITION_FOUND",
                    "message": f"No {symbol} {side.upper()} position with lot size {lot_size} found"
                }

            except Exception as position_error:
                logger.error(f"❌ {account_name}: Position processing failed: {position_error}")
                raise position_error

    except Exception as e:
        logger.error(f"❌ {account_name}: Exit processing failed - {e}")
        return {
            "status": "FAILED",
            "error": str(e)
        }

@app.route('/', methods=['GET'])
def health():
    """Health check endpoint"""
    try:
        # Get active trade counts from database
        with get_db_connection() as conn:
            cursor = conn.execute('''
                SELECT account_name, status, COUNT(*) as count
                FROM trades
                GROUP BY account_name, status
            ''')
            trade_stats = {}
            for row in cursor.fetchall():
                account = row['account_name']
                if account not in trade_stats:
                    trade_stats[account] = {}
                trade_stats[account][row['status']] = row['count']

        return jsonify({
            "status": "🟢 TradeLocker Trading Bot - PARALLEL EXECUTION ACTIVE",
            "version": "3.0 - PARALLEL Entry & Exit Signals with Discord Format",
            "timestamp": datetime.now().isoformat(),
            "active_accounts": len(active_accounts),
            "configured_accounts": len(ACCOUNTS),
            "account_names": active_accounts,
            "database_file": DB_FILE,
            "trade_statistics": trade_stats,
            "features": [
                "⚡ PARALLEL order execution",
                "🎯 PARALLEL position closing",
                "💬 Discord webhook format support",
                "💾 SQLite database storage",
                "📊 Multi-account management"
            ]
        }), 200

    except Exception as e:
        return jsonify({
            "status": "🔴 Error",
            "error": str(e),
            "timestamp": datetime.now().isoformat()
        }), 500

@app.route('/trade', methods=['POST'])
def handle_trade_signal():
    """Main endpoint to handle Pine Script signals - both entry and exit with PARALLEL execution"""
    try:
        data = request.json
        logger.info(f"📥 Received signal: {json.dumps(data, indent=2)}")

        if not active_accounts:
            return jsonify({"error": "No active accounts available"}), 500

        # Validate data structure - ORIGINAL DISCORD FORMAT
        if not data or "embeds" not in data or not data["embeds"]:
            return jsonify({"error": "Invalid data structure - missing embeds"}), 400

        embed = data["embeds"][0]
        symbol = embed.get("title", "").strip()
        description = embed.get("description", "").lower()

        if not symbol:
            return jsonify({"error": "Missing symbol in title"}), 400

        # Parse fields - ORIGINAL PARSING LOGIC
        fields = {}
        if "fields" in embed:
            for field in embed["fields"]:
                fields[field["name"]] = field["value"]

        # Determine signal type - ORIGINAL LOGIC
        signal_type = determine_signal_type(description)
        logger.info(f"🎯 Signal Type: {signal_type} for {symbol}")

        # Handle different signal types with PARALLEL execution
        if signal_type in ["BUY", "SELL"]:
            return handle_entry_signal_parallel(symbol, signal_type, fields, description)
        elif signal_type == "CLOSE":
            return handle_exit_signal_parallel(symbol, fields, description)
        else:
            return jsonify({
                "error": f"Signal type '{signal_type}' not supported",
                "message": "Supported: BUY, SELL, CLOSE signals"
            }), 400

    except Exception as e:
        logger.error(f"❌ Error processing signal: {e}")
        return jsonify({"error": str(e)}), 500

def handle_entry_signal_parallel(symbol, signal_type, fields, description):
    """Handle BUY/SELL entry signals with PARALLEL execution - Place LIMIT orders on all accounts simultaneously"""
    try:
        logger.info(f"🚀 Processing {signal_type} ENTRY for {symbol} - PARALLEL EXECUTION")

        # Extract parameters - ORIGINAL PARSING
        trade_id = fields.get("Trade ID", "")
        lot_size = float(fields.get("Lot Size", 0))
        entry_price = float(fields.get("Entry Price", 0))
        sl_price = float(fields.get("SL Price", 0))

        # Validate parameters - ORIGINAL VALIDATION
        validation_errors = validate_trade_parameters(lot_size, entry_price, trade_id)
        if validation_errors:
            return jsonify({
                "error": "Validation failed",
                "validation_errors": validation_errors
            }), 400

        logger.info(f"📊 Order Parameters:")
        logger.info(f"   Trade ID: {trade_id}")
        logger.info(f"   Symbol: {symbol}")
        logger.info(f"   Side: {signal_type}")
        logger.info(f"   Lot Size: {lot_size}")
        logger.info(f"   Entry Price: {entry_price}")
        logger.info(f"   Stop Loss: {sl_price}")

        # PARALLEL EXECUTION - Execute on all active accounts simultaneously
        start_time = time.time()

        with ThreadPoolExecutor(max_workers=len(active_accounts)) as executor:
            # Submit all account tasks simultaneously
            future_to_account = {
                executor.submit(
                    execute_entry_signal_for_account_parallel,
                    account_name, symbol, signal_type, trade_id, lot_size, entry_price, sl_price, description
                ): account_name
                for account_name in active_accounts
            }

            # Collect results as they complete
            account_results = {}
            successful_count = 0
            failed_count = 0

            for future in as_completed(future_to_account):
                account_name = future_to_account[future]
                try:
                    result = future.result()
                    account_results[account_name] = result

                    if result["status"] == "SUCCESS":
                        successful_count += 1
                    else:
                        failed_count += 1

                except Exception as exc:
                    logger.error(f"❌ {account_name}: Thread execution failed - {exc}")
                    account_results[account_name] = {
                        "status": "FAILED",
                        "error": f"Thread execution failed: {exc}",
                        "trade_id": trade_id
                    }
                    failed_count += 1

        end_time = time.time()
        execution_time = round(end_time - start_time, 2)

        # Summary
        logger.info(f"📊⚡ PARALLEL ENTRY completed in {execution_time}s: {successful_count} successful, {failed_count} failed")

        return jsonify({
            "status": "COMPLETED",
            "message": f"⚡ PARALLEL {signal_type} LIMIT orders execution completed",
            "trade_id": trade_id,
            "symbol": symbol,
            "order_type": "LIMIT",
            "side": signal_type,
            "lot_size": lot_size,
            "entry_price": entry_price,
            "sl_price": sl_price,
            "execution_time_seconds": execution_time,
            "summary": {
                "total_accounts": len(active_accounts),
                "successful": successful_count,
                "failed": failed_count
            },
            "account_results": account_results,
            "timestamp": datetime.now().isoformat()
        }), 200

    except ValueError as e:
        logger.error(f"❌ Invalid numeric values: {e}")
        return jsonify({"error": f"Invalid numeric values: {e}"}), 400
    except Exception as e:
        logger.error(f"❌ Error in entry signal handling: {e}")
        return jsonify({"error": str(e)}), 500

def handle_exit_signal_parallel(symbol, fields, description):
    """Handle CLOSE/EXIT signals with PARALLEL execution - Cancel orders OR close positions on all accounts simultaneously"""
    try:
        logger.info(f"🔚 Processing FIXED EXIT signal for {symbol} - PARALLEL EXECUTION")

        # Extract parameters - ORIGINAL PARSING
        side = fields.get("Side", "").lower()
        lot_size = float(fields.get("Lot Size", 0))

        # Validate parameters - ORIGINAL VALIDATION
        validation_errors = validate_exit_parameters(symbol, side, lot_size)
        if validation_errors:
            return jsonify({
                "error": "Exit validation failed",
                "validation_errors": validation_errors
            }), 400

        logger.info(f"📊 Exit Parameters:")
        logger.info(f"   Symbol: {symbol}")
        logger.info(f"   Side: {side.upper()}")
        logger.info(f"   Lot Size: {lot_size}")

        # PARALLEL EXECUTION - Execute on all active accounts simultaneously
        start_time = time.time()

        with ThreadPoolExecutor(max_workers=len(active_accounts)) as executor:
            # Submit all account tasks simultaneously
            future_to_account = {
                executor.submit(
                    execute_exit_signal_for_account_parallel,
                    account_name, symbol, side, lot_size
                ): account_name
                for account_name in active_accounts
            }

            # Collect results as they complete
            account_results = {}
            successful_count = 0
            no_position_count = 0
            failed_count = 0

            for future in as_completed(future_to_account):
                account_name = future_to_account[future]
                try:
                    result = future.result()
                    account_results[account_name] = result

                    if result["status"] == "SUCCESS":
                        successful_count += 1
                    elif result["status"] == "NO_POSITION_FOUND":
                        no_position_count += 1
                    else:
                        failed_count += 1

                except Exception as exc:
                    logger.error(f"❌ {account_name}: Thread execution failed - {exc}")
                    account_results[account_name] = {
                        "status": "FAILED",
                        "error": f"Thread execution failed: {exc}"
                    }
                    failed_count += 1

        end_time = time.time()
        execution_time = round(end_time - start_time, 2)

        # Summary
        logger.info(f"📊⚡ PARALLEL EXIT completed in {execution_time}s: {successful_count} successful, {no_position_count} no position, {failed_count} failed")

        return jsonify({
            "status": "COMPLETED",
            "message": f"⚡ PARALLEL FIXED EXIT signals execution completed for {symbol}",
            "symbol": symbol,
            "side": side.upper(),
            "lot_size": lot_size,
            "execution_time_seconds": execution_time,
            "summary": {
                "total_accounts": len(active_accounts),
                "successful_closes": successful_count,
                "no_position_found": no_position_count,
                "failed": failed_count
            },
            "account_results": account_results,
            "timestamp": datetime.now().isoformat()
        }), 200

    except ValueError as e:
        logger.error(f"❌ Invalid numeric values in exit signal: {e}")
        return jsonify({"error": f"Invalid numeric values: {e}"}), 400
    except Exception as e:
        logger.error(f"❌ Error in exit signal handling: {e}")
        return jsonify({"error": str(e)}), 500

@app.route('/trades', methods=['GET'])
def get_all_trades():
    """Get all trades from database"""
    try:
        with get_db_connection() as conn:
            cursor = conn.execute('''
                SELECT * FROM trades
                ORDER BY created_at DESC
            ''')

            trades = [dict(row) for row in cursor.fetchall()]

            # Parse metadata JSON
            for trade in trades:
                if trade['metadata']:
                    try:
                        trade['metadata'] = json.loads(trade['metadata'])
                    except:
                        pass

            # Group by status for summary
            status_summary = {}
            for trade in trades:
                status = trade['status']
                status_summary[status] = status_summary.get(status, 0) + 1

        return jsonify({
            "status": "SUCCESS",
            "total_trades": len(trades),
            "status_summary": status_summary,
            "trades": trades,
            "timestamp": datetime.now().isoformat()
        }), 200

    except Exception as e:
        logger.error(f"❌ Error fetching trades: {e}")
        return jsonify({"error": str(e)}), 500

@app.route('/trades/<trade_id>', methods=['GET'])
def get_trade_by_id(trade_id):
    """Get specific trade by trade_id"""
    try:
        with get_db_connection() as conn:
            cursor = conn.execute('''
                SELECT * FROM trades WHERE trade_id = ?
                ORDER BY created_at DESC
            ''', (trade_id,))

            trades = [dict(row) for row in cursor.fetchall()]

            # Parse metadata
            for trade in trades:
                if trade['metadata']:
                    try:
                        trade['metadata'] = json.loads(trade['metadata'])
                    except:
                        pass

        if not trades:
            return jsonify({
                "status": "NOT_FOUND",
                "message": f"No trades found for trade_id: {trade_id}"
            }), 404

        return jsonify({
            "status": "SUCCESS",
            "trade_id": trade_id,
            "trades_found": len(trades),
            "trades": trades,
            "timestamp": datetime.now().isoformat()
        }), 200

    except Exception as e:
        logger.error(f"❌ Error fetching trade by ID: {e}")
        return jsonify({"error": str(e)}), 500

@app.route('/test', methods=['GET'])
def test_connections():
    """Test TradeLocker connections for all accounts"""
    try:
        test_results = {}

        for account_name in active_accounts:
            try:
                tl = tl_accounts[account_name]
                accounts = tl.get_all_accounts()
                test_results[account_name] = {
                    "status": "✅ CONNECTED",
                    "account_info": str(accounts) if accounts is not None else "No data"
                }
            except Exception as e:
                test_results[account_name] = {
                    "status": "❌ FAILED",
                    "error": str(e)
                }

        return jsonify({
            "status": "Connection Test Results",
            "active_accounts": len(active_accounts),
            "test_results": test_results,
            "timestamp": datetime.now().isoformat()
        }), 200

    except Exception as e:
        return jsonify({"error": str(e)}), 500

if __name__ == '__main__':
    print("\n" + "="*70)
    print("🚀 STARTING CORRECTED TRADELOCKER BOT WITH PARALLEL EXECUTION")
    print("="*70)

    # Initialize database
    try:
        init_database()
    except Exception as e:
        logger.error(f"❌ Database initialization failed: {e}")
        exit(1)

    # Initialize accounts
    if initialize_accounts():
        logger.info(f"✅ Bot initialized with {len(active_accounts)} active accounts")
        logger.info("📡 Listening for Pine Script signals on port 3000...")
        logger.info("🎯 Supported Signals:")
        logger.info("   • BUY/SELL entry → ⚡ PARALLEL LIMIT orders + database storage")
        logger.info("   • CLOSE/EXIT → ⚡ PARALLEL: Cancel orders OR close positions")
        logger.info("   • 💬 Discord webhook format support maintained")
        logger.info("\n📊 Available Endpoints:")
        logger.info("   POST /trade              - Handle Pine Script signals (PARALLEL execution)")
        logger.info("   GET  /trades             - View all trades in database")
        logger.info("   GET  /trades/<trade_id>  - View specific trade")
        logger.info("   GET  /test               - Test account connections")
        logger.info("   GET  /                   - Health check")
        print("="*70)

        # Start Flask server
        app.run(host='0.0.0.0', port=PORT, debug=False)

    else:
        logger.error("❌ No accounts could be initialized. Please check your credentials.")
        logger.error("Update the ACCOUNTS configuration in the script with your TradeLocker credentials.")
        exit(1)
