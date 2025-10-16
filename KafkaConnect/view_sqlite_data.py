#!/usr/bin/env python3
"""
SQLite Data Viewer
Interactive tool to analyze order data stored in SQLite database
"""

import sqlite3
from datetime import datetime

# SQLite configuration
DB_FILE = 'orders.db'

def connect_to_database():
    """Connect to SQLite database"""
    try:
        conn = sqlite3.connect(DB_FILE)
        conn.row_factory = sqlite3.Row
        return conn
    except Exception as e:
        print(f"❌ Error connecting to database: {e}")
        return None

def get_database_statistics(conn):
    """Get overall statistics from the database"""
    cursor = conn.cursor()
    
    # Total number of orders
    cursor.execute('SELECT COUNT(*) as total FROM orders')
    total_orders = cursor.fetchone()['total']
    
    # Total amount processed
    cursor.execute('SELECT SUM(order_amount) as total_amount FROM orders')
    total_amount = cursor.fetchone()['total_amount'] or 0
    
    # Number of unique users
    cursor.execute('SELECT COUNT(DISTINCT user_id) as unique_users FROM orders')
    unique_users = cursor.fetchone()['unique_users']
    
    # Distribution of order statuses
    cursor.execute('''
        SELECT order_status, COUNT(*) as count, 
               ROUND(SUM(order_amount), 2) as total_amount
        FROM orders 
        GROUP BY order_status
        ORDER BY count DESC
    ''')
    status_distribution = cursor.fetchall()
    
    return {
        'total_orders': total_orders,
        'total_amount': total_amount,
        'unique_users': unique_users,
        'status_distribution': status_distribution
    }

def display_statistics(stats):
    """Display database statistics"""
    print("\n" + "="*80)
    print("📊 DATABASE STATISTICS")
    print("="*80)
    print(f"📦 Total Orders:        {stats['total_orders']}")
    print(f"💰 Total Amount:        ${stats['total_amount']:,.2f}")
    print(f"👥 Unique Users:        {stats['unique_users']}")
    print("\n📈 Order Status Distribution:")
    print("-"*80)
    print(f"{'Status':<15} {'Count':<10} {'Total Amount':<15} {'Percentage'}")
    print("-"*80)
    
    for status in stats['status_distribution']:
        percentage = (status['count'] / stats['total_orders'] * 100) if stats['total_orders'] > 0 else 0
        print(f"{status['order_status']:<15} {status['count']:<10} "
              f"${status['total_amount']:<14,.2f} {percentage:>5.1f}%")
    print("="*80 + "\n")

def view_latest_orders(conn, limit=10):
    """View latest orders"""
    cursor = conn.cursor()
    cursor.execute('''
        SELECT order_id, user_id, order_amount, order_status, timestamp, created_at
        FROM orders
        ORDER BY created_at DESC
        LIMIT ?
    ''', (limit,))
    
    orders = cursor.fetchall()
    
    if not orders:
        print("📭 No orders found in database\n")
        return
    
    print(f"\n📋 Latest {len(orders)} Orders:")
    print("-"*100)
    print(f"{'Order ID':<10} {'User ID':<10} {'Amount':<12} {'Status':<12} {'Timestamp':<25} {'Created At'}")
    print("-"*100)
    
    for order in orders:
        print(f"{order['order_id']:<10} {order['user_id']:<10} "
              f"${order['order_amount']:<11,.2f} {order['order_status']:<12} "
              f"{order['timestamp']:<25} {order['created_at']}")
    print("-"*100 + "\n")

def filter_by_status(conn, status):
    """Filter orders by status"""
    cursor = conn.cursor()
    cursor.execute('''
        SELECT order_id, user_id, order_amount, order_status, timestamp
        FROM orders
        WHERE order_status = ?
        ORDER BY created_at DESC
    ''', (status,))
    
    orders = cursor.fetchall()
    
    if not orders:
        print(f"📭 No orders found with status '{status}'\n")
        return
    
    # Calculate total for this status
    total = sum(order['order_amount'] for order in orders)
    
    print(f"\n🔍 Orders with status '{status}' (Total: {len(orders)}, Amount: ${total:,.2f}):")
    print("-"*100)
    print(f"{'Order ID':<10} {'User ID':<10} {'Amount':<12} {'Timestamp'}")
    print("-"*100)
    
    for order in orders:
        print(f"{order['order_id']:<10} {order['user_id']:<10} "
              f"${order['order_amount']:<11,.2f} {order['timestamp']}")
    print("-"*100 + "\n")

def filter_by_user(conn, user_id):
    """Filter orders by user ID"""
    cursor = conn.cursor()
    cursor.execute('''
        SELECT order_id, user_id, order_amount, order_status, timestamp
        FROM orders
        WHERE user_id = ?
        ORDER BY created_at DESC
    ''', (user_id,))
    
    orders = cursor.fetchall()
    
    if not orders:
        print(f"📭 No orders found for user '{user_id}'\n")
        return
    
    # Calculate total for this user
    total = sum(order['order_amount'] for order in orders)
    
    print(f"\n👤 Orders for user '{user_id}' (Total: {len(orders)}, Amount: ${total:,.2f}):")
    print("-"*100)
    print(f"{'Order ID':<10} {'Amount':<12} {'Status':<12} {'Timestamp'}")
    print("-"*100)
    
    for order in orders:
        print(f"{order['order_id']:<10} ${order['order_amount']:<11,.2f} "
              f"{order['order_status']:<12} {order['timestamp']}")
    print("-"*100 + "\n")

def display_menu():
    """Display interactive menu"""
    print("\n" + "="*80)
    print("📊 INTERACTIVE DATA VIEWER")
    print("="*80)
    print("1. 📊 View Database Statistics")
    print("2. 📋 View Latest Orders")
    print("3. 🔍 Filter by Order Status")
    print("4. 👤 Filter by User ID")
    print("5. 🚪 Exit")
    print("="*80)

def main():
    """Main function"""
    conn = connect_to_database()
    
    if not conn:
        return
    
    print("\n✅ Connected to database successfully!")
    
    while True:
        display_menu()
        choice = input("\nEnter your choice (1-5): ").strip()
        
        if choice == '1':
            stats = get_database_statistics(conn)
            display_statistics(stats)
            
        elif choice == '2':
            limit = input("Enter number of orders to display (default 10): ").strip()
            limit = int(limit) if limit.isdigit() else 10
            view_latest_orders(conn, limit)
            
        elif choice == '3':
            print("\nAvailable statuses: pending, processing, completed, failed")
            status = input("Enter order status: ").strip().lower()
            if status in ['pending', 'processing', 'completed', 'failed']:
                filter_by_status(conn, status)
            else:
                print("❌ Invalid status. Please choose from: pending, processing, completed, failed\n")
                
        elif choice == '4':
            print("\nAvailable users: user_1, user_2, user_3, user_4, user_5")
            user_id = input("Enter user ID: ").strip()
            filter_by_user(conn, user_id)
            
        elif choice == '5':
            print("\n👋 Exiting Data Viewer. Goodbye!")
            break
            
        else:
            print("❌ Invalid choice. Please enter a number between 1-5.\n")
    
    conn.close()
    print("🔚 Database connection closed\n")

if __name__ == "__main__":
    main()
