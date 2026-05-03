import mysql.connector
import random
import uuid
from faker import Faker
from datetime import datetime, timedelta

fake = Faker('pt_BR')  # Brazilian locale to match Olist dataset

# Daily volume ranges by day of week (matching Kaggle historical pattern)
# DAYOFWEEK in MySQL: 1=Sunday, 2=Monday, ..., 7=Saturday
DAILY_VOLUME = {
    0: (100, 250),  # Monday    (lowest)
    1: (115, 265),  # Tuesday
    2: (150, 300),  # Wednesday (peak)
    3: (145, 295),  # Thursday
    4: (140, 290),  # Friday
    5: (130, 280),  # Saturday
    6: (130, 270),  # Sunday
}

def get_daily_num_orders(execution_date: datetime, seed: int) -> int:
    """Return a seeded random order count based on day of week."""
    day_of_week = execution_date.weekday()  # 0=Monday, 6=Sunday
    low, high = DAILY_VOLUME[day_of_week]
    rng = random.Random(seed)
    return rng.randint(low, high)

def generate_orders(execution_date: str, host: str, port: int,
                    user: str, password: str, database: str, num_orders: int = None):

    seed = int(execution_date.replace('-', ''))
    fake.seed_instance(seed)
    random.seed(seed)

    exec_date = datetime.strptime(execution_date, '%Y-%m-%d')

    # Use dynamic volume if num_orders not explicitly passed
    if num_orders is None:
        num_orders = get_daily_num_orders(exec_date, seed)

    conn = mysql.connector.connect(
        host=host,
        port=port,
        user=user,
        password=password,
        database=database
    )
    cursor = conn.cursor()

    for _ in range(num_orders):
        # Generate customer
        customer_id = uuid.uuid4().hex
        customer_unique_id = uuid.uuid4().hex
        zip_code = fake.postcode()
        city = fake.city()
        state = fake.estado_sigla()

        cursor.execute("""
            INSERT IGNORE INTO customers 
            (customer_id, customer_unique_id, customer_zip_code_prefix, customer_city, customer_state)
            VALUES (%s, %s, %s, %s, %s)
        """, (customer_id, customer_unique_id, zip_code[:8], city[:100], state[:2]))

        # Generate order
        order_id = uuid.uuid4().hex
        order_status = random.choice(['delivered', 'shipped', 'processing', 'canceled'])
        purchase_time = exec_date + timedelta(hours=random.randint(0, 23), minutes=random.randint(0, 59))
        approved_time = purchase_time + timedelta(hours=random.randint(1, 3))
        delivered_carrier = approved_time + timedelta(days=random.randint(1, 3))
        delivered_customer = delivered_carrier + timedelta(days=random.randint(1, 7))
        estimated_delivery = purchase_time + timedelta(days=random.randint(7, 20))

        cursor.execute("""
            INSERT IGNORE INTO orders
            (order_id, customer_id, order_status, order_purchase_timestamp,
             order_approved_at, order_delivered_carrier_date,
             order_delivered_customer_date, order_estimated_delivery_date)
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
        """, (order_id, customer_id, order_status, purchase_time,
              approved_time, delivered_carrier, delivered_customer, estimated_delivery))

        # Generate order items (1-3 items per order)
        num_items = random.randint(1, 3)

        # Get random existing product and seller
        cursor.execute("SELECT product_id FROM products ORDER BY RAND() LIMIT %s", (num_items,))
        product_ids = [row[0] for row in cursor.fetchall()]

        cursor.execute("SELECT seller_id FROM sellers ORDER BY RAND() LIMIT 1")
        seller_id = cursor.fetchone()[0]

        total_payment = 0
        for i, product_id in enumerate(product_ids, 1):
            price = round(random.uniform(10.0, 500.0), 2)
            freight = round(random.uniform(5.0, 50.0), 2)
            total_payment += price + freight
            shipping_limit = purchase_time + timedelta(days=random.randint(1, 3))

            cursor.execute("""
                INSERT IGNORE INTO order_items
                (order_id, order_item_id, product_id, seller_id, 
                 shipping_limit_date, price, freight_value)
                VALUES (%s, %s, %s, %s, %s, %s, %s)
            """, (order_id, i, product_id, seller_id, shipping_limit, price, freight))

        # Generate payment
        payment_type = random.choice(['credit_card', 'boleto', 'voucher', 'debit_card'])
        installments = random.randint(1, 12) if payment_type == 'credit_card' else 1

        cursor.execute("""
            INSERT IGNORE INTO order_payments
            (order_id, payment_sequential, payment_type, payment_installments, payment_value)
            VALUES (%s, %s, %s, %s, %s)
        """, (order_id, 1, payment_type, installments, round(total_payment, 2)))

        # Generate review
        review_id = uuid.uuid4().hex
        review_score = random.randint(1, 5)
        review_date = delivered_customer + timedelta(days=random.randint(1, 10))
        review_answer = review_date + timedelta(days=random.randint(1, 3))

        cursor.execute("""
            INSERT IGNORE INTO order_reviews
            (review_id, order_id, review_score, review_comment_title,
             review_comment_message, review_creation_date, review_answer_timestamp)
            VALUES (%s, %s, %s, %s, %s, %s, %s)
        """, (review_id, order_id, review_score,
              fake.sentence(nb_words=3)[:100],
              fake.sentence(nb_words=10),
              review_date, review_answer))

    conn.commit()
    cursor.close()
    conn.close()
    print(f"Successfully generated {num_orders} orders for {execution_date}")


if __name__ == "__main__":
    # For testing locally
    generate_orders(
        execution_date='2026-05-03',
        host='localhost',
        port=3306,
        user='oltp_user',
        password='OltpStr0ng@2024!',
        database='oltp_db'
    )