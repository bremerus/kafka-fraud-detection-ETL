from confluent_kafka import Consumer, Producer
import json
from datetime import datetime
from collections import deque
import math
import pandas as pd

consumer = Consumer({
    'bootstrap.servers' : 'localhost:9092,localhost:9093,localhost:9094',
    'group.id' : 'transaction-group',
    'auto.offset.reset' : 'earliest',
    'log.connection.close' : False
})

alert_producer = Producer({
    'bootstrap.servers' : 'localhost:9092,localhost:9093,localhost:9094',
    'log.connection.close' : False
})

consumer.subscribe(['raw_transaction'])

def harvestein(lat1, long1, lat2, long2):
    R = 6371.0
    phi1 = math.radians(lat1)
    phi2 = math.radians(lat2)
    dphi = math.radians(lat2 - lat1)
    dlamda = math.radians(long2 - long1)

    a = math.sin(dphi / 2)**2 + math.cos(phi1) * math.cos(phi2) * math.sin(dlamda / 2)** 2
    return 2 * R * math.atan2(math.sqrt(a), math.sqrt(1 - a))

user_state = {}
MIN_HISTORY = 3
WINDOW_SIZE = 20
MULTIPIER = 3
MIN_AMOUNT = 150.0

def fraud_detection(transaction: dict):
    fraud_flag = False

    # check for a CVV mismatch
    if transaction.get('cardCVV') != transaction.get('enteredCVV'):

        return True, 'CVV mismatch'
        # check for tricking credit limit 
    elif transaction.get('availableMoney') < transaction.get('transactionAmount'):

        return True, 'Not enough deposit'

    # check for amount spikes (amount > 3 * avg(amount))
    accountNumber = transaction.get('accountNumber')
    if accountNumber not in user_state:
        user_state[accountNumber] = {
            'Recent_Transactions' : deque(maxlen=WINDOW_SIZE),
            'timestamps' : deque(maxlen=2),
            'last_location' : None
        }

    history = user_state[accountNumber]['Recent_Transactions']

    amount = transaction.get('transactionAmount')

    if len(history) >= MIN_HISTORY:
        avg_amount = (sum(history) / len(history))
        if float(amount) > MIN_AMOUNT and float(amount) > MULTIPIER * avg_amount and avg_amount > 0:
            return True, 'Uncommonly big Transaction'
    
    history.append(amount)                                  # pointer to user_state[transaction.get('accountNumber')]['Recent_Transactions'] 

    # check for impossible travel rule
    current_lat = transaction.get('lat')
    current_long = transaction.get('long')
    current_time = datetime.fromisoformat(transaction.get('transactionDateTime'))

    if user_state[accountNumber]['last_location'] is not None:
        distance = harvestein(current_lat, current_long, user_state[accountNumber]['last_location']['lat'], user_state[accountNumber]['last_location']['long'])

        time_diff_hours = (current_time - user_state[accountNumber]['last_location']['time']).total_seconds() / 3600.0

        # we focus on more than 50 km travels
        if distance > 50:
            if time_diff_hours <= 0:
                return True,'Imposible Travel'
            else:
                speed_kmh = distance / time_diff_hours
                if speed_kmh > 900:
                    return True,'Imposible travel'

    user_state[accountNumber]['last_location'] = {
        'lat' : current_lat,
        'long' : current_long,
        'city' : transaction.get('merchantCity'),
        'time' : current_time
    }
    
    #check for more than 3 exchanges in every 10 seconds

    time_history = user_state[accountNumber]['timestamps']

    if len(time_history) >= 2:
        if (current_time - time_history[-2]).total_seconds() <= 10:
            time_history.append(current_time)

            return True, 'Too many transactions in a sort period of time'

    time_history.append(current_time)

    return False, None

def delivery_report(err, msg):
    if err:
        print(f'Error occured: {err}')
    else:
        print(f'Sent --> key: {msg.key().decode('utf-8')} | Partition: {msg.partition()} | Offset: {msg.offset()}')

try:
    while True:
        message = consumer.poll(1.0)

        if message is None:
            continue
        if message.error():
            print(f'Consumer Error: {message.error()}')
            continue

        transaction = json.loads(message.value().decode('utf-8'))

        print(f'Retrieved partition: {message.partition()} | offset: {message.offset()}')

        fraud_flag, reason = fraud_detection(transaction)

        if fraud_flag:
            print(f'Possible Fraud Detected: {transaction.get('transaction_id')} Reason: {reason}')

            alert_payload = {
                'transaction' : transaction,
                'reason' : reason
            }

            alert_producer.produce(
                topic='fraud_alerts',
                key= str(transaction.get('accountNumber')).encode('utf-8'),
                value=json.dumps(alert_payload, ensure_ascii=False).encode('utf-8'),
                on_delivery=delivery_report
            )

except KeyboardInterrupt:
    print('Stopping Consumer')
finally:
    consumer.close()