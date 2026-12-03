from confluent_kafka import Consumer
import json
import requests
import time
consumer = Consumer({
    'bootstrap.servers' : 'localhost:9092,localhost:9093,localhost:9094',
    'group.id' : 'discord-alert-group',
    'auto.offset.reset' : 'earliest',
    'log.connection.close' : False
})

consumer.subscribe(['fraud_alerts'])

DISCORD_WEBHOOK_URL = '' #put your discord webhook url here

def send_to_discord(transaction: dict, reason: str):
    embed = {
        'title' : "🚨 Fraud Alert Detected",
        'color' : 15158332,
        'fields' : [
            {'name' : 'Reason', 'value' : f'{reason}', 'inline' : False},
            {'name' : 'Account Number', 'value' : str(transaction.get('accountNumber' or 'N/A')).strip() or 'N/A', 'inline':True},
            {"name": "Amount", "value": f"${transaction.get('transactionAmount' or 0)}", "inline": True},
            {'name': 'Location', 'value': str(transaction.get('merchantCity') or '').strip() or 'Online / Unknown', 'inline': True},
            {"name": "Timestamp", "value": str(transaction.get('transactionDateTime' or 'N/A')).strip() or 'N/A', 'inline': False}
        ]
    }

    payload = {'embeds' : [embed]}
    response = requests.post(DISCORD_WEBHOOK_URL, json=payload)

    if response.status_code == 429:
        retry_after = response.json().get('retry_after', 2)
        print(f'Discord delay auto try after {retry_after} sec ...')
        time.sleep(retry_after)
        requests.post(DISCORD_WEBHOOK_URL, json=payload)
    elif response.status_code != 204:
        print(f"Discord Error {response.status_code}: {response.text}")

try:
    while True:
        message = consumer.poll(1.0)

        if message is None:
            continue
        if message.error():
            print(f'Consumer Error: {message.error()}')
            continue

        alert_data = json.loads(message.value().decode('utf-8'))
        reason = alert_data['reason']
        transaction = alert_data['transaction']

        print(f'Error accountNumber: {transaction['accountNumber']} message: {reason}')

        send_to_discord(transaction= transaction,reason= reason)
except KeyboardInterrupt:
    print('Stopping Discord Consumer')
finally:
    consumer.close()