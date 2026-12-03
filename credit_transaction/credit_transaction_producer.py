from confluent_kafka import Producer
import pandas as pd
import time

producer = Producer({
    'bootstrap.servers' : 'localhost:9092,localhost:9093,localhost:9094',
    'log.connection.close' : False,
    'acks' : 'all'
})

df = pd.read_csv(r'C:\Users\user\Desktop\projectakia_kafka\transactions_enriched.csv')

df.insert(0, 'transaction_id', range(len(df)))

def delivery_report(err, msg):
    if err:
        print(f'Error occured: {err}')
    else:
        print(f'Sent --> key: {msg.key().decode('utf-8')} | Partition: {msg.partition()} | Offset: {msg.offset()}')

i = 0
try:
    while i < len(df):
        row = df.iloc[i]
        transaction_data = df.iloc[i].to_json(force_ascii=False)
        
        producer.produce(
            topic='raw_transaction',
            key = str(row['accountNumber']).encode('utf-8'),                                                            #μηπως να το κάνω int?
            value=transaction_data.encode('utf-8'),
            on_delivery=delivery_report
        )
        producer.poll(0)

        time.sleep(0.3)
        i +=1
except KeyboardInterrupt:
    print('Stopping Producer')
finally:
    producer.flush()