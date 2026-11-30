# https://docs.confluent.io/platform/current/clients/confluent-kafka-python/html/index.html?session_ref=https%3A%2F%2Fwww.google.com%2F&url_ref=https%3A%2F%2Fdocs.confluent.io%2Fkafka-clients%2Fpython%2Fcurrent%2Foverview.html#pythonclient-producer


# to do this we first created a topic "admin_test_topic" with 3 partitions, using admin.py code

# remeber this produces a basic message without any schema, so the consumer must read it as is without any deserializer

# We use IAM auth here, the role/iam user must have below permssion:

'''
{
    "Version": "2012-10-17",
    "Statement": [
        {
            "Effect": "Allow",
            "Action": "kafka-cluster:*",
            "Resource": "*"
        }
    ]
}
'''
# We turn public access on in MSK cluster and also enable all traffic , especially on port 9198 (for IAM)



from confluent_kafka import Producer
import json
import random
import time
from aws_msk_iam_sasl_signer import MSKAuthTokenProvider

def oauth_cb(oauth_config):
    auth_token, expiry_ms = MSKAuthTokenProvider.generate_auth_token('ap-south-1')
    return auth_token, expiry_ms / 1000




def create_random_message():

    sensor_id=random.randint(100,500)
    location=random.choice(['living_room','kitchen','bedroom','bathroom'])
    temperature=random.randint(18,30)
    read_at=int(time.time()*1000)

    message={
        'sensor_id':sensor_id,
        'location':location,
        'temperature':temperature,
        'read_at':read_at
    }

    return message

def on_delivery_callback(err, event):

    '''
    This is called once for each message produced to indicate delivery result.
    '''

    if err:
        print(f'Produce to topic {event.topic()} failed for event: {event.key()}')
    else:
        val = event.value().decode('utf8')
        print(f'{val} sent to partition {event.partition()}.')


configuration={}


configuration['bootstrap.servers'] = "b-2-public.cluster1.r4p20i.c3.kafka.ap-south-1.amazonaws.com:9198,b-1-public.cluster1.r4p20i.c3.kafka.ap-south-1.amazonaws.com:9198"
configuration['security.protocol'] = "SASL_SSL"
configuration['sasl.mechanisms'] = "OAUTHBEARER"
configuration['oauth_cb']=oauth_cb


print(configuration)

producer = Producer(configuration)
topic = "admin_test_topic"

num_messages=10
msg_count=0

while(msg_count<num_messages):

    message=create_random_message()

    print(f'producing message: {message}')

    producer.produce(topic, value=json.dumps(message), key=str(message['sensor_id']), on_delivery=on_delivery_callback)   #produces message to topic, value must be string or bytes

    producer.flush()   #waits all messages in the Producer queue to be delivered.

    msg_count+=1

    time.sleep(1)



