# reference :https://github.com/confluentinc/librdkafka/blob/master/CONFIGURATION.md
# https://docs.confluent.io/platform/current/clients/confluent-kafka-python/html/index.html?session_ref=https%3A%2F%2Fwww.google.com%2F&url_ref=https%3A%2F%2Fdocs.confluent.io%2Fkafka-clients%2Fpython%2Fcurrent%2Foverview.html#

# to do this we first created a topic "admin_test_topic" with 3 partitions, using admin.py code, then we produced some data using producer.py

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


from confluent_kafka import Consumer
from aws_msk_iam_sasl_signer import MSKAuthTokenProvider

def oauth_cb(oauth_config):
    auth_token, expiry_ms = MSKAuthTokenProvider.generate_auth_token('ap-south-1')
    return auth_token, expiry_ms / 1000



configuration={}


configuration['bootstrap.servers'] = "b-2-public.cluster1.r4p20i.c3.kafka.ap-south-1.amazonaws.com:9198,b-1-public.cluster1.r4p20i.c3.kafka.ap-south-1.amazonaws.com:9198"
configuration['security.protocol'] = "SASL_SSL"
configuration['sasl.mechanisms'] = "OAUTHBEARER"
configuration['oauth_cb']=oauth_cb
configuration['group.id']="group3sreejit"  # a different value here represents a new consumer group
configuration['auto.offset.reset']="earliest" 
#Kafka auto.offset.reset controls where a consumer starts when no committed offset exists.


print(configuration)



def assignment_callback(consumer, partitions):

    '''
    
    callback called on successful assignment of partitions to the consumer, also if we add more consumers 
    to the same group this callback is called to reassign partitions among all consumers in the group.

    '''
    for p in partitions:
        print(f'Assigned to {p.topic}, partition {p.partition}')



consumer = Consumer(configuration)


topic = "admin_test_topic"
consumer.subscribe([topic],on_assign=assignment_callback)  #this is where the assignment of partitions happens for this consumer instance

#Set subscription to supplied list of topics.


# remember the message reads will be incremental from offsets



'''

In Kafka, each message in a partition has a unique offset, and consumers track which offsets they have read.
By default, Kafka can automatically commit offsets at regular intervals, but applications can also use manual commits to control 
exactly when a message is considered processed.
 When a consumer commits an offset—whether automatically or manually—the offset is stored in Kafka’s internal topic __consumer_offsets 
 for that consumer group. This allows the consumer, even after a crash or restart, 
to resume reading from the correct position in each partition, ensuring no messages are skipped or unnecessarily reprocessed.

'''

try:

    while True:
        msg=consumer.poll(1.0)   #consumer.poll() consumes a single message
        # 1.0 is the maximum time to block waiting for message

        if(msg is None):
            print("Waiting...")

        elif(msg.error()):
            print("ERROR: %s".format(msg.error()))
        
        else:
            print("Consumed event from topic {topic}: key = {key} value = {value}".format(topic=msg.topic(), key=msg.key(), value=msg.value()))
            #consumer.commit(event)

except KeyboardInterrupt:
    pass

finally:
    consumer.close()

print(consumer)