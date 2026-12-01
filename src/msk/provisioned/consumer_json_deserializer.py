# We will be using the aws glue schema registry and use JSON schema.
# pip install aws-glue-schema-registry this module is used as a wrapper 

# we have already created a topic named admin_test_topic as a pre-req and produced messages using JSON schema

# we also use IAM auth here so iam role/user must have privileges

# We turn public access on in MSK cluster and also enable all traffic , especially on port 9198 (for IAM)


from confluent_kafka import Consumer
from aws_schema_registry.jsonschema import JsonSchema
from aws_schema_registry import SchemaRegistryClient,KafkaDeserializer,DataAndSchema
import boto3
from aws_msk_iam_sasl_signer import MSKAuthTokenProvider

def oauth_cb(oauth_config):
    auth_token, expiry_ms = MSKAuthTokenProvider.generate_auth_token('ap-south-1')
    return auth_token, expiry_ms / 1000


def assignment_callback(consumer, partitions):

    '''
    
    callback called on successful assignment of partitions to the consumer, also if we add more consumers 
    to the same group this callback is called to reassign partitions among all consumers in the group.

    '''
    for p in partitions:
        print(f'Assigned to {p.topic}, partition {p.partition}')




client=boto3.client("glue")
topic = "admin_test_topic"
registry_name='awsregistry1'
schema_name='sreejit-schema1'

configuration={}
configuration={}
configuration['bootstrap.servers'] = "b-2-public.cluster1.r4p20i.c3.kafka.ap-south-1.amazonaws.com:9198,b-1-public.cluster1.r4p20i.c3.kafka.ap-south-1.amazonaws.com:9198"
configuration['security.protocol'] = "SASL_SSL"
configuration['sasl.mechanisms'] = "OAUTHBEARER"
configuration['oauth_cb']=oauth_cb
configuration['group.id']="group3sreejit"  # a different value here represents a new consumer group

consumer = Consumer(configuration)



consumer.subscribe([topic],on_assign=assignment_callback)  #this is where the assignment of partitions happens for this consumer instance

#Set subscription to supplied list of topics.


sc_cl=SchemaRegistryClient(client,registry_name)
deserializer=KafkaDeserializer(sc_cl)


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

            des=deserializer.deserialize(topic,msg.value())

            print("actual data is ",des.data)

except KeyboardInterrupt:
    pass

finally:
    consumer.close()

print(consumer)