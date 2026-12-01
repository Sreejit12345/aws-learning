# We will be using the aws glue schema registry and use JSON schema.
# pip install aws-glue-schema-registry this module is used as a wrapper 

# we connect to aws glue schema registry through boto client

# we have already created a topic named admin_test_topic as a pre-req

# we also use IAM auth here so iam role/user must have privileges

# We turn public access on in MSK cluster and also enable all traffic , especially on port 9198 (for IAM)

import boto3
import botocore.exceptions
from aws_schema_registry.jsonschema import JsonSchema
from aws_schema_registry import SchemaRegistryClient,KafkaSerializer,DataAndSchema
import random
from faker import Faker
from confluent_kafka import Producer
import time
from aws_msk_iam_sasl_signer import MSKAuthTokenProvider

def oauth_cb(oauth_config):
    auth_token, expiry_ms = MSKAuthTokenProvider.generate_auth_token('ap-south-1')
    return auth_token, expiry_ms / 1000


client=boto3.client("glue")
registry_name='awsregistry1'
schema_name='sreejit-schema1'
topic='admin_test_topic'

configuration={}
configuration['bootstrap.servers'] = "b-2-public.cluster1.r4p20i.c3.kafka.ap-south-1.amazonaws.com:9198,b-1-public.cluster1.r4p20i.c3.kafka.ap-south-1.amazonaws.com:9198"
configuration['security.protocol'] = "SASL_SSL"
configuration['sasl.mechanisms'] = "OAUTHBEARER"
configuration['oauth_cb']=oauth_cb



# creating aws glue schema registry if it does not exist

try:
    response = client.create_registry(
        RegistryName=registry_name,
    )
    print(f"Registry {response['RegistryName']} created..")

    
except botocore.exceptions.ClientError as error:
    if error.response['Error']['Code'] == 'AlreadyExistsException':
        print(f"Registry {registry_name} already exists")


# creating a schema in the aws glue schema registry if it does not exist

try:
    schema_res=client.create_schema(
    RegistryId={
        'RegistryName': registry_name,
    },
    SchemaName=schema_name,
    DataFormat='JSON',
    Compatibility='BACKWARD',
    SchemaDefinition=
        """{
    "$schema": "http://json-schema.org/draft-04/schema#",
    "type": "object",
    "properties": {
        "name": {
        "type": "string"
        },
        "value": {
        "type": "integer"
        }
    },
    "required": [
        "name",
        "value"
    ]
    }"""
    ) # we can pass json get json schema from internet.
    
    print(f"schema {schema_res['SchemaName']} created..")

except botocore.exceptions.ClientError as error:
    if error.response['Error']['Code'] == 'AlreadyExistsException':
        print(f"schema {schema_name} already exists")


schema_res=client.get_schema_version(
       SchemaId={
        'SchemaName': schema_name,
        'RegistryName': registry_name
    },
    SchemaVersionNumber={
        'LatestVersion': True,
    }
)

schema = JsonSchema(schema_res["SchemaDefinition"])



def create_random_message():

    f=Faker()
    msg= {
        "name": f.name(),
        "value": random.randint(1,10000)
    }

    return msg

sc_cl=SchemaRegistryClient(client,registry_name)
serializer=KafkaSerializer(sc_cl)


producer = Producer(configuration)


num_messages=10
msg_count=0

while(msg_count<num_messages):

    message=create_random_message()

    print(f'producing message: {message}')

    val = serializer.serialize(topic, DataAndSchema(message, schema))

    producer.produce(topic, value=val)   #produces message to topic, value must be string or bytes

    producer.flush()   #waits all messages in the Producer queue to be delivered.

    msg_count+=1

    time.sleep(1)







