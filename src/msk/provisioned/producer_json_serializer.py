# We will be using glue schema registry.
# pip install aws-glue-schema-registry this module is used as a wrapper 

# we have already created a topic named arshiatopic1 as a pre-req

import boto3
import botocore.exceptions
from aws_schema_registry.jsonschema import JsonSchema
from aws_schema_registry import SchemaRegistryClient,KafkaSerializer,DataAndSchema
import random
from faker import Faker
from confluent_kafka import Producer
import time


client=boto3.client("glue")
registry_name='awsregistry1'
schema_name='sreejit-schema1'
topic='arshiatopic1'

# creating aws glue schema registry if it does not exist

try:
    response = client.create_registry(
        RegistryName=registry_name,
    )
    print(f"Registry {response['RegistryName']} created..")

    
except botocore.exceptions.ClientError as error:
    if error.response['Error']['Code'] == 'AlreadyExistsException':
        print(f"Registry {registry_name} already exists")


# creating a schema if it does not exist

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
    )
    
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


configuration={}
configuration['bootstrap.servers'] = "localhost:9092"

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







