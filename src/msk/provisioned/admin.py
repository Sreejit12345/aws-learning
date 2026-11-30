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


from confluent_kafka.admin import AdminClient,NewTopic,ConfigResource

from aws_msk_iam_sasl_signer import MSKAuthTokenProvider

def oauth_cb(oauth_config):
    auth_token, expiry_ms = MSKAuthTokenProvider.generate_auth_token('ap-south-1')
    return auth_token, expiry_ms / 1000


# remeber all thr admin apis are aysnc and returns a future object which can be used to track the progress of the operation


configuration={}

configuration['bootstrap.servers'] = "b-2-public.cluster1.r4p20i.c3.kafka.ap-south-1.amazonaws.com:9198,b-1-public.cluster1.r4p20i.c3.kafka.ap-south-1.amazonaws.com:9198"
configuration['security.protocol'] = "SASL_SSL"
configuration['sasl.mechanisms'] = "OAUTHBEARER"
configuration['oauth_cb']=oauth_cb

print(configuration)


# search for a topic in the cluster

topic_to_search="admin_test_topic"
topic_exists=False

admin_cl=AdminClient(configuration)

all_topics=admin_cl.list_topics()

for i in all_topics.topics.keys():
    if(i==topic_to_search):
        print(f'Topic {topic_to_search} found in the cluster')
        topic_exists=True
        break
    
if(topic_exists==False):
    print(f'Topic {topic_to_search} not found in the cluster')

# create new topic if not exists

if(topic_exists==False):
    new_topic=NewTopic(topic=topic_to_search,num_partitions=3,replication_factor=1)

    future=admin_cl.create_topics([new_topic])

    for i in future.keys():
        try:
            future[i].result()  # The result itself is None, just checking if the operation was successful
            print(f'Topic {i} created')
        except Exception as e:
            print(f'Failed to create topic {i}: {e}')

# describe the new topic

c1=ConfigResource(restype=ConfigResource.Type.TOPIC,name=topic_to_search)

result=admin_cl.describe_configs([c1])

for i in result.keys():
    try:
        config_entries = result[i].result()
        print(f'Configuration for {i.name}:')
        print(config_entries)
    except Exception as e:
        print(f'Failed to describe configuration for {i.name}: {e}')

