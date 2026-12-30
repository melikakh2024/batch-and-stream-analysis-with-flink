
from faker import Faker
from faker.providers.company.en_PH import Provider
import json
from pyflink.common import Types, Time
from pyflink.datastream.window import TumblingEventTimeWindows
from pathlib import Path


def data_produce():
    fake=Faker()
    fake.add_provider(Provider)
    list=[]
    with open ('a.json','w',encoding="utf-8") as f:
        for i in range(10):
            dict={}
            dict["product"]= fake.random_company_product()
            dict["quantity"]=fake.random_int(min=0, max=15)
            dict["price"] = fake.random_int(min=10, max=500)
            list.append(dict)
            # print(product, quantity, price)
        json.dump(list,f,indent=4)
        print("json")

from kafka import KafkaProducer
def kafka_producer(file,topic):
    producer = KafkaProducer(
    bootstrap_servers= "kafka:29092",
    value_serializer= lambda x:json.dumps(x).encode('utf-8')
        )
    try:
        while True:
            with open(file,'r') as f:
                record=json.load(f)
            for item in record:
                result=producer.send(topic=topic,value=item)
            producer.flush()
    except KeyboardInterrupt:
        producer.close()

if __name__=="__main__":
    brokers="kafka:29092"
    topic="product-topic"
    group="group_product"
    data_produce()
    file="a.json"
    kafka_producer(file, topic)