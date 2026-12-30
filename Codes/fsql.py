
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
    with open(file,'r') as f:
        record=json.load(f)
        producer = KafkaProducer(
        bootstrap_servers= "kafka:29092",
        value_serializer= lambda x:json.dumps(x).encode('utf-8')
        )
        for item in record:
            result=producer.send(topic=topic,value=item)
    producer.flush()
    producer.close()

from pyflink.common import WatermarkStrategy
from pyflink.common.time import Duration
from pyflink.datastream import StreamExecutionEnvironment
from pyflink.datastream.connectors.kafka import KafkaSource
from pyflink.datastream.connectors.kafka import KafkaOffsetsInitializer
from pyflink.common.serialization import SimpleStringSchema
from pyflink.datastream.execution_mode import RuntimeExecutionMode


from pyflink.table import EnvironmentSettings, TableEnvironment

def Flink_Analysis():
# create a streaming TableEnvironment
    env_settings = EnvironmentSettings.in_streaming_mode()
    table_env = TableEnvironment.create(env_settings)

    table_result=table_env.execute_sql("""
        CREATE TABLE KafkaTable (
            product STRING,
            quantity INT,
            price INT,
            proc_time AS PROCTIME()
        ) WITH (
            'connector' = 'kafka',
            'topic' = 'product-topic',
            'properties.group.id' = 'group_product',
            'properties.bootstrap.servers' = 'kafka:29092',
            'scan.startup.mode' = 'earliest-offset',
            'format' = 'json'
        )
    """)

    return table_env,table_result

import time
def analyze_main(table_env):
    table_result=table_env.execute_sql("""
                SELECT
                product,
                quantity*price AS Total
                FROM  KafkaTable
                 """)
    # table_result.print()
    # return table_result
    # for row in table_result.collect():
    #     print(row)
    #     time.sleep(1)


def analyze_filter(table_env):
    table_result=table_env.execute_sql("""
                    select
                    product
                    from KafkaTable
                    where price> 260
                """)
    return table_result


def analyze_group(table_env):
    table_result=table_env.execute_sql("""
                select
                product,
                sum(price)
                from KafkaTable
                group by product
                """)
    return table_result

from pyflink.datastream import KeyedStream
def analyze_window(table_env):
    table_result=table_env.execute_sql("""
        select
        product,
        window_start, window_end,
        sum(price)
        FROM
        TUMBLE(TABLE KafkaTable,DESCRIPTOR(proc_time),INTERVAL '1' MINUTE)
        GROUP BY window_start, window_end, product""")
    table_result.print()
    return table_result


if __name__=="__main__":
    brokers="kafka:29092"
    topic="product-topic"
    group="group_product"
    data_produce()
    file="a.json"
    kafka_producer(file, topic)
    table_env, table_result = Flink_Analysis()
    # analyze_main(table_env)
    analyze_window(table_env)
    # analyze_group(table_env)
    # env.execute("Product Analysis")

