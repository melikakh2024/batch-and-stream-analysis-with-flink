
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

def Flink_Analysis(topic,group,brokers):

    env = StreamExecutionEnvironment.get_execution_environment()
    env.set_runtime_mode(RuntimeExecutionMode.BATCH)
    source = KafkaSource.builder() \
    .set_bootstrap_servers(brokers) \
    .set_topics(topic) \
    .set_group_id(group) \
    .set_starting_offsets(KafkaOffsetsInitializer.earliest()) \
    .set_bounded(KafkaOffsetsInitializer.latest()) \
    .set_value_only_deserializer(SimpleStringSchema()) \
    .build()
    watermark=WatermarkStrategy.for_bounded_out_of_orderness(Duration.of_seconds(20))
    datastream=env.from_source(source, watermark, "Kafka Source")
    return datastream,env

def analyze_main(data):
    result = data.map(lambda x: json.loads(x))
    resultf= result.map(lambda x: x["quantity"] * x["price"])
    resultf.print()


def analyze_filter(data):
    result = data.map(lambda x: json.loads(x))
    resultf=result.filter(lambda x: x["quantity"]>5 )
    resultf.print()

def analyze_flat_map(data):

    result = data.map(lambda x: json.loads(x))
    resultf = result.flat_map(
        lambda x: [(x["product"], i) for i in range(x["quantity"])],
        output_type=Types.TUPLE([Types.STRING(), Types.INT()])
    )
    resultf.print()

def analyze_group(data):
    result = data.map(lambda x: json.loads(x))
    resultf=result.key_by(lambda x:x["product"], key_type=Types.STRING())
    resultf.print()

from pyflink.datastream import KeyedStream
def analyze_window(data):
    result = data.map(lambda x: json.loads(x))
    result=result.map(lambda x:(x["product"],x["price"]))
    resultf=result.key_by(lambda x:x[0], key_type=Types.STRING())\
    .window(TumblingEventTimeWindows.of(Time.minutes(1)))\
    .reduce(lambda a,b : (a[0],a[1]+b[1]) )
    resultf.print()


from pyflink.datastream.functions import ProcessWindowFunction


class WindowInfo(ProcessWindowFunction):

    def process(self, key, context, elements):
        total = next(iter(elements))
        window = context.window()

        yield (
            key,
            window.start,
            window.end,
            total[1]
        )


def window_feature(data):

    result = data.map(lambda x: json.loads(x))
    result = result.map(lambda x: (x["product"], x["price"]))

    resultf = (
        result
        .key_by(lambda x: x[0], key_type=Types.STRING())
        .window(TumblingEventTimeWindows.of(Time.minutes(1)))
        .reduce(
            lambda a, b: (a[0], a[1] + b[1]),
            window_function=WindowInfo(),
            output_type=Types.TUPLE([
                Types.STRING(),
                Types.LONG(),
                Types.LONG(),
                Types.INT()
            ])
        )
    )

    resultf.print()



if __name__=="__main__":
    brokers="kafka:29092"
    topic="product-topic"
    group="group_product"
    data_produce()
    file="a.json"
    kafka_producer(file, topic)
    datastream,env = Flink_Analysis(topic, group, brokers)
    analyze_main(datastream)
    analyze_window(datastream)
    analyze_group(datastream)
    env.execute("Product Analysis")

