

from faker.providers.company.en_PH import Provider
import json
from pyflink.common import Types, Time
from pyflink.datastream.window import TumblingEventTimeWindows
from pathlib import Path
from pyflink.common import WatermarkStrategy
from pyflink.common.time import Duration
from pyflink.datastream import StreamExecutionEnvironment
from pyflink.datastream.connectors.kafka import KafkaSource
from pyflink.datastream.connectors.kafka import KafkaOffsetsInitializer
from pyflink.common.serialization import SimpleStringSchema
from pyflink.datastream.execution_mode import RuntimeExecutionMode

def Flink_Analysis(topic,group,brokers):

    env = StreamExecutionEnvironment.get_execution_environment()
    env.set_runtime_mode(RuntimeExecutionMode.STREAMING)
    source = KafkaSource.builder() \
    .set_bootstrap_servers(brokers) \
    .set_topics(topic) \
    .set_group_id(group) \
    .set_starting_offsets(KafkaOffsetsInitializer.earliest()) \
    .set_value_only_deserializer(SimpleStringSchema()) \
    .build()



    # watermark=WatermarkStrategy.for_bounded_out_of_orderness(Duration.of_seconds(20))
    datastream=env.from_source(source, WatermarkStrategy.no_watermarks(), "Kafka Source")
    return datastream,env

import time
def analyze_map(data):
    result = data.map(lambda x: json.loads(x))
    resultf = result.map(
    lambda x: (x["product"], x["quantity"] * x["price"])
)
    time.sleep(1)
    resultf.print()
    time.sleep(1)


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
    resultf = result.map(lambda x: (x["product"], x["price"]),output_type=Types.TUPLE([Types.STRING(), Types.INT()]))
    resultf.key_by(lambda x: x[0]).sum(1)
    resultf.print()


from pyflink.datastream.window import TumblingProcessingTimeWindows
from pyflink.datastream import KeyedStream
def analyze_window(data):
    result = data.map(lambda x: json.loads(x))
    result=result.map(lambda x:(x["product"],x["price"]))
    resultf = result.key_by(
        lambda x: x[0],
        key_type=Types.STRING()
    ).window(
        TumblingProcessingTimeWindows.of(Time.minutes(1))
    ).reduce(
        lambda a, b: (a[0], a[1] + b[1])
    )
    resultf.print()

if __name__=="__main__":
    brokers="kafka:29092"
    topic="product-topic"
    group="group_product"
    # data_produce()
    # file="a.json"
    # kafka_producer(file, topic)
    datastream,env = Flink_Analysis(topic, group, brokers)
    # analyze_map(datastream)
    analyze_window(datastream)
    # analyze_group(datastream)
    env.execute("Product Analysis")

