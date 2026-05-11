import hashlib

class Message:
    def __init__(self, key, value):
        self.key = key
        self.value = value

class Partition:
    def __init__(self, partition_id):
        self.id = partition_id
        self.messages = []

    def append(self, message):
        self.messages.append(message)
        return len(self.messages) - 1

    def read(self, offset):
        if offset < len(self.messages):
            return self.messages[offset]
        return None

class Topic:
    def __init__(self, name, num_partitions):
        self.name = name
        self.partitions = [Partition(i) for i in range(num_partitions)]

    def get_partition(self, key):
        if key is None:
            return self.partitions[0]
        h = int(hashlib.md5(str(key).encode()).hexdigest(), 16)
        return self.partitions[h % len(self.partitions)]

class Broker:
    def __init__(self):
        self.topics = {}

    def create_topic(self, name, num_partitions):
        self.topics[name] = Topic(name, num_partitions)

    def produce(self, topic_name, key, value):
        topic = self.topics.get(topic_name)
        if not topic:
            print("Topic does not exist")
            return
        
        msg = Message(key, value)
        partition = topic.get_partition(key)
        offset = partition.append(msg)
        print("Produced message to topic", topic_name, "partition", partition.id, "offset", offset)

class Consumer:
    def __init__(self, broker, topic_name):
        self.broker = broker
        self.topic_name = topic_name
        self.offsets = {} 

    def consume(self):
        topic = self.broker.topics.get(self.topic_name)
        if not topic:
            return
        
        for partition in topic.partitions:
            if partition.id not in self.offsets:
                self.offsets[partition.id] = 0
            
            curr_offset = self.offsets[partition.id]
            msg = partition.read(curr_offset)
            if msg:
                print("Consumed from partition", partition.id, ": key =", msg.key, "value =", msg.value)
                self.offsets[partition.id] += 1

if __name__ == "__main__":
    broker = Broker()
    broker.create_topic("orders", 3)

    print("Producing messages...")
    broker.produce("orders", "user1", "buy pizza")
    broker.produce("orders", "user2", "buy burger")
    broker.produce("orders", "user1", "buy coke")

    print("\nConsuming messages...")
    consumer = Consumer(broker, "orders")
    consumer.consume()
    consumer.consume()
    consumer.consume()
    consumer.consume() 
