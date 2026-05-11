# Messaging Queue Kafka Style Partitioning

## Overview
This is my mini project submission for the Kafka style messaging queue. I built a custom python broker that handles topics partitions producers and consumers just like Apache Kafka does but in a simplified memory based way.

## System Design Architecture

```mermaid
graph TD
    subgraph Producers
        P1[Producer 1]
        P2[Producer 2]
    end

    subgraph Kafka Broker
        subgraph Topic Orders
            Part0[Partition 0]
            Part1[Partition 1]
            Part2[Partition 2]
        end
    end

    subgraph Consumers
        C1[Consumer Group]
    end

    P1 -->|Hash key user1| Part1
    P2 -->|Hash key user2| Part0
    P1 -->|Hash key user1| Part1
    
    Part0 -->|Reads offset| C1
    Part1 -->|Reads offset| C1
    Part2 -->|Reads offset| C1

    classDef pub fill:#e3f2fd,stroke:#1565c0,stroke-width:2px;
    classDef broker fill:#fff3e0,stroke:#e65100,stroke-width:2px;
    classDef part fill:#e8f5e9,stroke:#2e7d32,stroke-width:2px;
    
    class P1,P2,C1 pub;
    class Topic broker;
    class Part0,Part1,Part2 part;
```

## Detailed Documentation

**1. Producers and Hashing**
When a producer wants to send a message it provides a key and a value. The key is extremely important cause it gets hashed. We run the key through md5 and do a modulo by the number of partitions. This guarantees that messages from the same user always go to the exact same partition. This preserves the order of messages which is the biggest benefit of Kafka style partitioning.

**2. Topics and Partitions**
A topic is just a logical category like orders or clicks. Inside the topic we split the data into physical partitions. In my code you can create a topic with as many partitions as you want. By splitting data across partitions we achieve horizontal scaling cause different partitions can be stored on different servers in a real world cluster.

**3. Consumers and Offsets**
Consumers do not delete messages after reading them. Instead they keep track of an offset for each partition. An offset is just a simple integer pointer. When the consumer reads a message it increments the offset by 1. This means multiple different consumers can read the exact same data without stepping on each others toes.

## How to Run
Just execute the python script in your terminal:
`python kafka_queue.py`

You will see the producer hashing user ids to assign messages to specific partitions and the consumer reading them back perfectly.
