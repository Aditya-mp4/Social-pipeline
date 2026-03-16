"""
Social Media Kafka Producer
============================
Simulates a real-time social media feed by generating posts
and publishing them to a Kafka topic.

Topic: social.raw
"""

import json
import time
import random
import uuid
from datetime import datetime, timezone
from kafka import KafkaProducer

# ── Config 
KAFKA_BROKER = "localhost:9092"
TOPIC = "social.raw"
POSTS_PER_SECOND = 5  # Adjust throughput here

# ── Sample data 
USERS = [
    "alex_dev", "priya_ml", "dan_infra", "sara_sec",
    "mike_data", "liu_ai", "fatima_eng", "jake_ops"
]

HASHTAGS = [
    "#AI", "#MachineLearning", "#DataEngineering", "#Kafka",
    "#Python", "#DevOps", "#Security", "#CloudNative",
    "#OpenSource", "#MLOps"
]

TEMPLATES = [
    "Just deployed a new {topic} pipeline in prod — zero downtime 🚀 {tag}",
    "Hot take: {topic} is overrated. Change my mind. {tag}",
    "Anyone else seeing latency spikes in their {topic} setup? {tag}",
    "Finally cracked {topic} after 3 days. Key insight: {insight}. {tag}",
    "New blog post: Why {topic} will define the next decade. {tag}",
    "Our {topic} cluster hit 1M events/sec today. Team is 🔥 {tag}",
    "Beginner question: how do I get started with {topic}? {tag}",
    "The {topic} docs are incredible. Shoutout to the maintainers. {tag}",
]

TOPICS = ["Kafka", "vector DB", "LLM", "RAG", "streaming", "data lake", "embeddings"]
INSIGHTS = [
    "partition strategy matters most",
    "backpressure is your friend",
    "schema evolution is underrated",
    "batching > row-by-row always",
]

SENTIMENTS = ["positive", "negative", "neutral", "question"]
PLATFORMS = ["twitter", "linkedin", "reddit", "hackernews"]


def generate_post() -> dict:
    """Generate a realistic-looking social media post."""
    tag = random.choice(HASHTAGS)
    topic = random.choice(TOPICS)
    text = random.choice(TEMPLATES).format(
        topic=topic,
        tag=tag,
        insight=random.choice(INSIGHTS)
    )

    return {
        "id": str(uuid.uuid4()),
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "platform": random.choice(PLATFORMS),
        "user": random.choice(USERS),
        "text": text,
        "hashtags": [tag, random.choice(HASHTAGS)],
        "likes": random.randint(0, 5000),
        "reposts": random.randint(0, 1000),
        "language": "en",
        # Ground truth label 
        "_hint_sentiment": random.choice(SENTIMENTS),
    }


def on_send_success(record_metadata):
    print(
        f"  ✓ [{record_metadata.topic}] "
        f"partition={record_metadata.partition} "
        f"offset={record_metadata.offset}"
    )


def on_send_error(exc):
    print(f"  ✗ Send error: {exc}")


def main():
    producer = KafkaProducer(
        bootstrap_servers=KAFKA_BROKER,
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        key_serializer=lambda k: k.encode("utf-8"),
        # Reliability settings
        acks="all",
        retries=3,
        max_in_flight_requests_per_connection=1,
    )

    print(f"[Producer] Connected to {KAFKA_BROKER}")
    print(f"[Producer] Publishing to topic: {TOPIC}")
    print(f"[Producer] Rate: {POSTS_PER_SECOND} posts/sec\n")

    count = 0
    try:
        while True:
            post = generate_post()

            producer.send(
                TOPIC,
                key=post["user"],
                value=post
            ).add_callback(on_send_success).add_errback(on_send_error)

            count += 1
            if count % 10 == 0:
                print(f"[Producer] {count} posts published")
                producer.flush()

            time.sleep(1 / POSTS_PER_SECOND)

    except KeyboardInterrupt:
        print(f"\n[Producer] Stopped. Total published: {count}")
        producer.flush()
        producer.close()


if __name__ == "__main__":
    main()
