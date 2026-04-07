import os
import praw
from confluent_kafka import Producer
import json
from datetime import datetime # Keep datetime for submission.created_utc

# Reddit API credentials 
REDDIT_CLIENT_ID = os.getenv("REDDIT_CLIENT_ID")
REDDIT_CLIENT_SECRET = os.getenv("REDDIT_CLIENT_SECRET")
REDDIT_USER_AGENT = os.getenv("REDDIT_USER_AGENT")
REDDIT_USER = os.getenv("REDDIT_USER")
REDDIT_PASSWORD = os.getenv("REDDIT_PASSWORD")

# Kafka configuration
KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "reddit_posts_raw")

# Initialize Reddit API
reddit = praw.Reddit(
    client_id=REDDIT_CLIENT_ID,
    client_secret=REDDIT_CLIENT_SECRET,
    user_agent=REDDIT_USER_AGENT,
    username=REDDIT_USER,
    password=REDDIT_PASSWORD
)

# Initialize Kafka Producer
producer = Producer({'bootstrap.servers': KAFKA_BOOTSTRAP_SERVERS})

def delivery_report(err, msg):
    """ Called once for each message produced to indicate delivery result.
        Triggered by poll() or flush(). """
    if err is not None:
        print(f"Message delivery failed: {err}")
    else:
        print(f"Message delivered to topic {msg.topic()} [{msg.partition()}] at offset {msg.offset()}")

def collect_and_produce_reddit_posts(subreddit_name="all", limit=10):
    """
    Fetches Reddit posts and produces them to a Kafka topic.
    """
    print("Testing Reddit API connection...")
    try:
        user = reddit.user.me()
        if not user:
            raise Exception("Could not retrieve Reddit user info. Check credentials.")
        print(f"Successfully connected to Reddit as: {user.name}")
    except Exception as e:
        print(f"Error connecting to Reddit API: {e}")
        return

    print(f"Collecting {limit} posts from r/{subreddit_name} and sending to Kafka topic '{KAFKA_TOPIC}'...")

    try:
        for submission in reddit.subreddit(subreddit_name).hot(limit=limit):
            post_data = {
                "id": submission.id,
                "title": submission.title,
                "created_utc": submission.created_utc,
                "url": submission.url,
                "author": submission.author.name if submission.author else "[deleted]",
                "subreddit": submission.subreddit.display_name
            }
            producer.produce(KAFKA_TOPIC, key=submission.id.encode('utf-8'), value=json.dumps(post_data).encode('utf-8'), callback=delivery_report)
            producer.poll(0) # Serve delivery callback queue.
            print(f"Produced post '{submission.title}' to Kafka.")

        producer.flush() # Wait for any outstanding messages to be delivered and delivery report callbacks to be served.
        print("Finished producing Reddit posts to Kafka.")

    except Exception as e:
        print(f"An error occurred during collection or production: {e}")

if __name__ == "__main__":
    collect_and_produce_reddit_posts()




