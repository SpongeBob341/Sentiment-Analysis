from fastapi import FastAPI, Depends
from fastapi.middleware.cors import CORSMiddleware
from sqlalchemy import create_engine, Column, Integer, String, DateTime
from sqlalchemy.ext.declarative import declarative_base
from sqlalchemy.orm import sessionmaker, Session
from datetime import datetime
import os
import redis
import json
import asyncio
from confluent_kafka import Consumer
from transformers import pipeline

app = FastAPI()

# Redis configuration
REDIS_HOST = os.getenv("REDIS_HOST", "redis")
REDIS_PORT = int(os.getenv("REDIS_PORT", 6379))

# Kafka configuration
KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
KAFKA_TOPIC_RAW = os.getenv("KAFKA_TOPIC_RAW", "reddit_posts_raw")
KAFKA_GROUP_ID = os.getenv("KAFKA_GROUP_ID", "sentiment_processor_group")

# Initialize Redis client
redis_client = redis.Redis(host=REDIS_HOST, port=REDIS_PORT, decode_responses=True)

# Initialize sentiment analysis pipeline
sentiment_pipeline = pipeline("sentiment-analysis")

# Initialize Kafka Consumer
kafka_consumer = Consumer({
    'bootstrap.servers': KAFKA_BOOTSTRAP_SERVERS,
    'group.id': KAFKA_GROUP_ID,
    'auto.offset.reset': 'earliest'
})

origins = [
    "http://localhost:3000",
]

app.add_middleware(
    CORSMiddleware,
    allow_origins=origins,
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

# Database configuration
DATABASE_URL = os.getenv("DATABASE_URL", "postgresql://user:password@db:5432/mydatabase")
engine = create_engine(DATABASE_URL)
SessionLocal = sessionmaker(autocommit=False, autoflush=False, bind=engine)
Base = declarative_base()

# Define the Message model
class Message(Base):
    __tablename__ = "messages"
    id = Column(Integer, primary_key=True, index=True)
    text = Column(String, index=True)

# Define the RedditPost model
class RedditPost(Base):
    id = Column(String, primary_key=True, index=True)
    title = Column(String, index=True)
    sentiment = Column(String, index=True)
    created_at = Column(DateTime, default=datetime.utcnow)

async def consume_kafka_messages():
    kafka_consumer.subscribe([KAFKA_TOPIC_RAW])
    print(f"Kafka consumer subscribed to topic: {KAFKA_TOPIC_RAW}")

    try:
        while True:
            msg = kafka_consumer.poll(timeout=1.0) # Poll for messages with a timeout
            if msg is None:
                await asyncio.sleep(0.1) # Yield control to event loop
                continue
            if msg.error():
                print(f"Kafka consumer error: {msg.error()}")
                continue

            # Process message
            try:
                post_data = json.loads(msg.value().decode('utf-8'))
                title = post_data.get("title")
                post_id = post_data.get("id")
                created_utc = post_data.get("created_utc")

                if title:
                    # Perform sentiment analysis
                    sentiment_result = sentiment_pipeline(title)[0]
                    sentiment_label = sentiment_result['label']
                    print(f"Analyzed post '{title}' | Sentiment: {sentiment_label}")

                    # Save to Redis (Hot Path)
                    # Store as a list of recent posts, limit to 100 for example
                    processed_post = {
                        "id": post_id,
                        "title": title,
                        "sentiment": sentiment_label,
                        "created_at": datetime.fromtimestamp(created_utc).isoformat()
                    }
                    redis_client.lpush("recent_reddit_posts", json.dumps(processed_post))
                    redis_client.ltrim("recent_reddit_posts", 0, 99) # Keep only the 100 most recent

                    # Save to PostgreSQL (Cold Path)
                    db = SessionLocal()
                    try:
                        reddit_post = RedditPost(
                            id=post_id, # Assuming ID can be set manually or is unique
                            title=title,
                            sentiment=sentiment_label,
                            created_at=datetime.fromtimestamp(created_utc)
                        )
                        db.add(reddit_post)
                        db.commit()
                        db.refresh(reddit_post)
                        print(f"Saved post '{title}' to PostgreSQL.")
                    except Exception as db_e:
                        db.rollback()
                        print(f"Error saving to PostgreSQL: {db_e}")
                    finally:
                        db.close()
                else:
                    print(f"Skipping message with no title: {post_data}")

            except json.JSONDecodeError:
                print(f"Could not decode JSON from Kafka message: {msg.value().decode('utf-8')}")
            except Exception as e:
                print(f"Error processing Kafka message: {e}")

    except asyncio.CancelledError:
        print("Kafka consumer task cancelled.")
    except Exception as e:
        print(f"Kafka consumer encountered an unexpected error: {e}")
    finally:
        kafka_consumer.close()
        print("Kafka consumer closed.")

# Create database tables
@app.on_event("startup")
async def on_startup():
    Base.metadata.create_all(bind=engine)
    # Start Kafka consumer in the background
    asyncio.create_task(consume_kafka_messages())
    print("FastAPI app started. Kafka consumer initiated.")

@app.on_event("shutdown")
async def on_shutdown():
    # Close Kafka consumer gracefully
    kafka_consumer.close()
    print("FastAPI app shutting down. Kafka consumer closed.")

# Dependency to get the database session
def get_db():
    db = SessionLocal()
    try:
        yield db
    finally:
        db.close()

@app.get("/")
def read_root(db: Session = Depends(get_db)):
    # Save a test message
    test_message = Message(text="Hello from FastAPI and PostgreSQL!")
    db.add(test_message)
    db.commit()
    db.refresh(test_message)

    # Retrieve all messages
    messages = db.query(Message).all()
    return {"message": "Test message saved and retrieved!", "all_messages": [{"id": msg.id, "text": msg.text} for msg in messages]}

@app.get("/reddit-sentiment")
def get_reddit_sentiment(db: Session = Depends(get_db)):
    posts = db.query(RedditPost).all()
    return [{"id": post.id, "title": post.title, "sentiment": post.sentiment, "created_at": post.created_at.isoformat()} for post in posts]

@app.get("/api/live")
async def get_live_feed():
    # Fetch recent posts from Redis
    # LRANGE returns elements within the specified range
    raw_posts = redis_client.lrange("recent_reddit_posts", 0, -1)
    live_posts = [json.loads(post) for post in raw_posts]
    return live_posts




