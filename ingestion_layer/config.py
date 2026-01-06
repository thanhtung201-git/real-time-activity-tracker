import os
from dotenv  import load_dotenv

load_dotenv()

#-----------------API------------------

# GitHub API
GITHUB_API = os.getenv("GITHUB_API","https://api.github.com/events")

#Lấy mã token
GITHUB_TOKEN=os.getenv("GITHUB_TOKEN")

GITHUB_TIMEOUT=int(os.getenv("GITHUB_TIMEOUT",10))
POOL_INTERVAL= int(os.getenv("POOL_INTERVAL",5))


#----------------KAFKA------------------
KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS","localhost:9092")

KAFKA_TOPIC = os.getenv("KAFKA_TOPIC","github_events")

KAFKA_RETRIES = int(os.getenv("KAFKA_RETRIES", 5))