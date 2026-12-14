from fastapi import FastAPI
from routers import producer_routers,consumer_routers
from listener import message_listener

app = FastAPI(
    title="Message Broker",
    version="1.0.0"
)

from database.connection import Base, engine
from database import db_models

Base.metadata.create_all(bind=engine)
app.include_router(producer_routers.router)
app.include_router(consumer_routers.router)