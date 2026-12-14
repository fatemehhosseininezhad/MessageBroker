
from fastapi import HTTPException

from database.connection import SessionLocal
from database import db_models
from event_manager import event_manager
from consumer_wait_manager import consumer_wait_manager


class MessageListener:

    def __init__(self):
        event_manager.subscribe(
            "message_published",
            self.on_message_published
        )

    def on_message_published(self, topic_name: str):

        db = SessionLocal()

        try:
            consumers = (
                db.query(db_models.ConsumerOffset)
                .join(
                    db_models.Topic,
                    db_models.ConsumerOffset.topic_id == db_models.Topic.id
                )
                .filter(
                    db_models.Topic.name == topic_name
                )
                .all()
            )


            active_consumers = [
                consumer.consumer_name
                for consumer in consumers
                if consumer.active
            ]


        finally:
            db.close()

        for consumer_name in active_consumers:
            consumer_wait_manager.notify(
                consumer_name,
                topic_name
            )


message_listener = MessageListener()
