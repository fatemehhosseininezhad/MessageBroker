from sqlalchemy.orm import Session
from consumer import Consumer
from database import db_models
from models import Message
from event_manager import event_manager


class Producer:

    def __init__(self, db: Session):
        self.db = db

    def produce(self, topic_name: str, message: Message):

        try:
            print("STEP 1: FIND TOPIC")

            topic = (
                self.db.query(db_models.Topic)
                .filter(db_models.Topic.name == topic_name)
                .first()
            )

            print("STEP 2: TOPIC FOUND")

            if topic is None:
                topic = db_models.Topic(name=topic_name)
                self.db.add(topic)
                self.db.flush()

            print("STEP 3: FIND LAST MESSAGE")

            last_message = (
                self.db.query(db_models.Message)
                .filter(db_models.Message.topic_id == topic.id)
                .order_by(db_models.Message.offset.desc())
                .first()
            )

            offset = 0 if last_message is None else last_message.offset + 1

            print("STEP 4: INSERT MESSAGE")

            new_message = db_models.Message(
                topic_id=topic.id,
                offset=offset,
                payload=message.payload,
                created_at=message.created_at,
            )

            self.db.add(new_message)
            self.db.flush()

            print("STEP 5: COMMIT")

            self.db.commit()

            print("STEP 6: COMMIT SUCCESS")

        except Exception as e:
            print("PRODUCE ERROR:", repr(e))
            self.db.rollback()
            raise

        print("STEP 7: PUBLISH EVENT")

        event_manager.publish(
            "message_published",
            topic_name=topic_name
        )

        return {
            "message_id": new_message.id,
            "topic_id": new_message.topic_id,
            "offset": new_message.offset,
            "payload": new_message.payload,
        }
    # def produce(self, topic_name: str, message: Message):
    #
    #     try:
    #         topic = (
    #             self.db.query(db_models.Topic)
    #             .filter(db_models.Topic.name == topic_name)
    #             .first()
    #         )
    #
    #         if topic is None:
    #             topic = db_models.Topic(name=topic_name)
    #
    #             self.db.add(topic)
    #             self.db.flush()
    #
    #         last_message = (
    #             self.db.query(db_models.Message)
    #             .filter(
    #                 db_models.Message.topic_id == topic.id
    #             )
    #             .order_by(
    #                 db_models.Message.offset.desc()
    #             )
    #             .first()
    #         )
    #
    #         if last_message is None:
    #             offset = 0
    #         else:
    #             offset = last_message.offset + 1
    #
    #         new_message = db_models.Message(
    #             topic_id=topic.id,
    #             offset=offset,
    #             payload=message.payload,
    #             created_at=message.created_at,
    #         )
    #
    #         self.db.add(new_message)
    #         self.db.commit()
    #         self.db.refresh(new_message)
    #
    #     except Exception:
    #         self.db.rollback()
    #         raise
    #
    #     event_manager.publish(
    #         "message_published",
    #         topic_name=topic_name
    #     )
    #
    #     return {
    #         "message_id": new_message.id,
    #         "topic_id": new_message.topic_id,
    #         "offset": new_message.offset,
    #         "payload": new_message.payload,
    #     }
    #
