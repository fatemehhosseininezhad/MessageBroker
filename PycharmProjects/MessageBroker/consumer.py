from fastapi import HTTPException
from sqlalchemy.orm import Session
from starlette import status

from consumer_manager import consumer_lock_manager
from consumer_wait_manager import consumer_wait_manager
from database import db_models


class Consumer:

    def __init__(self, db: Session, consumer_name: str):
        self.db = db
        self.consumer_name = consumer_name

    def process_message(self, message):
        return {
            "message_id": message.id,
            "payload": message.payload,
            "status": "processed"
        }

    def consume(self, topic_name: str):

        lock = consumer_lock_manager.get_lock(
            self.consumer_name,
            topic_name
        )

        with lock:
            topic = (
                self.db.query(db_models.Topic)
                .filter(db_models.Topic.name == topic_name)
                .first()
            )
            if topic is None:
                raise HTTPException(
                    status_code=status.HTTP_404_NOT_FOUND,
                    detail="topic not found"
                )

            try:

                consumer_offset = (
                    self.db.query(db_models.ConsumerOffset)
                    .filter(
                        db_models.ConsumerOffset.consumer_name == self.consumer_name,
                        db_models.ConsumerOffset.topic_id == topic.id
                    )
                    .first()
                )

                if consumer_offset is None:
                    consumer_offset = db_models.ConsumerOffset(
                        consumer_name=self.consumer_name,
                        topic_id=topic.id,
                        offset=-1,
                        status="produced",
                        active=True
                    )

                    self.db.add(consumer_offset)
                    self.db.commit()
                    self.db.refresh(consumer_offset)

            except Exception as e:
                self.db.rollback()
                raise HTTPException(
                    status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
                    detail="database error while initializing consumer"
                ) from e

            if not consumer_offset.active:
                raise HTTPException(
                    status_code=status.HTTP_403_FORBIDDEN,
                    detail="This consumer is not active"
                )

            current_offset = consumer_offset.offset

            print("CONSUMER:", self.consumer_name)
            print("TOPIC ID:", topic.id)
            print("CURRENT OFFSET:", current_offset)

            messages = (
                self.db.query(db_models.Message)
                .filter(
                    db_models.Message.topic_id == topic.id,
                    db_models.Message.offset > current_offset
                )
                .order_by(db_models.Message.offset.asc())
                .all()
            )

            if not messages:
                return []

            results = []

            print("FOUND MESSAGES:", len(messages))

            for message in messages:
                print("MESSAGE OFFSET:", message.offset)
                try:

                    processed = (
                        self.db.query(db_models.ProcessedMessage)
                        .filter(
                            db_models.ProcessedMessage.consumer_name == self.consumer_name,
                            db_models.ProcessedMessage.topic_id == topic.id,
                            db_models.ProcessedMessage.message_id == message.id
                        )
                        .first()
                    )

                    if processed:
                        consumer_offset.offset = message.offset
                        consumer_offset.status = "consumed"
                        self.db.commit()
                        continue

                    result = self.process_message(message)

                    processed_message = db_models.ProcessedMessage(
                        consumer_name=self.consumer_name,
                        topic_id=topic.id,
                        message_id=message.id
                    )

                    self.db.add(processed_message)

                    consumer_offset.offset = message.offset
                    consumer_offset.status = "consumed"

                    self.db.commit()

                    results.append(result)

                except Exception as e:
                    self.db.rollback()

                    try:
                        consumer_offset = (
                            self.db.query(db_models.ConsumerOffset)
                            .filter(
                                db_models.ConsumerOffset.consumer_name == self.consumer_name,
                                db_models.ConsumerOffset.topic_id == topic.id
                            )
                            .first()
                        )

                        if consumer_offset:
                            consumer_offset.status = "fail"
                            self.db.commit()

                    except Exception:
                        self.db.rollback()

                    raise HTTPException(
                        status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
                        detail=f"failed to consume message with offset {message.offset}"
                    ) from e

            return results

    def manage_consumer_activate(
            self,
            topic_name: str,
            active: bool
    ):

        try:
            topic = (
                self.db.query(db_models.Topic)
                .filter(
                    db_models.Topic.name == topic_name
                )
                .first()
            )

            if topic is None:
                raise HTTPException(
                    status_code=404,
                    detail="Topic not found"
                )


            consumer_offset = (
                self.db.query(db_models.ConsumerOffset)
                .filter(
                    db_models.ConsumerOffset.consumer_name == self.consumer_name,
                    db_models.ConsumerOffset.topic_id == topic.id
                )
                .with_for_update()
                .first()
            )

            if consumer_offset is None:
                raise HTTPException(
                    status_code=404,
                    detail="Consumer not found"
                )

            consumer_offset.active = active

            self.db.commit()
            self.db.refresh(consumer_offset)

            consumer_wait_manager.notify(
                self.consumer_name,
                topic_name
            )

            return {
                "consumer_name": self.consumer_name,
                "topic": topic_name,
                "active": consumer_offset.active
            }

        except HTTPException:
            self.db.rollback()
            raise

        except Exception as e:
            self.db.rollback()

            raise HTTPException(
                status_code=500,
                detail=f"Failed to update consumer status: {str(e)}"
            ) from e