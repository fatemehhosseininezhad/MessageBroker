
from fastapi import APIRouter, Depends, HTTPException
from sqlalchemy.orm import Session

from database import db_models
from models import Message
from producer import Producer
from database.connection import SessionLocal

router = APIRouter(tags=["producer"])


def get_db():
    db = SessionLocal()
    try:
        yield db
    finally:
        db.close()


@router.post("/topics/{topic_name}/messages")
def publish_message(
    topic_name: str,
    message: Message,
    db: Session = Depends(get_db)
):

    producer = Producer(db=db)

    return producer.produce(
        topic_name=topic_name,
        message=message
    )


# @router.get("/topics/{topic_name}/messages")
# def read_messages(
#     topic_name: str,
#     db: Session = Depends(get_db)
# ):
#
#     topic = (
#         db.query(db_models.Topic)
#         .filter(db_models.Topic.name == topic_name)
#         .first()
#     )
#
#     if topic is None:
#
#         raise HTTPException(
#             status_code=404,
#             detail="Topic not found"
#         )
#
#     messages = (
#         db.query(db_models.Message)
#         .filter(
#             db_models.Message.topic_id == topic.id
#         )
#         .order_by(
#             db_models.Message.offset
#         )
#         .all()
#     )
#
#     return messages