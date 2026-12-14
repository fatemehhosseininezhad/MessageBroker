
import time

from fastapi import Depends, APIRouter, HTTPException
from sqlalchemy.orm import Session

import asyncio
import json

from fastapi import Request
from sse_starlette.sse import EventSourceResponse

from database.connection import SessionLocal
from consumer import Consumer
from consumer_wait_manager import consumer_wait_manager
from database import db_models


router = APIRouter(tags=["consumer"])

def get_db():
    db = SessionLocal()
    try:
        yield db
    finally:
        db.close()



@router.get("/consume/{topic_name}")
def consume_message(
    topic_name: str,
    consumer_name: str = "consumer 1",
    db: Session = Depends(get_db)
):

    timeout = 100
    start_time = time.monotonic()

    consumer = Consumer(
        db=db,
        consumer_name=consumer_name
    )

    while True:

        version = consumer_wait_manager.get_version(
            consumer_name,
            topic_name
        )


        messages = consumer.consume(topic_name)
        print("CONSUME RESULT:", messages)

        if messages:
            results = []

            for message in messages:
                results.append(message)

            return results

        db.rollback()

        elapsed = time.monotonic() - start_time
        remaining = timeout - elapsed

        if remaining <= 0:
            return []

        notified = consumer_wait_manager.wait_for_notification(
            consumer_name=consumer_name,
            topic_name=topic_name,
            previous_version=version,
            timeout=remaining
        )

        print (notified)

        if not notified:
            return ["all messages consumed"]



@router.get("/consume/stream/{topic_name}")
async def consume_stream(
    topic_name: str,
    request: Request,
    consumer_name: str = "consumer 1"
):

    async def event_generator():

        while True:

            if await request.is_disconnected():
                break

            version = consumer_wait_manager.get_version(
                consumer_name,
                topic_name
            )


            def consume_messages():

                db = SessionLocal()

                try:
                    consumer = Consumer(
                        db=db,
                        consumer_name=consumer_name
                    )

                    return consumer.consume(topic_name)

                finally:
                    db.close()

            try:
                messages = await asyncio.to_thread(
                    consume_messages
                )

            except HTTPException as exc:

                yield {
                    "event": "error",
                    "data": json.dumps({
                        "status": exc.status_code,
                        "detail": exc.detail
                    }, ensure_ascii=False)
                }

                break

            if messages:

                for message in messages:

                    yield {
                        "event": "message",
                        "data": json.dumps(
                            message,
                            ensure_ascii=False
                        )
                    }

                continue

            await asyncio.to_thread(
                consumer_wait_manager.wait_for_notification,
                consumer_name,
                topic_name,
                version,
                15
            )

    return EventSourceResponse(event_generator())


# @router.get("/consume/{topic_name}")
# def consume_message(
#         topic_name: str,
#         consumer_name: str = "consumer 1",
#     db: Session = Depends(get_db)
# ):
#
#     consumer = Consumer(
#         db=db,
#         consumer_name=consumer_name
#     )
#     message = consumer.consume(topic_name)
#
#     if message is None:
#         raise HTTPException(
#             status_code=404,
#             detail="topic not found or no message available"
#         )
#
#     return message
@router.post("/deactive_consumer/{topic_name}")
def de_active_consumer(
    topic_name: str,
    consumer_name: str = "consumer 1",
    db: Session = Depends(get_db)
):

    consumer = Consumer(
        db=db,
        consumer_name=consumer_name
    )

    return consumer.manage_consumer_activate(
        topic_name=topic_name,
        active=False
    )


@router.post("/active_consumer/{topic_name}")
def active_consumer(
    topic_name: str,
    consumer_name: str = "consumer 1",
    db: Session = Depends(get_db)
):

    consumer = Consumer(
        db=db,
        consumer_name=consumer_name
    )

    return consumer.manage_consumer_activate(
        topic_name=topic_name,
        active=True
    )