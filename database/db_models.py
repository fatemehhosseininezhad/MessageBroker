from sqlalchemy import Column, Integer, String, DateTime, ForeignKey, JSON, Boolean
from sqlalchemy.orm import relationship
from sqlalchemy.sql.schema import UniqueConstraint
from database.connection import Base
from sqlalchemy import func


class Topic(Base):
    __tablename__ = "topics"
    id = Column(Integer, primary_key=True, index=True)
    name = Column(String(100), unique=True)
    messages = relationship("Message",back_populates="topic",cascade="all, delete-orphan")

class Message(Base):
    __tablename__ = "messages"
    id = Column(
        Integer, primary_key=True, index=True
    )
    topic_id = Column(
        Integer,ForeignKey("topics.id"),nullable=False
    )
    offset = Column(
        Integer,nullable=False
    )
    payload = Column(
        JSON, nullable=False
    )
    created_at = Column(
        DateTime, nullable=False
                        )
    topic = relationship(
        "Topic",back_populates="messages"
    )
    __table_args__ = (
        UniqueConstraint(
            "topic_id",
            "offset",
            name="uq_topic_offset"
        ),
    )


class ConsumerOffset(Base):
    __tablename__ = "consumer_offsets"

    id = Column(
        Integer, primary_key=True, index=True
    )
    consumer_name = Column(
        String(100),nullable=False
    )
    topic_id = Column(
        Integer,ForeignKey("topics.id"),nullable=False
    )
    offset = Column(
        Integer,nullable=False,default=-1
    )
    status = Column(
        String, default="produced"
    )
    active = Column(
        Boolean,default=True,nullable=False
    )
    __table_args__ = (
        UniqueConstraint(
            "consumer_name",
            "topic_id",
            name="uq_consumer_topic"
        ),
    )


class ProcessedMessage(Base):
    __tablename__ = "processed_messages"

    id = Column(Integer, primary_key=True, index=True)

    consumer_name = Column(
        String(100),
        nullable=False
    )

    topic_id = Column(
        Integer,
        ForeignKey("topics.id"),
        nullable=False
    )

    message_id = Column(
        Integer,
        ForeignKey("messages.id"),
        nullable=False
    )

    processed_at = Column(
        DateTime,
        server_default=func.current_timestamp(),
        nullable=False
    )

    __table_args__ = (
        UniqueConstraint(
            "consumer_name",
            "topic_id",
            "message_id",
            name="uq_processed_message"
        ),
    )
