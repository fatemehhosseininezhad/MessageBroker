from pydantic import BaseModel
from datetime import datetime


class Message(BaseModel):
#    topic: str
    payload: dict
    created_at: datetime

# class Topic:
#
#     def __init__(self, name):
#         self.name = name
#         self.messages = []
#
#     def register_message(self, message,):
#         offset = len(self.messages)
#
#         self.messages.append({
#             "offset": offset,
#             "message": message.model_dump(mode="json")
#         })
#
#         return offset
#
#     def find_message(self, offset):
#         if offset >= len(self.messages):
#             return None
#
#         return self.messages[offset]
