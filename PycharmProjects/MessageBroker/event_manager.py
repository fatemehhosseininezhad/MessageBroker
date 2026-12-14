from collections import defaultdict
from threading import Lock


class EventManager:

    def __init__(self):
        self.listeners = defaultdict(list)
        self.lock = Lock()

    def subscribe(self, event_name: str, callback):

        with self.lock:
            self.listeners[event_name].append(callback)
        print("SUBSCRIBE:", event_name)
        print("EVENT MANAGER ID:", id(self))

    def publish(self, event_name: str, **kwargs):
        print("PUBLISH:", event_name)
        print("EVENT MANAGER ID:", id(self))
        print("REGISTERED EVENTS:", dict(self.listeners))

        with self.lock:
            callbacks = self.listeners[event_name].copy()

        print("CALLBACK COUNT:", len(callbacks))

        for callback in callbacks:
            try:
                print("CALLBACK START:", callback)

                callback(**kwargs)

                print("CALLBACK SUCCESS")

            except Exception as exc:
                print("CALLBACK ERROR:", repr(exc))
                raise


event_manager = EventManager()