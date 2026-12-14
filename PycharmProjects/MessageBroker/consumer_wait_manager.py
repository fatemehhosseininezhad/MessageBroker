
from threading import Condition, Lock


class ConsumerWaitManager:

    def __init__(self):
        self.conditions = {}
        self.versions = {}
        self.lock = Lock()

    def get_state(self, consumer_name: str, topic_name: str):

        key = (consumer_name, topic_name)

        with self.lock:
            if key not in self.conditions:
                self.conditions[key] = Condition()
                self.versions[key] = 0

            return self.conditions[key], self.versions[key]

    def get_version(self, consumer_name: str, topic_name: str):

        _, version = self.get_state(consumer_name, topic_name)
        return version

    def notify(self, consumer_name: str, topic_name: str):

        condition, _ = self.get_state(
            consumer_name,
            topic_name
        )

        with condition:
            with self.lock:
                self.versions[(consumer_name, topic_name)] += 1

            condition.notify_all()

    def wait_for_notification(
        self,
        consumer_name: str,
        topic_name: str,
        previous_version: int,
        timeout: float
    ):

        condition, _ = self.get_state(
            consumer_name,
            topic_name
        )

        with condition:
            return condition.wait_for(
                lambda: self.get_version(
                    consumer_name,
                    topic_name
                ) != previous_version,
                timeout=timeout
            )


consumer_wait_manager = ConsumerWaitManager()
