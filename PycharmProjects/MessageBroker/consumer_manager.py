from threading import Lock


class ConsumerLockManager:

    def __init__(self):
        self.locks = {}
        self.manager_lock = Lock()

    def get_lock(self, consumer_name: str, topic_name: str):

        key = (consumer_name, topic_name)

        with self.manager_lock:
            if key not in self.locks:
                self.locks[key] = Lock()

            return self.locks[key]


consumer_lock_manager = ConsumerLockManager()