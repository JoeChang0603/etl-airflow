from snapshot.okx import OkxSnapshot
from snapshot.bybit import BybitSnapshot


class SnapshotFactory:
    def __init__(self, portfolio):
        self.portfolio = portfolio

    def get_handler(self):
        if self.portfolio["exchange"] == "okx":
            return OkxSnapshot(self.portfolio)
        elif self.portfolio["exchange"] == "bybit":
            return BybitSnapshot(self.portfolio)
        else:
            raise NotImplementedError
