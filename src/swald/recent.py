from collections import OrderedDict
from collections.abc import Hashable


class RecentIds:
    def __init__(self, maxlen: int = 10000):
        self.maxlen = maxlen
        self._items: OrderedDict[Hashable, None] = OrderedDict()

    def add(self, item: Hashable) -> None:
        self._items[item] = None
        self._items.move_to_end(item)
        while len(self._items) > self.maxlen:
            self._items.popitem(last=False)

    def __contains__(self, item: object) -> bool:
        return item in self._items
