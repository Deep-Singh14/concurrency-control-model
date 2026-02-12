from collections import defaultdict


class Mvcc:
    def __init__(self, initialDb, infinity):
        self.infinity = infinity

        self.active = set()
        self.ended = set()
        self.startTimestamp = {}
        self.writeBuffer = defaultdict(dict)

        self.startCounter = 0
        self.commitCounter = 0

        self.versions = defaultdict(list)
        for key, value in initialDb.items():
            self.versions[key] = [{"value": value, "begin": 0, "end": self.infinity}]

    def isEnded(self, transactionId):
        return transactionId in self.ended

    def ensureItem(self, item):
        if item not in self.versions or not self.versions[item]:
            self.versions[item] = [{"value": 0, "begin": 0, "end": self.infinity}]

    def begin(self, transactionId):
        if transactionId in self.ended:
            return []
        self.startCounter += 1
        self.startTimestamp[transactionId] = self.startCounter
        self.active.add(transactionId)
        return []

    def abort(self, transactionId, why):
        if transactionId in self.ended:
            return []
        self.writeBuffer.pop(transactionId, None)
        self.active.discard(transactionId)
        self.ended.add(transactionId)
        return [{"event": "ABORT", "t": transactionId, "why": why}]

    def visibleValue(self, item, snapshot):
        self.ensureItem(item)
        for versionObj in reversed(self.versions[item]):
            if versionObj["begin"] <= snapshot < versionObj["end"]:
                return versionObj["value"]
        return self.versions[item][0]["value"]

    def commit(self, transactionId):
        if transactionId in self.ended:
            return []

        snapshot = self.startTimestamp[transactionId]
        writes = self.writeBuffer.get(transactionId, {})

        for item in writes.keys():
            self.ensureItem(item)
            latest = self.versions[item][-1]
            if latest["begin"] > snapshot:
                return self.abort(transactionId, "ww_conflict_on_" + item)

        self.commitCounter += 1
        commitTimestamp = self.commitCounter
        events = []

        for item, value in writes.items():
            self.ensureItem(item)
            self.versions[item][-1]["end"] = commitTimestamp
            self.versions[item].append({"value": value, "begin": commitTimestamp, "end": self.infinity})
            events.append({"event": "WRITE", "t": transactionId, "item": item, "value": value, "durable": True})

        self.writeBuffer.pop(transactionId, None)
        self.active.discard(transactionId)
        self.ended.add(transactionId)
        events.append({"event": "COMMIT", "t": transactionId})
        return events

    def handleOp(self, eventObj):
        transactionId = int(eventObj["t"])
        op = eventObj["op"]

        if transactionId in self.ended:
            return "IGNORED", None, [], ""

        if op == "BEGIN":
            self.begin(transactionId)
            return "OK", None, [], ""

        if transactionId not in self.active:
            return "IGNORED", None, [], "missing_BEGIN"

        if op == "ABORT":
            return "OK", None, self.abort(transactionId, "explicit"), ""

        if op == "COMMIT":
            return "OK", None, self.commit(transactionId), ""

        if op == "R":
            item = eventObj["item"]
            if item in self.writeBuffer[transactionId]:
                return "OK", self.writeBuffer[transactionId][item], [], ""
            return "OK", self.visibleValue(item, self.startTimestamp[transactionId]), [], ""

        if op == "W":
            item = eventObj["item"]
            value = eventObj["value"]
            self.ensureItem(item)
            self.writeBuffer[transactionId][item] = value
            return "OK", None, [{"event": "WRITE", "t": transactionId, "item": item, "value": value, "durable": False}], ""

        return "IGNORED", None, [], ""

    def finalState(self):
        out = {}
        for item, versionList in self.versions.items():
            if versionList:
                out[item] = versionList[-1]["value"]
        return out
