from collections import defaultdict, deque


class Runner:
    def __init__(self, engine):
        self.engine = engine
        self.stepCounter = 0
        self.trace = []
        self.queues = defaultdict(deque)
        self.blocked = set()

    def emit(self, recordObj):
        self.stepCounter += 1
        recordObj["step"] = self.stepCounter
        self.trace.append(recordObj)
        if recordObj.get("event") == "UNBLOCK" and "t" in recordObj:
            self.blocked.discard(int(recordObj["t"]))

    def runHead(self, transactionId):
        if not self.queues[transactionId] or transactionId in self.blocked:
            return False

        eventObj = self.queues[transactionId][0]
        status, result, internal, why = self.engine.handleOp(eventObj)

        opRecord = {"event": "OP", "t": transactionId, "op": eventObj["op"], "result": status}
        for key, value in eventObj.items():
            if key not in ("t", "op"):
                opRecord[key] = value
        if why:
            opRecord["why"] = why
        if eventObj["op"] == "R" and status == "OK":
            opRecord["value"] = result
        self.emit(opRecord)

        for internalEvent in internal:
            self.emit(internalEvent)

        if status == "BLOCKED":
            self.blocked.add(transactionId)
            return True

        self.queues[transactionId].popleft()
        if self.engine.isEnded(transactionId):
            self.queues[transactionId].clear()
            self.blocked.discard(transactionId)
        return True

    def run(self, schedule):
        index = 0
        scheduleCount = len(schedule)

        while True:
            progressed = False

            for transactionId in sorted(self.queues.keys()):
                if transactionId not in self.blocked and self.queues[transactionId]:
                    if self.runHead(transactionId):
                        progressed = True

            if index < scheduleCount:
                eventObj = schedule[index]
                index += 1
                transactionId = int(eventObj["t"])

                if self.engine.isEnded(transactionId):
                    self.emit({"event": "OP", "t": transactionId, "op": eventObj["op"], "result": "IGNORED"})
                    progressed = True
                    continue

                self.queues[transactionId].append(eventObj)
                if transactionId not in self.blocked:
                    if self.runHead(transactionId):
                        progressed = True
                else:
                    progressed = True
                continue

            if not any(self.queues[transactionId] for transactionId in self.queues):
                break

            if not progressed:
                self.emit({"event": "HALT", "why": "no_progress_possible_with_remaining_pending_ops"})
                break

    def finalState(self):
        if hasattr(self.engine, "finalState"):
            return self.engine.finalState()
        return dict(self.engine.db)
