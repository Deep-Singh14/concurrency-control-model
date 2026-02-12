from collections import defaultdict, deque

from utils import isCompat


class S2pl:
    def __init__(self, initialDb):
        self.db = dict(initialDb)  # committed
        self.active = set()
        self.ended = set()

        self.buffer = defaultdict(dict)  # t -> {item: val}

        self.grants = defaultdict(list)      # item -> [(t,mode)]
        self.waitQueue = defaultdict(deque)  # item -> deque([{"t","mode","upgrade"}])
        self.blocked = {}                    # t -> {"item","mode","upgrade"}

    def isEnded(self, transactionId):
        return transactionId in self.ended

    def begin(self, transactionId):
        if transactionId in self.ended:
            return []
        self.active.add(transactionId)
        return []

    def getHeldMode(self, transactionId, item):
        for tid, mode in self.grants[item]:
            if tid == transactionId:
                return mode
        return None

    def removeEdgesState(self, transactionId):
        if transactionId in self.blocked:
            del self.blocked[transactionId]

        for item in list(self.waitQueue.keys()):
            queueObj = self.waitQueue[item]
            if not queueObj:
                continue
            newQueue = deque()
            while queueObj:
                requestObj = queueObj.popleft()
                if requestObj["t"] != transactionId:
                    newQueue.append(requestObj)
            self.waitQueue[item] = newQueue

    def releaseAll(self, transactionId):
        events = []
        for item in list(self.grants.keys()):
            grantList = self.grants[item]
            newGrants = [(tid, mode) for (tid, mode) in grantList if tid != transactionId]
            if len(newGrants) != len(grantList):
                self.grants[item] = newGrants
                events.append({"event": "UNLOCK", "item": item, "from": transactionId})
                events.extend(self.tryGrant(item))
        return events

    def computeBlockers(self, requestTransactionId, item, mode):
        blockers = set()
        for tid, heldMode in self.grants[item]:
            if tid == requestTransactionId:
                continue
            if mode == "S":
                if heldMode == "X":
                    blockers.add(tid)
            else:
                blockers.add(tid)
        return blockers

    def buildWaitForGraph(self):
        graphObj = defaultdict(set)
        for transactionId, info in self.blocked.items():
            item = info["item"]
            mode = info["mode"]
            blockers = self.computeBlockers(transactionId, item, mode)
            for blockerId in blockers:
                if blockerId in self.active and blockerId not in self.ended:
                    graphObj[transactionId].add(blockerId)
        return graphObj

    def findCycle(self, graphObj):
        color = {}   # 0 unvisited, 1 visiting, 2 done
        parent = {}

        for startId in list(self.active):
            if startId in self.ended:
                continue
            if color.get(startId, 0) != 0:
                continue

            stack = [(startId, iter(graphObj.get(startId, set())))]
            parent[startId] = startId
            color[startId] = 1

            while stack:
                currentId, iteratorObj = stack[-1]
                try:
                    nextId = next(iteratorObj)
                except StopIteration:
                    color[currentId] = 2
                    stack.pop()
                    continue

                if nextId in self.ended or nextId not in self.active:
                    continue

                nextColor = color.get(nextId, 0)
                if nextColor == 0:
                    parent[nextId] = currentId
                    color[nextId] = 1
                    stack.append((nextId, iter(graphObj.get(nextId, set()))))
                elif nextColor == 1:
                    cycle = [nextId]
                    cursorId = currentId
                    while cursorId != nextId:
                        cycle.append(cursorId)
                        cursorId = parent[cursorId]
                    cycle.append(nextId)
                    cycle.reverse()
                    return cycle

        return None

    def tryGrant(self, item):
        events = []
        queueObj = self.waitQueue[item]

        while queueObj:
            requestObj = queueObj[0]
            transactionId = requestObj["t"]
            mode = requestObj["mode"]
            upgrade = requestObj["upgrade"]

            if transactionId in self.ended:
                queueObj.popleft()
                continue

            heldMode = self.getHeldMode(transactionId, item)
            grantList = self.grants[item]

            if upgrade:
                if heldMode != "S":
                    break

                soleHolder = True
                for tid, _ in grantList:
                    if tid != transactionId:
                        soleHolder = False
                        break
                if not soleHolder:
                    break

                self.grants[item] = [(tid, m) for (tid, m) in grantList if tid != transactionId] + [(transactionId, "X")]
                queueObj.popleft()
                events.append({"event": "LOCK", "item": item, "grant": "X", "to": transactionId, "upgrade": True})

                if transactionId in self.blocked and self.blocked[transactionId]["item"] == item:
                    del self.blocked[transactionId]
                    events.append({"event": "UNBLOCK", "t": transactionId, "op": "LOCK", "item": item, "mode": "X"})
                continue

            if isCompat(grantList, transactionId, mode):
                self.grants[item].append((transactionId, mode))
                queueObj.popleft()
                events.append({"event": "LOCK", "item": item, "grant": mode, "to": transactionId})

                if transactionId in self.blocked and self.blocked[transactionId]["item"] == item:
                    del self.blocked[transactionId]
                    events.append({"event": "UNBLOCK", "t": transactionId, "op": "LOCK", "item": item, "mode": mode})
                continue

            break

        self.waitQueue[item] = queueObj
        return events

    def requestLock(self, transactionId, item, mode):
        self.db.setdefault(item, 0)
        heldMode = self.getHeldMode(transactionId, item)

        if heldMode == "X":
            return True, [], ""
        if heldMode == "S" and mode == "S":
            return True, [], ""

        if heldMode == "S" and mode == "X":
            grantList = self.grants[item]
            soleHolder = True
            for tid, _ in grantList:
                if tid != transactionId:
                    soleHolder = False
                    break

            if soleHolder:
                self.grants[item] = [(tid, m) for (tid, m) in grantList if tid != transactionId] + [(transactionId, "X")]
                return True, [{"event": "LOCK", "item": item, "grant": "X", "to": transactionId, "upgrade": True}], ""

            self.waitQueue[item].append({"t": transactionId, "mode": "X", "upgrade": True})
            self.blocked[transactionId] = {"item": item, "mode": "X", "upgrade": True}
            blockers = sorted(self.computeBlockers(transactionId, item, "X"))
            return False, [], f"waiting for X({item}) upgrade; blocked by {blockers}"

        grantList = self.grants[item]
        if isCompat(grantList, transactionId, mode):
            self.grants[item].append((transactionId, mode))
            return True, [{"event": "LOCK", "item": item, "grant": mode, "to": transactionId}], ""

        self.waitQueue[item].append({"t": transactionId, "mode": mode, "upgrade": False})
        self.blocked[transactionId] = {"item": item, "mode": mode, "upgrade": False}
        blockers = sorted(self.computeBlockers(transactionId, item, mode))
        return False, [], f"waiting for {mode}({item}); blocked by {blockers}"

    def abortTransaction(self, transactionId, why):
        if transactionId in self.ended:
            return []

        if transactionId in self.buffer:
            del self.buffer[transactionId]

        self.removeEdgesState(transactionId)
        events = self.releaseAll(transactionId)
        self.active.discard(transactionId)
        self.ended.add(transactionId)
        return events + [{"event": "ABORT", "t": transactionId, "why": why}]

    def commitTransaction(self, transactionId):
        if transactionId in self.ended:
            return []

        events = []
        if transactionId in self.buffer:
            for item, value in self.buffer[transactionId].items():
                self.db[item] = value
                events.append({"event": "WRITE", "t": transactionId, "item": item, "value": value, "durable": True})
            del self.buffer[transactionId]

        events.extend(self.releaseAll(transactionId))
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
            return "OK", None, self.abortTransaction(transactionId, "explicit"), ""

        if op == "COMMIT":
            return "OK", None, self.commitTransaction(transactionId), ""

        if op == "R":
            item = eventObj["item"]
            ok, lockEvents, why = self.requestLock(transactionId, item, "S")
            internal = list(lockEvents)

            if not ok:
                graphObj = self.buildWaitForGraph()
                cycle = self.findCycle(graphObj)
                if cycle:
                    victim = max(cycle[:-1])
                    internal.append({"event": "DEADLOCK", "cycle": cycle, "victim": victim})
                    internal.extend(self.abortTransaction(victim, "deadlock_victim"))
                return "BLOCKED", None, internal, why

            value = self.buffer[transactionId].get(item, self.db.get(item, 0))
            return "OK", value, internal, ""

        if op == "W":
            item = eventObj["item"]
            value = eventObj["value"]
            ok, lockEvents, why = self.requestLock(transactionId, item, "X")
            internal = list(lockEvents)

            if not ok:
                graphObj = self.buildWaitForGraph()
                cycle = self.findCycle(graphObj)
                if cycle:
                    victim = max(cycle[:-1])
                    internal.append({"event": "DEADLOCK", "cycle": cycle, "victim": victim})
                    internal.extend(self.abortTransaction(victim, "deadlock_victim"))
                return "BLOCKED", None, internal, why

            self.buffer[transactionId][item] = value
            internal.append({"event": "WRITE", "t": transactionId, "item": item, "value": value, "durable": False})
            return "OK", None, internal, ""

        return "IGNORED", None, [], ""
