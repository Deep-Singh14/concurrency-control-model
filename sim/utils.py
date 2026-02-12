import json


def readJsonl(path):
    records = []
    with open(path, "r", encoding="utf-8") as fileObj:
        for line in fileObj:
            line = line.strip()
            if line:
                records.append(json.loads(line))
    return records


def writeJsonl(path, records):
    with open(path, "w", encoding="utf-8") as fileObj:
        for record in records:
            fileObj.write(json.dumps(record) + "\n")


def writeJson(path, obj):
    with open(path, "w", encoding="utf-8") as fileObj:
        json.dump(obj, fileObj, indent=2, sort_keys=True)


def isCompat(grants, transactionId, mode):
    # grants: list of (tid, mode)
    if mode == "S":
        for tid, grantMode in grants:
            if tid != transactionId and grantMode == "X":
                return False
        return True

    # mode == "X"
    for tid, _ in grants:
        if tid != transactionId:
            return False
    return True
