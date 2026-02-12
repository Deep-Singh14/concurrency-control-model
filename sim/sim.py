import argparse
import os

from mvcc import Mvcc
from runner import Runner
from s2pl import S2pl
from utils import readJsonl, writeJsonl, writeJson


infinity = 10 ** 18
initialDb = {"A": 100, "B": 100, "X": 0, "Y": 0}


def main():
    argParser = argparse.ArgumentParser()
    argParser.add_argument("--cc", required=True, choices=["2pl", "mvcc"])
    argParser.add_argument("--schedule", required=True)
    argParser.add_argument("--out", required=True)
    args = argParser.parse_args()

    os.makedirs(args.out, exist_ok=True)
    schedule = readJsonl(args.schedule)

    if args.cc == "2pl":
        engine = S2pl(initialDb)
    else:
        engine = Mvcc(initialDb, infinity)

    runner = Runner(engine)
    runner.run(schedule)

    writeJsonl(os.path.join(args.out, "trace.jsonl"), runner.trace)
    writeJson(os.path.join(args.out, "final_state.json"), runner.finalState())


if __name__ == "__main__":
    main()
