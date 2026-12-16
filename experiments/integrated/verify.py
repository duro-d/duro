"""Reconcile logical operations across warmup, sampling and resolution."""
from collections import Counter, defaultdict
from concurrent.futures import ThreadPoolExecutor
import csv
import gzip
import json
import math

INITIAL = 10**9


def rows(file):
    with gzip.open(file, "rt") as source:
        for i, obj, op, due, sent, end, codes, value in csv.reader(source):
            yield int(i), int(obj), op, int(due), int(sent), int(end), codes.split("+"), int(value)


def describe(file, seconds):
    outcomes, attempts = Counter(), Counter()
    timeline = [Counter() for _ in range(seconds)]
    latency, lag, objects = [], [], set()
    retries = duplicates = completed = 0
    for _, obj, op, due, sent, end, codes, value in rows(file):
        bucket = timeline[due//1000000]
        if sent < 0:
            outcomes["missed"] += 1
            bucket["missed"] += 1
            continue
        objects.add(obj)
        attempts.update(codes)
        latency.append(end-due)
        lag.append(sent-due)
        kind = "ok" if value >= 0 else "domain" if "DOMAIN_REJECTED" in codes else "error"
        outcomes[kind] += 1
        bucket[kind] += 1
        if kind=="ok" and end<=seconds*1000000:
            completed += 1
        if op=="invoke" and "duplicate" in file.name:
            duplicates += 1
        retries += len(codes)-1
    def pct(series, p):
        return round(sorted(series)[math.ceil(len(series)*p/100)-1]/1000,3) if series else None
    return dict(seconds=seconds, offered=outcomes.total()/seconds, sent=len(lag)/seconds,
                attempts=attempts, outcomes=outcomes, retries=retries-duplicates, duplicates=duplicates,
                success=completed/seconds, drained=outcomes["ok"]-completed, touched=len(objects),
                lag99=pct(lag,99), p50=pct(latency,50), p95=pct(latency,95),
                p99=pct(latency,99), maximum=pct(latency,100), timeline=timeline)


def check_sequence(before, values, after):
    assert sorted(values)==list(range(before-len(values),before)), (before,len(values),after)
    assert before-len(values)==after, (before,len(values),after)


def reconcile(lab, files, balances, iterations, seed, output):
    values = defaultdict(list)
    reads = defaultdict(list)
    unresolved = []
    resolutions = []
    for prefix,file in files:
        for i,obj,op,_,sent,_,codes,value in rows(file):
            assert "INVALID" not in codes and "DOMAIN_REJECTED" not in codes, (i,codes)
            if sent<0:
                continue
            if op=="read":
                if value>=0:
                    reads[obj].append(value)
            elif value>=0:
                values[obj].append(value)
            else:
                unresolved.append((obj,prefix+str(i)))
    def resolve(pair):
        obj,rid = pair
        body = dict(object_id=f"b{obj}",request_id=rid,method="spend",
                    argument=dict(iterations=iterations,seed=seed))
        return obj,rid,lab.call("invoke", body)["result"]["remaining"]
    def read(obj):
        data = lab.call("read",dict(object_id=f"b{obj}"))["kv"]
        assert data["pad"]=="x"*1000
        return obj,data["remaining"]
    with ThreadPoolExecutor(8) as pool:
        for obj,rid,balance in pool.map(resolve,unresolved):
            resolutions.append([obj,rid,balance])
            values[obj].append(balance)
        final = dict(pool.map(read,balances))
    result = dict(final=final, resolved=resolutions, unresolved=len(unresolved)-len(resolutions),
                  mutations=sum(map(len,values.values())))
    output.write_text(json.dumps(result))
    for obj,before in balances.items():
        check_sequence(before,values[obj],final[obj])
        assert all(final[obj]<=v<=before for v in reads[obj])
    balances.update(final)


def examples(lab):
    from deploy import check
    check.API,check.ENV = lab.url,dict(DURO_TOKEN=lab.token)
    check.contract()
    bid = dict(object_id="a", request_id="bid-3",method="bid",argument=dict(amount=3,bidder="user-3"))
    winner = dict(bidder="user-3",price=3,closed=False)
    assert lab.call("invoke",bid)["result"]==winner
    close = dict(object_id="a",request_id="close",method="close",argument=None)
    assert lab.call("invoke",close)["result"]==dict(winner,closed=True)
    late = dict(bid, request_id="late",argument=dict(amount=4,bidder="user-4"))
    assert lab.call("invoke",late,422,"DOMAIN_REJECTED")==lab.call("invoke",late,422,"DOMAIN_REJECTED")
    assert lab.call("read",dict(object_id="a"))["kv"]["auction"]==dict(winner,closed=True)
    assert check.state()==20-1
