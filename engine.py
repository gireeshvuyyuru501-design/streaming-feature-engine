import math, random, statistics, hashlib, json, sqlite3, tempfile, pathlib, collections, time, heapq, re, itertools, hmac
from statistics import mean, median

def result(metrics, chart, points, columns, rows, note):
    return dict(metrics=metrics, chart=chart, points=points, columns=columns, rows=rows, note=note)
def pct(x): return f'{100*x:.1f}%'
def f(x): return f'{x:.3f}'
def mae(a,b): return mean(abs(x-y) for x,y in zip(a,b))
def accuracy(a,b): return mean(x==y for x,y in zip(a,b))
def sigmoid(x): return 1/(1+math.exp(-max(-30,min(30,x))))
def dot(a,b): return sum(x*y for x,y in zip(a,b))
def percentile(a,q): return sorted(a)[min(len(a)-1,max(0,math.ceil(q*len(a))-1))]

def run(s):
    r=random.Random(166);events=[(i,r.randint(1,9),i+r.randint(0,3+s*3)) for i in range(60)];events.sort(key=lambda x:x[2]);windows=collections.defaultdict(int);dropped=0;watermark=-1;seen=-1
    for event,value,arrival in events:
        if event<watermark:dropped+=1;continue
        windows[event//10]+=value;seen=max(seen,event);watermark=seen-(3+s)
    truth=collections.defaultdict(int)
    for event,value,arrival in events:truth[event//10]+=value
    rows=[(i,i*10,truth[i],windows[i],truth[i]-windows[i]) for i in range(6)];assert sum(windows.values())<=sum(truth.values())
    return result([('Events','60','Shuffled arrival times'),('Allowed lateness',str(3+s),'Watermark lag'),('Late events dropped',str(dropped),'By event-time watermark'),('Windows','6','Ten time-unit tumbling windows')],('Window sum','All events','Accepted events'),[(str(i),a,b) for i,t,a,b,c in rows],['Window','Start','True sum','Accepted sum','Dropped value'],rows,'In-memory event-time window/watermark emulator; not Kafka, Flink or durable streaming infrastructure.')
