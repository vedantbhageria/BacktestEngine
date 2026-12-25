# How candles move through memory

Ticks take the same route through the calculator, the queue and the trader. They
have their own reader in `tick_replay`, which allows gaps. The app window opens
candle files only for now.

This follows candles from the disk to a trade, first in this engine and then in
NautilusTrader. Both are read from their source code.

## Words used here

- **Program:** a running app with its own private memory. Two programs cannot see
  each other's memory unless they set something up for it.
- **Thread:** a worker inside a program. Threads in one program can all reach the
  same memory, so they can hand things over without copying them.
- **Copying or sharing:** copying writes the numbers again somewhere else.
  Sharing means the next worker looks at the ones already there, which is faster.
- **FIFO queue:** a waiting line. First in, first out.
- **Domain socket:** a private pipe between two programs on the same computer.

In every map, a **thick arrow** means shared, a **thin arrow** means copied, a
**dotted arrow** is a short message, and **green** is memory that more than one
part uses.

## Map 1: the whole app, and where the domain socket went

The app is two programs. The window shows charts, and the engine does the work.

```mermaid
flowchart TB
    subgraph NOW["Now: two programs"]
        direction TB
        W["The window<br/>charts and buttons"]
        D["Engine: front desk<br/>one thread answers each request"]
        R["Engine: runs the backtest<br/>shown in map 2"]
        K[("Engine: finished results<br/>kept in memory for the charts")]
        W -.->|"'Run this backtest'<br/>local web request"| D
        D -.-> R
        R ==>|"results stay in place"| K
        K -->|"the slice you are looking at<br/>is copied to the window"| W
    end
    subgraph OLD["Before: three programs"]
        direction TB
        W2["The window"]
        G["Go gateway<br/>a messenger in the middle"]
        E2["The engine"]
        S[("Shared memory<br/>chart data")]
        W2 -.->|"local web request"| G
        G <-.->|"DOMAIN SOCKET<br/>short messages only"| E2
        E2 -->|"writes chart data"| S
        S ==>|"reads it in place"| G
        G -->|"copy"| W2
    end
    classDef shared fill:#dff3ea,stroke:#2f8f6b,color:#123
    classDef own fill:#f4f5f7,stroke:#9aa3ad,color:#123
    classDef frame fill:#fbfbfc,stroke:#c3c9d0,color:#123
    class S shared
    class W,D,R,K,W2,G,E2 own
    class NOW,OLD frame
```

The domain socket linked the Go gateway to the engine. When the gateway was
removed, there was nothing left to link, so the socket went too. The window now
talks to the engine directly, using web requests that never leave the computer.

## Map 2: one backtest in this engine

Three workers form an assembly line, all busy at the same time. While worker 1
reads later candles, worker 3 is still trading earlier ones.

```mermaid
%%{init: {"flowchart": {"wrappingWidth": 360}}}%%
flowchart TB
    F[("Candle files on disk<br/>compressed")]
    A["WORKER 1: the reader<br/>unpacks the next 2,048 minutes<br/>of every instrument"]
    B["WORKER 2: the calculator<br/>goes minute by minute and<br/>updates the two averages"]
    Q[/"FIFO QUEUE<br/>8 boxes, used again and again<br/>64 moments in time per box"/]
    subgraph T3["WORKER 3: the trader"]
        direction TB
        C["Step 1: latest prices<br/>and what the account is worth"]
        M["Step 2: pretend exchange<br/>fills orders that were waiting"]
        P[("Account<br/>cash, positions, fees")]
        S["Step 3: your strategy<br/>did the averages cross?"]
        O["Step 4: can the account<br/>afford the new order?"]
        C ==> M
        M -.->|"filled"| P
        M ==> S
        S -.->|"buy or sell"| O
        P -.->|"cash available"| O
        O -.->|"waits for<br/>the next price"| M
    end
    F -->|"unpacked into memory"| A
    A ==>|"hands over the whole batch"| B
    B -->|"writes into an empty box"| Q
    Q ==>|"averages: the box and<br/>the trader swap lists"| C
    Q -->|"prices: copied,<br/>they are tiny"| C
    classDef shared fill:#dff3ea,stroke:#2f8f6b,color:#123
    classDef own fill:#f4f5f7,stroke:#9aa3ad,color:#123
    classDef frame fill:#fbfbfc,stroke:#c3c9d0,color:#123
    class Q shared
    class F,A,B,C,M,P,S,O own
    class T3 frame
```

Each minute is two moments: its opening price, then the finished candle. The
strategy decides on the finished candle, and the order fills at the next opening
price. This stops it from trading on a price it could not have known yet.

Only a small window of candles is in memory at any time. What does grow during a
run is the list of orders, and the chart lines if you asked for charts.

## Map 3: inside the FIFO queue

The queue is a ring of 8 boxes. Nobody makes or throws away boxes during a run.

```mermaid
flowchart LR
    B2["Worker 2<br/>the calculator"]
    X4["Box 4<br/>being filled"]
    X3["Box 3<br/>full"]
    X2["Box 2<br/>full, read next"]
    X1["Box 1<br/>being read"]
    T3["Worker 3<br/>the trader"]
    X5["Boxes 5 to 8<br/>empty"]
    B2 ==>|"fills"| X4
    X4 --- X3 --- X2 --- X1
    X1 ==>|"reads"| T3
    T3 -.->|"'box 1 is empty again'"| X5
    X5 -.->|"next box to fill"| B2
    classDef busy fill:#dff3ea,stroke:#2f8f6b,color:#123
    classDef own fill:#f4f5f7,stroke:#9aa3ad,color:#123
    class X1,X2,X3,X4,X5 busy
    class B2,T3 own
```

- **One owner at a time:** a box belongs to either worker 2 or worker 3, never
  both. That is why they can share memory without damaging each other's work.
- **They signal with two counters:** "boxes filled" and "boxes finished". Each
  worker changes only its own counter and reads the other's.
- **If the trader is slow,** all 8 boxes fill up and the calculator waits. If the
  calculator is slow, the trader waits. The queue itself never grows.
- **Size:** 8 boxes of 64 moments is 256 minutes of trading, just over 4 hours.
  Both numbers are in `backtest.toml`.

## Map 4: one backtest in NautilusTrader

One worker does everything, one candle at a time. It finishes all the steps for
one candle of one instrument before touching the next. Candles do not pass through
a queue, because there is no second worker to hand them to.

```mermaid
%%{init: {"flowchart": {"wrappingWidth": 360}}}%%
flowchart TB
    F[("Candle files on disk<br/>compressed")]
    L["Candles in memory<br/>100,000 at a time, or all of them<br/>Python: one object per candle<br/>Rust: one long list"]
    subgraph ONE["ONE WORKER repeats this for every candle"]
        direction TB
        X["Step 1: pretend exchange<br/>checks waiting orders against the<br/>candle's open, high, low and close"]
        E["Step 2: data engine<br/>receives the candle"]
        H[("Cache: shared notebook<br/>last 10,000 candles per instrument<br/>orders, positions, accounts")]
        U["Step 3: message bus<br/>who asked for this candle?"]
        S["Step 4: your strategy<br/>updates its averages<br/>did they cross?"]
        C[/"FIFO QUEUE for orders<br/>they wait until step 4 ends"/]
        K["Step 5: risk check<br/>is this order allowed?"]
        X ==> E
        E -->|"copies the candle in"| H
        E ==> U
        U ==>|"lets the strategy see it"| S
        H ==>|"looks things up"| S
        S -.->|"buy or sell"| C
        C -.-> K
        K -.->|"fills at the closing price"| X
        X -.->|"filled: recorded here"| H
    end
    F -->|"unpacked into memory"| L
    L ==>|"looks at one candle"| X
    classDef shared fill:#dff3ea,stroke:#2f8f6b,color:#123
    classDef own fill:#f4f5f7,stroke:#9aa3ad,color:#123
    classDef frame fill:#fbfbfc,stroke:#c3c9d0,color:#123
    class H,C shared
    class F,L,X,E,U,S,K own
    class ONE frame
```

- **Cache:** a notebook that every part can read. It is convenient for strategies,
  but it has to be updated for every candle.
- **Message bus:** a notice board. Parts say what they want to hear about and the
  bus calls them. This makes it easy to add parts, at a small cost per candle.
- **Its FIFO queue holds orders, not candles.** It is a to-do list for the same
  worker, so nothing crosses between threads.
- **No domain sockets** are used in a backtest.

## The main differences

| | This engine | NautilusTrader |
|---|---|---|
| Workers | 3, at the same time | 1 for the whole trading loop |
| Handled in one go | One minute of all instruments | One candle of one instrument |
| Candles waiting | FIFO queue of 8 reused boxes | List of 100,000 or more |
| Kept while running | Latest prices and averages for the strategy, plus the recent prices the indicators need. Past candles too, as many as your strategy asks for | Last 10,000 candles per instrument |
| Who works out the averages | The engine, before the strategy | The strategy itself |
| Orders fill at | The next opening price | The same candle's close |
