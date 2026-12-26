# Roadmap

## The idea

Apex-Ecosystem is a set of small, individually-real services that together answer one question honestly: *given a stream of raw exchange data, can you reconstruct exactly what happened, store it without ever leaking future information into the past, and measure how fast and correct each piece is — with real numbers, not claims?* That's a data-engineering and systems problem before it's anything else, which is why it's built as one.

## Why this shape

Each service is scoped to be independently real and useful — `core-ingest` doesn't need the feature store to exist to be worth building well, and it isn't waiting on anything downstream to be tested properly. The output of each one becomes the tested, trusted input to the next, so the connections between services are the actual point, not an afterthought bolted on at the end.

## Why I'm building it

The end target is quantitative-systems and data-engineering work specifically — the same low-latency, correctness-first engineering discipline shows up whether the consumer of this pipeline is a trading strategy or any other latency-sensitive, correctness-critical system. The specific domain (limit order books, backtesting) is the sharpest way I know to force myself to build every piece to a standard where "it mostly works" isn't good enough — a wrong reconstruction or a leaky feature store doesn't fail loudly, it fails by quietly giving you a confident wrong answer, which is exactly the kind of mistake worth learning to systematically prevent.

## Ecosystem Architecture

The project is structured into distinct phases, prioritizing foundational data engineering and latency tracking before advancing into quantitative modeling and risk simulation.

```mermaid
flowchart LR
    subgraph Phase0["Phase 0: Spine"]
        P1["Core-Ingest"]
        P3["Observa-Mesh"]
    end
    subgraph Phase1["Phase 1: QD/DE — priority #1"]
        P2["Chronos-Store"]
        P8a["LOB-Constructor ch.1-4"]
    end
    subgraph Phase2["Phase 2: DS/ML-finance — priority #2"]
        P6["Arbiter"]
        P4["Sentinel"]
        P7["Syn-Tabular"]
    end
    subgraph Phase3["Phase 3: Quant Risk — priority #3"]
        P10a["Apex-Sim ch.1-3 (historical)"]
    end
    subgraph Phase4["Phase 4: Quant Researcher — priority #4 + integration"]
        P5["Causal-Grapher + paper"]
        P9["Diff-Market (CVAE)"]
        P10b["Apex-Sim ch.4-7 (full)"]
    end

    P1 --> P2
    P1 --> P8a
    P3 -. instruments .-> P1
    P3 -. instruments .-> P2
    P2 --> P4
    P2 --> P7
    P6 -. grades .-> P10b
    P8a --> P10a
    P8a --> P9
    P5 --> P10b
    P9 --> P10b
    P10a --> P10b
```
