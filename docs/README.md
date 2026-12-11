# Summary

LineairDB is a C++ fast transactional key-value storage library.
It provides transaction processing for multiple keys with guarantees of both **strict serializability (linearizability)** and **recoverability** (see [Correctness](#Correctness) to further details of these properties).
LineairDB provides optimistic concurrency control (Silo [[Tu13](http://db.csail.mit.edu/pubs/silo.pdf)], the default) and two-phase locking (see [Concurrency control](#ConcurrencyControl)).

#### Notes

- LineairDB is not an SQL (Relational) database.
- There is no client-server support in the library (i.e., LineairDB is an embedded database).

# Design {#Design}

LineairDB fully adopts and benefits from the **Epoch Framework** [[Tu13], [Chandramouli18]].
Briefly, the epoch framework divides the wall-clock time into _epochs_ and assign each epoch into each transaction.
(i.e., epoch framework groups running transactions).
LineairDB uses the Epoch Framework in the followings:

1.  Epoch-based group commit of transactions
2.  RCU-QSBR-like garbage collection of storage
3.  Epoch-based checkpoint recovery
4.  Epoch-based range/point index

The Epoch Framework provides advantages in both correctness and performance.

## Correctness {#Correctness}

LineairDB assumes that the correctness properties of DBMS consist of [strict serializability] and [recoverability].

The Epoch framework is favorable for both property:

- For strict serializability, the number of "concurrent" transactions can increase because transactions in the same epoch commit together at the same time. This nature gives us some possibility of performance optimization (see [Concurrency control](#ConcurrencyControl)).
- For recoverability, we no longer have to worry about violating recoverability. Notably, epoch-based group commit has the constraint that all the logs of transactions in an epoch have to be persisted before the commit is returned. Hence, if a transaction reads a dirty value written by another running transaction, it does not commit before the writer commits because these two transactions are in the same epoch. This nature also enables [early lock release] of the exclusive lock.

#### Why "strict" serializability?

Why do we need "strict" serializability?
LineairDB is an embedded single-node database and thus is (not strict) serializability good enough?
Note that serializability theory permits to change orders among non-concurrent transactions.
For instance, a serializable database allows all transactions to read from and write into any arbitrary version.
More precisely, a transaction may always read the initial values, even if there exist some newer versions, and also can always write older versions than the initial values. Most users can not accept this behavior because
even if several years may have passed after the initialization of DBMS, not strictly serializable databases allow such unacceptable results.
Concurrency control protocols satisfying strict serializability _never_ change the order of transactions when they are not concurrent.

## Concurrency control {#ConcurrencyControl}

LineairDB provides Silo [[Tu13](http://db.csail.mit.edu/pubs/silo.pdf)] (`Config::ConcurrencyControl::Silo`, the default) and two-phase locking with no-wait deadlock avoidance (`Config::ConcurrencyControl::TwoPhaseLocking`).

Earlier versions also provided SiloNWR, an extension of Silo with the _"Non-visible Write Rule"_ (NWR): it reordered concurrent transactions of an epoch and omitted blind writes (see the research paper [at this link](https://arxiv.org/abs/1904.08119)).
It has been removed: as implemented, its omission could commit histories that no serial order explains, and could lose a write already reported as committed after another transaction aborted.

# Example

The following is a simple example code of how to use LineairDB.
Here we are not dealing with a multi-threaded environment; however, LineairDB is basically designed to be thread-safe.
That is, it is allowed to invoke LineairDB::Database::ExecuteTransaction by multiple threads in parallel.

\include example/example.cpp

# Roadmap

The LineairDB project roadmap is available at [Roadmap](docs/roadmap.md)

# Benchmark Results {#Benchmark}

The followings are our benchmark results.
This is a modified benchmark of [YCSB-A]; unlike official YCSB in which a transaction operates a single key, each transaction operates on four keys in our benchmark.

This benchmark is executed in the following environments:

|                              |                                                   |
| ---------------------------- | ------------------------------------------------- |
| CPU                          | four Intel Xeon E7-8870 (total 144 logical cores) |
| Memory                       | 1TB (no swap-out)                                 |
| YCSB Table size              | 100K                                              |
| YCSB Record size             | 8-bytes                                           |
| Epoch size                   | 1000ms                                            |
| Contention (θ)               | 0.9 (highly contended)                            |
| # of threads to process txns | 70                                                |

#### YCSB-A

<img src=./epoch1000.json.png width=400px/>

These results were measured with SiloNWR, which achieved this performance by omitting transactions without exclusive lockings.
Note that YCSB-A has an operation ratio of Read 50% and (Blind) Write 50%; that is, this is a fairly favorable setting for NWR-protocols.
SiloNWR has since been removed: as implemented, its omission of blind writes could commit histories that no serial order explains, and could lose a write already reported as committed after another transaction aborted. The default protocol is now Silo; two-phase locking (`TwoPhaseLocking`) is also provided.

<!-- References -->

[ycsb-a]: https://github.com/brianfrankcooper/YCSB
[strict serializability]: https://fauna.com/blog/serializability-vs-strict-serializability-the-dirty-secret-of-database-isolation-levels
[recoverability]: https://dl.acm.org/doi/abs/10.1145/42267.42272
[early lock release]: https://dl.acm.org/doi/pdf/10.14778/1920841.1920928
[tu13]: https://dl.acm.org/doi/10.1145/2517349.2522713
[chandramouli18]: https://www.microsoft.com/en-us/research/uploads/prod/2018/03/faster-sigmod18.pdf

\copyright
Copyright (c) 2020 Nippon Telegraph and Telephone Corporation.
Licensed under the Apache License, Version 2.0 (the "License").
