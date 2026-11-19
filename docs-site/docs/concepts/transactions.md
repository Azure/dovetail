---
title: Transactions
sidebar_position: 5
---

# Transactions

Transactions provide atomic compare-and-swap (CAS) operations. A transaction evaluates a set of conditions and executes one of two operation sets based on the result — all at a single [revision](/concepts/revisions). This is the same model as [etcd transactions](https://etcd.io/docs/v3.5/learning/api/#transaction).

<img src="/img/transaction.svg" alt="Transaction Structure" style={{maxWidth: '100%', margin: '24px 0'}} />

## Structure

A transaction has three parts:

1. **Compare** — A list of conditions to evaluate. All must be true for the success branch to execute.
2. **Success** — Operations to execute if all comparisons pass.
3. **Failure** — Operations to execute if any comparison fails.

Both success and failure branches can contain any combination of `Put`, `Range`, `DeleteRange`, and nested `Txn` operations.

## Compare Targets

| Target | Compares Against |
|--------|-----------------|
| **VALUE** | The byte content of the key. |
| **VERSION** | The number of modifications since the key was created. |
| **CREATE** | The [CreateRevision](/concepts/revisions) of the key. |
| **MOD** | The [ModRevision](/concepts/revisions) of the key. |
| **LEASE** | The [lease](/concepts/leases) ID attached to the key. |

Each compare checks a single key. If a compare sets `range_end`, it is ignored.

## Compare Operators

| Operator | Meaning |
|----------|---------|
| **EQUAL** | Target equals the provided value. |
| **NOT_EQUAL** | Target differs from the provided value. |
| **GREATER** | Target is greater than the provided value. |
| **LESS** | Target is less than the provided value. |

## Example: Atomic Update

A common pattern is read-modify-write with optimistic concurrency. The transaction only succeeds if the key hasn't been modified since it was read:

```bash
# Read the current value and its mod revision
etcdctl --endpoints=localhost:3379 get /counter -w json

# Atomically update only if mod revision hasn't changed
etcdctl --endpoints=localhost:3379 txn <<EOF
compares:
  mod("/counter") = "15"

success requests:
  put /counter "43"

failure requests:
  get /counter
EOF
```

If another client modified `/counter` between the read and the transaction, the transaction takes the failure branch and returns the current value, allowing the client to retry.

See the [etcd Transaction documentation](https://etcd.io/docs/v3.5/learning/api/#transaction) for full protocol details.
