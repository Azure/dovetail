---
title: Transactions
sidebar_position: 5
---

# Transactions

Transactions provide atomic compare-and-swap (CAS) operations. All writes in the selected branch, including nested writes, share one [revision](/concepts/revisions). A failed comparison selects the failure branch, which can itself write data.

<img src="/img/transaction.svg" alt="Transaction Structure" style={{maxWidth: '100%', margin: '24px 0'}} />

## Structure

A transaction has three parts:

1. **Compare** — A list of conditions to evaluate. All must be true for the success branch to execute.
2. **Success** — Operations to execute if all comparisons pass.
3. **Failure** — Operations to execute if any comparison fails.

Both branches can contain `Put`, `Range`, `DeleteRange`, and nested `Txn` operations. Dovetail validates both branches before execution. A put cannot overlap another put or a delete on the same execution path. Mutually exclusive branches may put the same key. Deletes may overlap; each counts only keys it actually removes.

## Compare Targets

| Target | Compares Against |
|--------|-----------------|
| **VALUE** | The byte content of the key. |
| **VERSION** | The key's version, starting at 1 on creation or re-creation. |
| **CREATE** | The [CreateRevision](/concepts/revisions) of the key. |
| **MOD** | The [ModRevision](/concepts/revisions) of the key. |
| **LEASE** | The [lease](/concepts/leases) ID attached to the key. |

Each compare checks a single key. If a compare sets `range_end`, it is ignored. For a missing key the numeric targets are zero and `VALUE` comparisons always fail, even `NOT_EQUAL`. Use `VERSION = 0` to check for absence.

## Compare Operators

| Operator | Meaning |
|----------|---------|
| **EQUAL** | Target equals the provided value. |
| **NOT_EQUAL** | Target differs from the provided value. |
| **GREATER** | Target is greater than the provided value. |
| **LESS** | Target is less than the provided value. |

## Example: Atomic Update

Suppose the read below returns `42` with `mod_revision` 15. Substitute the key's actual `mod_revision` (not the response header revision) and desired value. The blank lines separate and terminate the three input sections for `etcdctl txn`.

```bash
# Read the current value and its mod revision
etcdctl --endpoints=localhost:3379 get /counter -w json

# Atomically update only if mod revision hasn't changed
etcdctl --endpoints=localhost:3379 txn <<'EOF'
mod("/counter") = "15"

put /counter 43

get /counter

EOF
```

If another client modified `/counter` between the read and the transaction, the transaction takes the failure branch and returns the current value, allowing the client to retry.

See the [etcd Transaction documentation](https://etcd.io/docs/v3.5/learning/api/#transaction) for full protocol details.
