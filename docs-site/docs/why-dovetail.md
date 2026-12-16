# Why Dovetail?

**Grow your Kubernetes clusters without multiplying the number of storage clusters you manage.** Dovetail gives the Kubernetes API server the [etcd v3 storage API](/developer-guide/etcd-api) it expects, with PostgreSQL behind it. You can expand capacity for one large cluster or share database infrastructure across a fleet.

## Scale Kubernetes beyond 5,000 nodes

Kubernetes [supports clusters of up to 5,000 nodes](https://kubernetes.io/docs/setup/best-practices/cluster-large/). Beyond that scale, even routine activity puts pressure on storage. Every node renews its Lease. A large rollout adds bursts of Pod updates and Events while controllers watch for changes.

Dovetail batches writes and executes independent work in parallel. Each Dovetail instance also shares one stream of live changes across its watchers, so adding a watcher doesn't require another database reader.

**With the right control-plane architecture, clusters of 100,000 nodes are possible.** Dovetail addresses the storage bottleneck. Reaching that scale also takes an API server, scheduler, controllers and network sized for the workload.

## Store more Kubernetes objects {/* #storage-capacity */}

With Dovetail, **etcd’s database quota doesn’t limit how much Kubernetes state you can store**. Practical capacity depends on PostgreSQL’s storage and throughput and on how quickly the Kubernetes control plane can list, watch and update objects as your cluster grows.

The often-cited **etcd 8 GB database size limit** refers to [etcd’s recommendation of up to 8 GiB for normal deployments](https://etcd.io/docs/v3.6/dev-guide/limit/), not a hard ceiling.

Our [large dataset benchmark](/benchmarks#large-datasets) illustrates the difference. Dovetail handled random reads and conditional writes across **100 million keys with 95 GiB of values** in one PostgreSQL database. That was the largest dataset we tested, not a capacity limit.

## Scale up instead of splitting your cluster {/* #one-store-per-kubernetes-cluster */}

Moving Events and Leases to dedicated etcd clusters can isolate heavy write traffic. It also turns one storage cluster into three, each with its own backups and recovery procedures. For each cluster, operators must preserve Raft quorum during upgrades and member replacements and monitor leader elections and replication lag.

<img src="/img/resource-sharding.svg" alt="Separate etcd clusters for core resources, Events and Leases compared with one Dovetail store for all three." />

<span id="database-and-process-sizing" />

With Dovetail, you can keep those resources together. Give PostgreSQL more compute, memory or storage as demand grows, without changing where Kubernetes sends each kind of object.

<img src="/img/vertical-scaling.svg" alt="PostgreSQL capacity grows while the two Dovetail replicas stay in place." />

## Share infrastructure across a fleet {/* #sharing-postgresql-across-clusters */}

Even an idle Kubernetes cluster needs its state available. For a managed service running 100 clusters, a dedicated three-member etcd cluster for each means keeping **300 etcd members** running around the clock.

<span id="size-a-fleet" />

With two Dovetail replicas per cluster, the same fleet runs **200 Dovetail processes plus shared PostgreSQL primaries and standbys**. Each cluster keeps its [own database, credentials and endpoint](/admin-guide/namespace-management). You can pool spare capacity across smaller clusters and dedicate servers to customers who need independent performance or recovery schedules.

<img src="/img/fleet-consolidation.svg" alt="Three independent Kubernetes clusters use separate databases on shared PostgreSQL infrastructure." />

## Use the PostgreSQL tools you already know {/* #postgresql-operations */}

If your team already operates PostgreSQL, you can reuse the same [monitoring](/admin-guide/monitoring), [failover procedures](/admin-guide/postgresql#high-availability) and [backup tools](/admin-guide/backup-recovery) for Kubernetes state. Archived transaction logs let you restore a database to a point before an accidental change.

Dovetail also supports [selected PostgreSQL-compatible databases](/admin-guide/postgresql#distributed-postgresql-compatibility), but **we recommend PostgreSQL itself**. Dovetail uses advanced features such as range partitioning and real-time notifications that not every compatible database provides.

[Run Dovetail locally](/getting-started) · [Explore the benchmarks](/benchmarks) · [See the architecture](/intro#how-it-works)
