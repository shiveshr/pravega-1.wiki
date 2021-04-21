Proposals for identifying different potential bottlenecks in transactions and how we could mitigate them
Following are some of the broad areas of inefficiencies in our transaction design and i have taken a stab at making high level proposals for the same:

1. **Potentially ever growing backlog of unmerged transactions**

**Detail**: Transactions can be created in parallel by each writer independently. So multiple writers can independently and concurrently create transactions and then they submit those transactions for commits which are then performed asynchronously. These commit requests are all serialized by controller and performed one transaction at a time. This can lead to an ever growing backlog of `to-commit` transactions. 
The reason we commit one transaction at a time is twofold - we do not want transaction data across different segments to get interleaved. Second, we want to maintain an order on transcation commits. 

**Proposed solution**: 
Currently controller sends one merge segment at a time. Instead we could batch multiple merge segment requests into a single network call and send it over to segment store where it processes them in the order in which we send it. But this doesnt change the serial nature of merges, its just that we reduce the number of back and forth calls between controller and segment store and reduce the network traffic and latencies. So segment store needs to do more. 
Since a merge segment is a soft merge where we add a reference to txn segment in the stream segment. To improve merge performance a "batch" of txn segments, all the references could be added in one single write into stream segment. This will allow controller to actually send multiple txn segments, in specific order to be merged into a stream segment whereby making data from multiple txns available for consumption in a single go. This is perhaps going to be the most significant improvement to our transactions design and removes the throughput bottleneck. 

Controller currently has the ability to batch multiple transactions in a single workflow, it would just send that batch to segment store in a single request. And segment store will process it and based on my understanding there are some costs to sealing the segments which will be done serially on segment store but then we will save time on the merge aspect. 

2. **Remove createTxn phase** from controller, piggyback on client action to create txn resources 
To improve transaction latency we need to make transactions have as minimal number of steps as possible and quickly move to writing data. 
Presently controller orchestrates createTransaction phase where it creates txn metadata and segments. This can be entirely removed and the responsibility for creating transcation segments can be passed down to the client.
Client will still need to know which segments to create and for this they may need to contact controller to know the active segments. 
This step, even if performed for each transaction, can be very fast as it could read the stream metadata from cache. We can go one better, and make this call from TransactionWriter periodically and cache the received value. Each begin transaction could use this cached value. Since we have rolling txn, its got us covered. 
Now begin txn will get the epoch. Client will need to generate a unique txnid, which can be a uuid. it also needs to encode the epoch information in the txn id. This can be done by adding 32 bits to the txnid for the epoch. 

**Details**
1. Remove createTxn phase from controller.
2. Modify SetupAppend to include an optional flag to create segment if it doesnt exist.
3. add TTL to create segment api and periodically gc segments whose time has expired. Note: TTL is optional and we will only use it on transction segments. 
4. Remove ping and transaction timeout management from controller. Controller learns about txn only when a commit or abort is issued on it. 
5. encode epoch into txnid (make txnid 160 bit from 128 bit).

Detailed flow:

1. Client calls controller -> getActiveEpoch => epoch number+segments // fast, typically served from cache. And client can cache this value for few seconds and refresh it periodically. so its not called for each transaction. 
2. Client Chooses random txn id and lazily creates txn segments and writes to them. Creation of txn segment is merged with SetupAppend call. So one call creates a new segment and returns AppendSetup. 
3. Client now writes to this segment. After completing all writes into txn, client asks controller to commitTxn(txnId+epoch).
4. Controller acknowledges and asynchronously performs the merge of txn segments across stream segments with optimization for batching multiple txns in a single workflow for higher throughput (proposal 1).

Advantages over current design:

- Very lightweight createTxn phase.
- From applications perspective most time is spent in writes. 
- Controller to only perform asynchronous merges. It isnt involved in txn lifecycle until it is ready to be committed.
- No overheads of txn metadata management and tracking of txn for timeouts. no pings. check txn status only for txns for which commits have been requested.

tradeoffs:

- potential resource leaks as controller no longer tracks txns. If client fails after creating some txn segment, these segments need to be GC'd eventually.
Segment store may need to include some gc mechanism for segments. createSegment can include TTL unless merged.
How to handle consistency - say controller has ack'd commit, but txn segment hasnt been merged yet. this should not be gc'd.
Segment store doesnt automatically gc segments. Instead, it notifies controller about segments that can be gc'd as they have outlived their TTL. (this can be done in same way that segment stores send scale signals to controller).
controller can explicitly verify if these segments are GC'able and issue deletes for them.

- client to segment store latency may be higher than controller to segment store latency (cluster internal call). so create segment latency on client can be higher. But we piggyback on setup append and pipeline create and setup append requests. So this may be ok. But we need to understand its feasibility.

- Seal Stream: Seal stream workflow currently waits for all open transactions to complete. It attempts to opportunistically abort them and wait for those that have been marked to be committed.
with new approach we will not know about txns which have not been marked for commit. so if a stream is sealed, and user had not issued a commit, such transactions will fail in their attempt to commit. which is fine and same as someone attempting to write into a stream and failing. But we need to handle the race between a stream getting sealed asynchronously and us attempting to commit transactions. 
This can be done by actually storing all txn marked for commit into a separate table segment. And seal stream workflow should fenceout or delete this table segment for newer writes the moment sealing starts.
this way any more txn cannot be attempted to be committed once sealing starts.. and all those marked for commit will be committed before seal completes.



3. **Potential for underutilized resource provisioning**

**Detail**: Controller provisions all txn segments upfront during createTxn phase while application may only use a small subset of these segments to write data to. 

**Proposed solution**: Lazily create txn segments when some data needs to be written to.

Client: Lazily create txn segment if not created already. During commit inform controller about txn segments to merge to. 
Controller: Do not create txn segments during create phase. Merge segments that client says it wrote to. 

Tradeoff: Presently controller creates these segments concurrently (at least degree of parallelism depends on number of different segment containers involved). If client creates these segments lazily then it would create a segment on the need basis when first write to such a segment needs to be made. this can increase the write latencies as they may involve creation of txn segments serially. But it avoids creating segments that were never written to and saves on efforts to commit such segments too. 

Minimum fix: do not create all connections to all segments during the begin txn phase which is anyway done serially. instead establish connection on the need basis. 

4. **Excessive metadata requests**
**Nice to have** may not be relevant if we actually implement `2`. 
**Detail**: Transaction metadata is mutable, so there is little opportunity to cache it. Hence each of - pingTxn, commitTxn and checkTxnStatus results in metadata calls to segment store. 
If there are large volumes of open or committing/aborting transactions then user application could be generating requests for each of these resulting in a lot of queries on metadata. This puts a lot of pressure on segment store.  

**Proposed Solution**: Create a distributed transaction metadata write thru cache layer which is responsible for txn metadata and caches it. The txns could be partitioned across multiple service instances using a consistent hashing scheme where we hash txns into buckets and then have bucket ownership to service instances based on consistent hashing. 
This service will perform two functions: keep the txn metadata cached. And track txn for timeouts. This will avoid any ping txn requests going to table store. Do note that we are still going to make some store calls for each unique transaction. but the number of calls for each unique transaction can be reduced (pings and check txn status and getTxnRecord during commit/abort and all be served from the cache).  

Tradeoff: Whenever a txn metadata is evicted from cache or there is a rebalance, we could lose the timeout related information but that is acceptable. We currently can get into similar situation if the controller tracking the txn crashes and another controller decides to track it. It does so by initiating the tracking of txn for its full lease period. 

Similarly check txn status will be served from the cache and avoid hitting segment store as its only a read from the cache. The cache consistency is ensured by partitioning and write thru nature of cache which writes to segment store and then updates the cache locally. But during rebalancing of transaction it can become tricky. 
So transactions will be cached to buckets.. and buckets are owned by service instance. we create lots of buckets and lots of virtual service instances. and during rebalance the bucket is rebalanced. In case of clean shutdown, the previous service instance will relinquish ownership of bucket and new service will take ownership. This will be coordinated via zookeeper. 
In case of session lost/network partition, an older instance could continue to assume it is the owner for a txn metadata while the ownership could have been taken up by new service instance. This could lead to either stale data being served from the cache or old owner updating the underlying data. For this we need to fence the data too. To fence it, we could make sure that whenever cache does a cache load, it then performs a fence update into the store too. So new cache would have fenced out the old cache with its update. The case where old service does not have an entry in the cache and loads it and then updates it, it could be avoided by first guaranteeing ownership of bucket. if bucket ownership was lost then it wont even attempt to fence. if ownership was lost after it was checked, then either new owner will beat this update OR new owner will fetch the updated value and then update again. 
With this scheme the service can act as a write thru cache for txn metadata and significantly reduce the segment store memory pressures. 

In future we can decide to extend this distributed cache layer to cover all metadata and not just txn metadata. Or at least watermarking metadata, which also has similar characteristics and can enable watermarking to be completely performed from the data in the cache layer.

4. **Transaction timeout management**
**may not be relevant if we actually implement `2`. **

**Detail**: Controller tracks a transaction in memory for timeouts. This puts pressure on controller's memory, esp if there are large volumes of transactions. And in present design, there can be wasteful tracking of txn across multiple controller processes if different controllers receive pings at different times. 
The soluton for `3` will take care of duplicate tracking but we could do better and not do any tracking at all. 

**Proposed solution**: remove txn timeout tracking and do garbage collection periodically where a periodic job scans the transactions table for a stream and abort those whose leases have elapsed. This means txn resources are only reclaimed at specific times. Reduces memory pressures on controller for tracking txn timeouts. Now we could keep transaction leases at higher values by default and reduce the frequency of pings required. 

Tradeoff: The costs of keeping txn resources around for longer is offset by reduced memory pressures on controller service. 

5. **Transaction Count metric**
**more like a bug**
**Detail**: This is a small change required to improve the open transaction count metric computation. The transaction metric count currently scans all keys in a table and then does a count. This is wasteful and costly. 
**Proposed Solution**: If segment store could expose a key count api and perform this key count more efficiently then we could improve the performance for this metric's computation. 


