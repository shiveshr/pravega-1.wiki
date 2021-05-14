Proposals for identifying different potential bottlenecks in transactions and how we could mitigate them
Following are some of the broad areas of inefficiencies in our transaction design and i have taken a stab at making high level proposals for the same:

1. **Potentially ever growing backlog of unmerged transactions**

**Detail**: Transactions can be created in parallel by each writer independently. So multiple writers can independently and concurrently create transactions and then they submit those transactions for commits which are then performed asynchronously. These commit requests are all serialized by controller and performed one transaction at a time. This can lead to an ever growing backlog of `to-commit` transactions. 
The reason we commit one transaction at a time is twofold - we do not want transaction data across different segments to get interleaved. Second, we want to maintain an order on transcation commits. 

**Proposed solution**: 
Currently controller sends one merge segment at a time. Instead we could batch multiple merge segment requests into a single network call and send it over to segment store where it processes them in the order in which we send it. But this doesnt change the serial nature of merges, its just that we reduce the number of back and forth calls between controller and segment store and reduce the network traffic and latencies. So segment store needs to do more. 
Since a merge segment is a soft merge where we add a reference to txn segment in the stream segment. To improve merge performance a "batch" of txn segments, all the references could be added in one single write into stream segment. This will allow controller to actually send multiple txn segments, in specific order to be merged into a stream segment whereby making data from multiple txns available for consumption in a single go. This is perhaps going to be the most significant improvement to our transactions design and removes the throughput bottleneck. 

Controller currently has the ability to batch multiple transactions in a single workflow, it would just send that batch to segment store in a single request. And segment store will process it and based on my understanding there are some costs to sealing the segments which will be done serially on segment store but then we will save time on the merge aspect. 

2. **Remove createTxn phase** from controller, piggyback on client action to create txn resources.

To improve transaction latency we need to make transactions have as minimal number of steps as possible and quickly move to writing data. 
Presently controller orchestrates createTransaction phase where it creates txn metadata and segments. This can be entirely removed and the responsibility for creating transaction segments can be passed down to the client.
Client will still need to know which segments to create and for this they may need to contact controller to know the active segments. 
This step, even if performed for each transaction, can be very fast as it could read the stream metadata from cache. 

So if we offload responsibility of creating transaction segments off to client, we need to take care of consistency when multiple writers are working on the same transaction. For this we will need to journal the segments being used in the transaction and whenever commit is invoked, we should disallow new updates to the journal. Journal can be implemented using state synchronizer. Optimistic concurrency works here because typically we will have a single writer. 

The flow can look as follows:
1. Writer calls beginTxn -> call into controller to get txnId and epoch Segments. Controller records this txn id for Timeout Management. 
2. Application calls writeEvent, events are batched locally before transmitting. So before transmitting, if the segment wasnt created - journal the fact that this segment is going to be written to. If journal update succeeds, then proceed to create the txn segment and write into it. 
2.1 multiple journaling requests can be batched together on the writer if multiple segment creation requests are received. 
2.2 Modify SetupAppend to include an optional flag to create segment if it doesnt exist.
3. Writer calls commit into controller with the state of the journal. Controller acknowledges this request. 
4. controller asynchronously merges the txn segments (it only merges segments that were used in the transaction). This is optimized using proposal 1. 


Advantages over current design:
- Very lightweight createTxn phase. No pre creation of segments. 
- From applications perspective most time is spent in writes. Journal updates are batched and performed in background so user can keep pushing the writes which are buffered in memory on writer and flushed only after journal update and segment creation. 

tradeoffs:
- In worst case, we may end up making N journal updates if there are N segments in the transaction. Typically we should be able to batch and improve the writes to the journal.
- In worst case we do serial segment creation. 

3. **Transaction timeout management**

**Detail**: Controller tracks a transaction in memory for timeouts. This puts pressure on controller's memory, esp if there are large volumes of transactions. And in present design, there can be wasteful tracking of txn across multiple controller processes if different controllers receive pings at different times. 

**Proposed solution**: remove txn timeout tracking and do garbage collection periodically where a periodic job scans the transactions table for a stream and abort those whose leases have elapsed. This means txn resources are only reclaimed at specific times. Reduces memory pressures on controller for tracking txn timeouts. Now we could keep transaction leases at higher values by default and reduce the frequency of pings required. 

Tradeoff: The costs of keeping txn resources around for longer is offset by reduced memory pressures on controller service. 

4. **Excessive metadata requests** (nice to have. Future looking.)

**Nice to have**. 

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

