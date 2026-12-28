# Cache overview

Currently, cache system's responsibility is to optimize access to index on disk
by storing in memory recently accessed data, as to avoid excess reads.
Data is stored in most cases in near-raw format, just after unpacking.

Core concepts:
- `cache.Cache`: single cache instance, mimicking generic map with uint32 keys;
- `cache.bucket`: interface, implemented by `Cache` and used by `Cleaner`;
- `cache.Cleaner`: keeps collection of `bucket`s, implements cleaning
- A layer groups cached data by type.
- `frac.SealedIndexCache`: one for a fraction. Keeps together `Cache` instances
  for this fraction, one per layer;
- `fracmanager.CacheMaintainer`: keeps all `Cleaner`s, is responsible
  for maintaining size, logging and creating new `SealedIndexCache`s.

Overall, there are two parallel layouts.

First, every fraction has its own `SealedIndexCache`, which holds reference
to all related `Cache` instances, allowing fraction (and its substructures)
access to cache, and to stored on disk index through it.

Second, `FracManager` holds reference to `CacheMaintainer` which performs all
the maintenance through respective `Cleaner`s. Each `Cleaner` not necessarily
represent single layer, though every layer is maintained by one `Cleaner`.

Package `cache` is implemented independently of other packages,
with encapsulation in mind.

On the other hand, `SealedIndexCache` and `CacheMaintainer` bind it to
our layers, limits and workflow.

# Cache layers

See [Index File Format](./format-index-file.md).

The cache has nine layers.
- `index`: also called `Registry`, contains information on the fraction index
  file layout;
- `tokens`: all the tokens from all the indexed fields in docs in fraction;
- `lids`: for every token list of lids that match it;
- `token_table` holds the lookup table for token blocks.
- `expr_tids` stores token IDs for expressions.
- `docblock` stores document blocks read during Fetch.
- `mids`, `rids`, `params`: mid, rid and position (docs block index, doc offset)
  of every lid, allowing to identify and locate corresponding doc.

`Cache` instances related to same layer are maintained by the same `Cleaner`.
`CacheMaintainer` uses seven cleaners. The `mids`, `rids` and `params` layers share
one cleaner. Each of the other layers has its own cleaner.

They are separated this way due to their relative loads. `lids` have very big
values and are accessed often. `tokens` instead have very big amount of small
values, and are accessed often too. Other layers do not match, and thus can be
combined as to provide some basic level of protection against being purged by
`lids` or `tokens`, which in turn require protection from each other.

### Layer sizes

Each cleaner receives a share of 90% of `resources.cache_size` in proportion to
its weight. The remaining 10% is reserved for spikes. See
[`resources.cache_weights`](../02-configuration.md#веса-групп-кэша) for defaults.

# Interface

`Cache` has one basic access method, that being `Get`.
It takes the key and the factory function that will be called to create
new value if the key is not present. The value type is generic.

The second access method is `GetWithError`. This one allows factory function
to return error instead of value, which will not be saved in cache,
but passed through.

`Cache` can store any type of values inside, and `SealedIndexCache`
holds the exact instances, specialized for layer-related structures.

# Internals

Current implementation has one `mu sync.Mutex` for each `Cache` instance,
serving as a global lock. Under protection of this lock atomic operations
are performed, accessing and modifying the data.

Simple access to cache is designed to take lock only for brief periods of time.
Some other whole-cache-related operations, like getting stats or cleaning,
are allowed to take lock for longer times, given this doesn't trouble
simple accesses.

In most cases access requires only one such period. Adding new value
to the cache takes two though. Creation of the corresponding value takes time,
and thus we only need lock in the beginning and in the end. Rarely,
in case of panics (or returned error) in provided factory function,
it can take more lock/unlock cycles.

Data is stored in `entry` objects, which are referenced from
`payload map[uint32]*entry[V]`. Each `Cleaner` groups entries into generations for eviction.

### Entries

Internally, cache operates on `entry` objects, which represent stored
`value V` with some cache-related information:
- `wg *sync.WaitGroup`. This one is of most importance, as it is used to
  wait for value creation, and indicates whether it was successful.
  It's initialized with `Add(1)`.
- `gen *Generation` links entry to its generation.
  `nil` until `value` is loaded. The only one that keeps changing and
  cannot be accessed without lock even when `wg` is `nil` or waited on.
- `size` contains size of the loaded value.

All entry changes are done under `Cache.mu` lock, and between locks
each entry can be in one of the following states:
1. Not present. There's no value nor entry for this key,
   as it wasn't accessed since cache creation, or was cleared.
2. Entry is present, `wg` is not `nil`, but `Done()` wasn't yet called.
   It means that this key was recently accessed,
   and the value for it is being created right now.
   There may be some pending accesses that wait on `wg`.
   `gen` and `size` are not initialized.
3. Entry is present, `wg` is `nil`.
   This means the entry is valid, and `value` can be returned.
   `gen` and `size` have correct values.
4. Entry has `wg`, `Done()` was already called.
   This indicates that entry is invalid. In this case it's not present
   in `payload` map and exists only because someone may be waiting on it.
   Entry gets into this state if the function responsible for value creation
   has panicked, or returned error. The entry was then marked as invalid
   and removed, and is to be created again by someone else.
   `gen` and `size` are both not initialized.
   Everyone waiting on this `wg` should reattempt access, possibly creating
   new entry themselves.

### Поколения

У каждого `Cleaner` два сегмента с общим лимитом в байтах. У каждого сегмента
есть текущее поколение и очередь закрытых поколений. Они общие для всех
бакетов этого `Cleaner`.

- После успешной загрузки запись попадает в текущее поколение `probation`.
- Чтение готовой записи через `ConcurrentCache` переносит её в текущее
  поколение `protected`. Ожидание чужой загрузки и чтение из локального
  кэша `Session` оставляют запись на месте.
- Если `protected` занимает больше 80% лимита, `Cleaner` переносит его старейшие
  поколения в конец очереди `probation`. Для этого достаточно переставить
  указатели на поколения. Сегмент `probation` может занять всё свободное место.

### Очистка

Фоновый цикл периодически проверяет оба сегмента. Если текущее поколение
достигло 5% общего лимита, при очередной проверке `Cleaner` закрывает его
и создаёт новое.

Когда суммарный размер превышает лимит, `Cleaner` помечает старейшие поколения
`probation` для вытеснения. Целевой объём очистки равен величине превышения
или 5% текущего размера кэша, если это больше. Каждый бакет удаляет записи,
которые к моменту очистки всё ещё принадлежат помеченным поколениям.

Вытеснение записей из `probation` не влияет на поколения в `protected`.
Они возвращаются в `probation`, только когда новые записи в `protected`
приводят к превышению его лимита.

Фоновый цикл также периодически удаляет пустые закрытые поколения
и освобождённые бакеты.

# Metrics

There are several metrics collected as to check cache health.
Each metric is collected separately for each layer.
- HitsTotal - access counter, when value was present
- MissTotal - access counter, when value was inserted by accessor
- MissLatency - counter of seconds me spend getting data when we miss cache
- PanicsTotal - access counter, when value wasn't inserted by accessor
- LockWaitsTotal - number of times initial lock for simple access
  wasn't acquired immediately, thus forcing rescheduling
- WaitTotal - number of times access method had to wait for someone else to
  put value into cache
- ReattemptsTotal - number of times access method had to reattempt due to entry
  invalidation
- SizeOccupied - counter of size of the values added to cache on miss
- SizeRead - counter of size of the values retrieved on hit
- SizeReleased - counter of size of data we released
- EntriesReleased - counter of entries removed from cache
- MapsRecreated - counter of events we recreate cache maps

As a rule, `TouchTotal = HitsTotal + MissTotal + PanicsTotal`.
Also `TotalSize = SizeOccupied - SizeReleased` and `TotalEntries = MissTotal - EntriesReleased`.
MissTotal and SizeOccupied are the metrics to optimize cache.
HitsTotal and SizeRead are the metrics to optimize cache use.
Rising WaitTotal means concurrent access to the same not-yet-cached value.

LockWaitsTotal ideally should be near-zero at all times and
shows cache internal efficiency in terms of concurrent access. This is the one
to check when implementing whole-cache-related operations.
PanicsTotal and ReattemptsTotal ideally should be near-zero at all times and
show problems with cache usage.