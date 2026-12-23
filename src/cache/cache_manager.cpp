/**
 * @file cache_manager.cpp
 * @brief Cache manager implementation
 */

#include "cache/cache_manager.h"

#include <algorithm>

#include "cache/cache_key.h"
#include "utils/structured_log.h"

namespace mygramdb::cache {

CacheManager::CacheManager(const config::CacheConfig& cache_config, NgramConfigMap ngram_configs,
                           InvalidationQueue::WorkerThreadFactory worker_thread_factory)
    : enabled_(false),
      max_memory_bytes_(cache_config.max_memory_bytes),
      ttl_seconds_(cache_config.ttl_seconds),
      table_invalidation_strategy_(cache_config.invalidation_strategy == "table") {
  // Create the cache internals even when runtime enforcement starts disabled.
  // That lets SET cache.enabled=true enable caching without a server restart.
  query_cache_ = std::make_unique<QueryCache>(cache_config.max_memory_bytes, cache_config.min_query_cost_ms,
                                              ttl_seconds_, cache_config.compression_enabled,
                                              static_cast<size_t>(cache_config.eviction_batch_size), false);

  // Create invalidation manager
  invalidation_mgr_ = std::make_shared<InvalidationManager>(query_cache_.get());

  // Set eviction callback to clean up invalidation metadata. Per-key path
  // is used by Erase(); bulk paths (Clear/ClearTable/EvictForSpace/RefreshLRU)
  // route through the batch callback below to amortize the
  // InvalidationManager::mutex_ acquisition.
  query_cache_->SetIdentityEvictionCallback([this](const CacheEntryIdentity& identity) {
    if (invalidation_mgr_) {
      invalidation_mgr_->UnregisterCacheEntry(identity);
    }
  });

  // Batch eviction callback: takes InvalidationManager::mutex_ exactly once
  // for the whole batch instead of once per key. Bound to the same
  // invalidation_mgr_ as the per-key callback.
  query_cache_->SetBatchIdentityEvictionCallback([this](const std::vector<CacheEntryIdentity>& entries) {
    if (invalidation_mgr_) {
      invalidation_mgr_->UnregisterCacheEntryIdentities(entries);
    }
  });

  // Only publish the maintenance worker after all callbacks it can invoke are
  // installed. This removes the construction-time window where an eviction
  // could bypass InvalidationManager cleanup.
  const auto lru_start_result = query_cache_->StartBackgroundWorker();
  if (!lru_start_result) {
    mygram::utils::StructuredLog().Event("cache_lru_worker_start_failed").FieldError(lru_start_result.error()).Error();
  }

  // Create invalidation queue with per-table ngram settings
  invalidation_queue_ = std::make_unique<InvalidationQueue>(query_cache_.get(), invalidation_mgr_.get(),
                                                            std::move(ngram_configs), std::move(worker_thread_factory));
  invalidation_queue_->SetBatchSize(cache_config.invalidation.batch_size);
  invalidation_queue_->SetMaxDelay(cache_config.invalidation.max_delay_ms);
  invalidation_queue_->SetMaxQueueSize(cache_config.invalidation.max_queue_size);
  if (cache_config.enabled && lru_start_result.has_value()) {
    const auto start_result = invalidation_queue_->Start();
    if (start_result.has_value()) {
      enabled_.store(true, std::memory_order_release);
    } else {
      mygram::utils::StructuredLog()
          .Event("cache_invalidation_worker_start_failed")
          .Field("error", start_result.error().message())
          .Error();
    }
  }
}

CacheManager::~CacheManager() {
  if (invalidation_queue_) {
    invalidation_queue_->Stop();
  }
  // Explicitly destroy query_cache_ first. QueryCache::~QueryCache() joins the
  // LRU background worker before returning, so eviction callbacks can keep
  // referencing invalidation_mgr_ until the cache is fully torn down. Do not
  // rewrite callbacks here: QueryCache invokes them outside its mutex, and the
  // callback setters are intentionally not synchronized.
  query_cache_.reset();
  if (invalidation_mgr_) {
    invalidation_mgr_->Clear();
  }
}

CacheManager::PendingInsert::PendingInsert(CacheEntryIdentity identity,
                                           std::shared_ptr<InvalidationManager> invalidation_manager)
    : identity_(identity), invalidation_manager_(std::move(invalidation_manager)), active_(true) {}

CacheManager::PendingInsert::~PendingInsert() {
  Cancel();
}

CacheManager::PendingInsert::PendingInsert(PendingInsert&& other) noexcept
    : identity_(other.identity_),
      invalidation_manager_(std::move(other.invalidation_manager_)),
      active_(other.active_) {
  other.active_ = false;
}

CacheManager::PendingInsert& CacheManager::PendingInsert::operator=(PendingInsert&& other) noexcept {
  if (this != &other) {
    Cancel();
    identity_ = other.identity_;
    invalidation_manager_ = std::move(other.invalidation_manager_);
    active_ = other.active_;
    other.active_ = false;
  }
  return *this;
}

void CacheManager::PendingInsert::Cancel() noexcept {
  if (active_ && invalidation_manager_) {
    invalidation_manager_->CancelPendingCacheEntry(identity_);
  }
  active_ = false;
  invalidation_manager_.reset();
}

void CacheManager::PendingInsert::Consume() noexcept {
  active_ = false;
  invalidation_manager_.reset();
}

std::optional<CacheManager::ResolvedCacheKey> CacheManager::ResolveCacheKey(const query::Query& query) const {
  if (!enabled_ || !query_cache_) {
    return std::nullopt;
  }

  return ResolveCanonicalCacheKey(query);
}

std::optional<CacheManager::ResolvedCacheKey> CacheManager::ResolveCanonicalCacheKey(const query::Query& query) const {
  if (!query_cache_) {
    return std::nullopt;
  }

  // FACET caches its underlying DocId set and shares SEARCH's key namespace.
  if (query.type != query::QueryType::SEARCH && query.type != query::QueryType::COUNT &&
      query.type != query::QueryType::FACET) {
    return std::nullopt;
  }

  // Trust only table/index-aware canonical keys produced by search_pipeline.
  // Parser/default keys lack primary-key and normalization context.
  if (query.cache_key.has_value() && query.cache_key_is_canonical) {
    if (query.cache_key_discriminator.empty()) {
      return std::nullopt;
    }
    CacheKey key;
    key.hash_high = query.cache_key.value().first;
    key.hash_low = query.cache_key.value().second;
    return ResolvedCacheKey{key, query.cache_key_discriminator};
  }

  // CacheManager cannot reconstruct the index-specific text normalizer or the
  // boolean/fuzzy/synonym/verification semantic context. A parser-only
  // fallback key would therefore be ambiguous even if it included the table.
  return std::nullopt;
}

std::optional<std::vector<DocId>> CacheManager::Lookup(const query::Query& query) {
  auto key = ResolveCacheKey(query);
  if (!key.has_value()) {
    return std::nullopt;
  }

  return query_cache_->Lookup(key->key, key->discriminator);
}

std::optional<CacheLookupResult> CacheManager::LookupWithMetadata(const query::Query& query,
                                                                  const QueryCache::StalenessCheck& is_stale,
                                                                  QueryCache::LookupOutcome* outcome) {
  if (outcome != nullptr) {
    *outcome = QueryCache::LookupOutcome::kNotFound;
  }
  auto key = ResolveCacheKey(query);
  if (!key.has_value()) {
    return std::nullopt;
  }

  // InvalidationQueue marks affected identities synchronously before
  // Invalidate() returns. TableContext::generation_mutex serializes the full
  // binlog mutation + this immediate mark against request lookups, preserving
  // precise invalidation without turning every table mutation into a full
  // table-cache miss.
  QueryCache::LookupMetadata metadata;
  auto result = query_cache_->LookupWithMetadata(key->key, key->discriminator, metadata, is_stale);
  if (outcome != nullptr) {
    *outcome = metadata.outcome;
  }
  if (metadata.outcome == QueryCache::LookupOutcome::kStale) {
    // A resident stale payload would make the next Insert of this key a duplicate.
    std::lock_guard<std::mutex> serialize_lock(serialize_mutex_);
    query_cache_->Erase(CacheEntryIdentity{key->key, metadata.entry_generation});
  }
  if (!result.has_value()) {
    return std::nullopt;
  }
  // Package result with metadata
  CacheLookupResult lookup_result;
  lookup_result.results = std::move(result.value());
  lookup_result.query_cost_ms = metadata.query_cost_ms;
  lookup_result.created_at = metadata.created_at;
  lookup_result.entry_generation = metadata.entry_generation;

  return lookup_result;
}

bool CacheManager::Erase(const query::Query& query, uint64_t expected_entry_generation) {
  auto key = ResolveCacheKey(query);
  if (!key.has_value()) {
    return false;
  }
  std::lock_guard<std::mutex> serialize_lock(serialize_mutex_);
  return query_cache_ != nullptr && query_cache_->Erase(CacheEntryIdentity{key->key, expected_entry_generation});
}

bool CacheManager::Insert(const query::Query& query, const std::vector<DocId>& result,
                          const std::vector<std::string>& ngrams, double query_cost_ms, int ngram_size,
                          int kanji_ngram_size, bool cross_boundary_ngrams, bool invalidate_on_any_text_change) {
  return InsertIfVersion(query, result, ngrams, query_cost_ms, CaptureDataVersion(query.table), ngram_size,
                         kanji_ngram_size, cross_boundary_ngrams, invalidate_on_any_text_change);
}

std::optional<CacheManager::PendingInsert> CacheManager::BeginInsert(const query::Query& query,
                                                                     const std::vector<std::string>& ngrams,
                                                                     int ngram_size, int kanji_ngram_size,
                                                                     bool cross_boundary_ngrams,
                                                                     bool invalidate_on_any_text_change) {
  const auto resolved_key = ResolveCacheKey(query);
  if (!resolved_key.has_value() || !invalidation_mgr_ || !query_cache_ || !invalidation_queue_) {
    return std::nullopt;
  }

  CacheMetadata metadata;
  metadata.key = resolved_key->key;
  metadata.cache_discriminator = resolved_key->discriminator;
  metadata.table = query.table;
  metadata.ngrams = ngrams;
  metadata.filters = query.filters;
  metadata.ngram_size = ngram_size;
  metadata.kanji_ngram_size = kanji_ngram_size;
  metadata.cross_boundary_ngrams = cross_boundary_ngrams;
  metadata.has_not_terms = !query.not_terms.empty();
  metadata.invalidate_on_any_text_change = invalidate_on_any_text_change;

  std::lock_guard<std::mutex> serialize_lock(serialize_mutex_);
  if (!enabled_.load(std::memory_order_acquire)) {
    return std::nullopt;
  }

  const auto table_version_it = table_data_versions_.find(query.table);
  metadata.data_version = table_version_it == table_data_versions_.end()
                              ? last_global_clear_version_
                              : std::max(last_global_clear_version_, table_version_it->second);
  metadata.entry_generation = next_entry_generation_.fetch_add(1, std::memory_order_relaxed) + 1;
  const CacheEntryIdentity identity{resolved_key->key, metadata.entry_generation};
  const size_t index_bytes_before = invalidation_mgr_->MemoryUsage();
  if (!invalidation_mgr_->RegisterPendingCacheEntry(identity, std::move(metadata))) {
    return std::nullopt;
  }
  const size_t index_bytes_after = invalidation_mgr_->MemoryUsage();
  const size_t pending_bytes = index_bytes_after > index_bytes_before ? index_bytes_after - index_bytes_before : 0;

  // A registration too large for an empty cache must not flush the residents first.
  const bool can_fit = pending_bytes + invalidation_queue_->MemoryUsage() <= max_memory_bytes_;
  while (query_cache_->MemoryUsage() + invalidation_mgr_->MemoryUsage() + invalidation_queue_->MemoryUsage() >
         max_memory_bytes_) {
    if (!can_fit || query_cache_->EvictBatch(std::nullopt) == 0) {
      invalidation_mgr_->CancelPendingCacheEntry(identity);
      query_cache_->IncrementMemoryBudgetRejection();
      return std::nullopt;
    }
  }

  return PendingInsert(identity, invalidation_mgr_);
}

bool CacheManager::InsertIfPending(PendingInsert&& pending, const query::Query& query, const std::vector<DocId>& result,
                                   double query_cost_ms) {
  if (!pending.active_) {
    return false;
  }

  const auto resolved_key = ResolveCanonicalCacheKey(query);
  if (!resolved_key.has_value() || resolved_key->key != pending.identity_.key ||
      pending.invalidation_manager_.get() != invalidation_mgr_.get() || !query_cache_) {
    pending.Cancel();
    return false;
  }

  // Encode outside serialize_mutex_: only the registration transition needs it.
  auto payload = query_cache_->PreparePayload(pending.identity_.key, result, query_cost_ms);
  if (!payload.has_value()) {
    pending.Cancel();
    return false;
  }

  std::lock_guard<std::mutex> serialize_lock(serialize_mutex_);
  if (!invalidation_mgr_ || !invalidation_queue_) {
    pending.Cancel();
    return false;
  }

  CacheMetadata metadata;
  const auto copy_status =
      invalidation_mgr_->CopyPendingCacheMetadata(pending.identity_, resolved_key->discriminator, metadata);
  if (copy_status != InvalidationManager::PendingRegistrationStatus::kValid) {
    if (copy_status == InvalidationManager::PendingRegistrationStatus::kMissing ||
        copy_status == InvalidationManager::PendingRegistrationStatus::kInvalidated) {
      query_cache_->IncrementInvalidationRejection();
    }
    pending.Cancel();
    return false;
  }
  if (!enabled_.load(std::memory_order_acquire)) {
    pending.Cancel();
    return false;
  }

  const bool inserted =
      query_cache_->InsertPrepared(pending.identity_.key, std::move(*payload), metadata, query_cost_ms);
  if (inserted && after_query_cache_insert_hook_for_test_) {
    try {
      after_query_cache_insert_hook_for_test_();
    } catch (...) {
      query_cache_->EraseForAdmissionRollback(pending.identity_);
      pending.Cancel();
      throw;
    }
  }
  if (!inserted) {
    pending.Cancel();
    return false;
  }

  InvalidationManager::PendingRegistrationStatus promote_status;
  try {
    promote_status = invalidation_mgr_->PromotePendingCacheEntry(pending.identity_, resolved_key->discriminator);
  } catch (...) {
    // Promotion allocates the resident compatibility-index node before it
    // changes the pending metadata. On allocation failure, erase the exact
    // payload without a callback, cancel the still-pending registration, and
    // preserve the exception for the caller.
    query_cache_->EraseForAdmissionRollback(pending.identity_);
    pending.Cancel();
    throw;
  }
  if (promote_status != InvalidationManager::PendingRegistrationStatus::kValid) {
    query_cache_->Erase(pending.identity_);
    if (promote_status == InvalidationManager::PendingRegistrationStatus::kMissing ||
        promote_status == InvalidationManager::PendingRegistrationStatus::kInvalidated) {
      query_cache_->IncrementInvalidationRejection();
    }
    pending.Cancel();
    return false;
  }

  pending.Consume();
  return AdmitInsertedEntryLocked(CacheEntryIdentity{metadata.key, metadata.entry_generation});
}

uint64_t CacheManager::CaptureDataVersion(const std::string& table_name) const {
  std::lock_guard<std::mutex> serialize_lock(serialize_mutex_);
  auto it = table_data_versions_.find(table_name);
  if (it == table_data_versions_.end()) {
    return last_global_clear_version_;
  }
  return std::max(last_global_clear_version_, it->second);
}

bool CacheManager::InsertIfVersion(const query::Query& query, const std::vector<DocId>& result,
                                   const std::vector<std::string>& ngrams, double query_cost_ms,
                                   uint64_t expected_data_version, int ngram_size, int kanji_ngram_size,
                                   bool cross_boundary_ngrams, bool invalidate_on_any_text_change) {
  if (!enabled_ || !query_cache_ || !invalidation_mgr_) {
    return false;
  }

  // FACET caches its underlying DocId set and shares SEARCH's key namespace.
  if (query.type != query::QueryType::SEARCH && query.type != query::QueryType::COUNT &&
      query.type != query::QueryType::FACET) {
    return false;
  }

  // Use the same key derivation as Lookup to ensure consistency
  auto resolved_key = ResolveCacheKey(query);
  if (!resolved_key.has_value()) {
    return false;
  }
  const CacheKey key = resolved_key->key;

  // Prepare metadata for invalidation tracking.
  //
  // created_at / last_accessed are intentionally left default-constructed.
  // here. QueryCache::Insert() stamps them with std::chrono::steady_clock::now()
  // immediately before the entry enters cache_map_, and that is the
  // authoritative timestamp used for TTL accounting. InvalidationManager
  // copies only table/ngrams/ngram_size/kanji_ngram_size/cross_boundary_ngrams/
  // has_filters into its own InvalidationMetadata (see RegisterCacheEntry), so
  // it does not depend on created_at on this path.
  CacheMetadata metadata;
  metadata.key = key;
  metadata.cache_discriminator = resolved_key->discriminator;
  metadata.table = query.table;
  metadata.ngrams.assign(ngrams.begin(), ngrams.end());
  metadata.filters = query.filters;
  metadata.ngram_size = ngram_size;
  metadata.kanji_ngram_size = kanji_ngram_size;
  metadata.cross_boundary_ngrams = cross_boundary_ngrams;
  metadata.has_not_terms = !query.not_terms.empty();
  metadata.invalidate_on_any_text_change = invalidate_on_any_text_change;
  metadata.access_count = 0;

  // Encode outside serialize_mutex_: only the version check and registration need it.
  auto payload = query_cache_->PreparePayload(key, result, query_cost_ms);
  if (!payload.has_value()) {
    return false;
  }

  // Serialize Insert with Clear/ClearTable so that we never end up with a key
  // registered in InvalidationManager but not present in QueryCache (or vice
  // versa). See serialize_mutex_ doc in cache_manager.h.
  std::lock_guard<std::mutex> serialize_lock(serialize_mutex_);
  if (!enabled_.load(std::memory_order_acquire)) {
    return false;
  }
  const auto table_version_it = table_data_versions_.find(query.table);
  const uint64_t current_table_version = table_data_versions_.end() == table_version_it
                                             ? last_global_clear_version_
                                             : std::max(last_global_clear_version_, table_version_it->second);
  if (current_table_version != expected_data_version) {
    query_cache_->IncrementInvalidationRejection();
    return false;
  }
  metadata.data_version = expected_data_version;
  metadata.entry_generation = next_entry_generation_.fetch_add(1, std::memory_order_relaxed) + 1;

  // Insert into cache
  const bool inserted = query_cache_->InsertPrepared(key, std::move(*payload), metadata, query_cost_ms);
  if (inserted && after_query_cache_insert_hook_for_test_) {
    try {
      after_query_cache_insert_hook_for_test_();
    } catch (...) {
      query_cache_->EraseForAdmissionRollback(CacheEntryIdentity{key, metadata.entry_generation});
      throw;
    }
  }

  // Register with invalidation manager
  if (inserted) {
    const CacheEntryIdentity inserted_identity{key, metadata.entry_generation};
    try {
      invalidation_mgr_->RegisterCacheEntry(key, metadata);
    } catch (...) {
      // RegisterCacheEntry rolls back partial index updates. Remove the payload
      // without invoking a second, out-of-order invalidation callback.
      query_cache_->EraseForAdmissionRollback(inserted_identity);
      throw;
    }
    return AdmitInsertedEntryLocked(inserted_identity);
  }

  return inserted;
}

bool CacheManager::AdmitInsertedEntryLocked(const CacheEntryIdentity& identity) {
  while (query_cache_->MemoryUsage() + invalidation_mgr_->MemoryUsage() + invalidation_queue_->MemoryUsage() >
         max_memory_bytes_) {
    if (query_cache_->EvictBatch(identity) == 0) {
      // The protected new entry is the only one left to remove, so the
      // combined footprint cannot fit. Erase by incarnation to roll back both
      // payload and registration.
      query_cache_->EraseForAdmissionRollback(identity);
      invalidation_mgr_->UnregisterCacheEntry(identity);
      query_cache_->IncrementMemoryBudgetRejection();
      return false;
    }
  }

  const auto surviving_metadata = query_cache_->GetMetadata(identity.key);
  if (!surviving_metadata.has_value() || surviving_metadata->entry_generation != identity.generation) {
    // An LRU/TTL callback may run after payload insertion but before the
    // invalidation registration is published. Remove any late registration
    // for this exact incarnation before reporting the failed admission.
    invalidation_mgr_->UnregisterCacheEntry(identity);
    query_cache_->IncrementMemoryBudgetRejection();
    return false;
  }
  return true;
}

void CacheManager::Invalidate(const std::string& table_name, const std::string& old_text, const std::string& new_text,
                              bool filter_columns_changed) {
  if (!enabled_) {
    return;
  }

  if (table_invalidation_strategy_) {
    ClearTable(table_name);
    return;
  }

  if (!invalidation_queue_) {
    return;
  }

  // N-gram extraction is pure, so it runs before the mutation boundary; a
  // setting registered in between is extracted inside Enqueue.
  const ChangedNgrams changed_ngrams = invalidation_queue_->PrecomputeChangedNgrams(table_name, old_text, new_text);

  // Serialize the data-version update and synchronous pending/resident mark as
  // one mutation boundary with pending insert commit. The queue worker never
  // takes serialize_mutex_, so the worker remains independent of this lock.
  std::lock_guard<std::mutex> serialize_lock(serialize_mutex_);
  if (!enabled_.load(std::memory_order_acquire) || !invalidation_queue_) {
    return;
  }
  table_data_versions_[table_name] = data_version_.fetch_add(1, std::memory_order_acq_rel) + 1;

  // Enqueue for asynchronous invalidation while the mutation boundary remains
  // closed; Enqueue performs the immediate registration mark synchronously.
  invalidation_queue_->Enqueue(table_name, old_text, new_text, filter_columns_changed, &changed_ngrams);
}

void CacheManager::Clear() {
  if (!enabled_) {
    return;
  }

  // Serialize with Insert so that no key is added to InvalidationManager
  // between query_cache_->Clear() and invalidation_mgr_->Clear() that would
  // leave behind phantom metadata. See serialize_mutex_ doc in cache_manager.h.
  std::lock_guard<std::mutex> serialize_lock(serialize_mutex_);
  last_global_clear_version_ = data_version_.fetch_add(1, std::memory_order_acq_rel) + 1;
  table_data_versions_.clear();

  if (query_cache_) {
    // Clear() fires the eviction callbacks, which unregister every identity; the
    // invalidation_mgr_->Clear() below additionally releases index capacity.
    query_cache_->Clear();
  }
  if (invalidation_mgr_) {
    invalidation_mgr_->Clear();
  }
}

void CacheManager::ClearTable(const std::string& table_name) {
  if (!enabled_) {
    return;
  }

  // Serialize with Insert; same rationale as Clear(). See serialize_mutex_
  // doc in cache_manager.h.
  std::lock_guard<std::mutex> serialize_lock(serialize_mutex_);
  table_data_versions_[table_name] = data_version_.fetch_add(1, std::memory_order_acq_rel) + 1;

  if (query_cache_) {
    query_cache_->ClearTable(table_name);
  }
  if (invalidation_mgr_) {
    invalidation_mgr_->ClearTable(table_name);
  }
}

CacheStatisticsSnapshot CacheManager::GetStatistics() const {
  if (!query_cache_) {
    return CacheStatisticsSnapshot{};
  }

  auto snapshot = query_cache_->GetStatistics();

  // Add InvalidationManager memory usage
  if (invalidation_mgr_) {
    snapshot.invalidation_index_memory_bytes = invalidation_mgr_->MemoryUsage();
  }
  if (invalidation_queue_) {
    snapshot.invalidation_queue_memory_bytes = invalidation_queue_->MemoryUsage();
  }
  if (query_cache_) {
    snapshot.accounted_memory_bytes = query_cache_->MemoryUsage() + snapshot.invalidation_index_memory_bytes +
                                      snapshot.invalidation_queue_memory_bytes;
  }

  return snapshot;
}

bool CacheManager::Enable() {
  std::lock_guard<std::mutex> serialize_lock(serialize_mutex_);

  // Cache can only be enabled if it was initialized at startup
  if (!query_cache_ || !invalidation_mgr_ || !invalidation_queue_) {
    return false;
  }

  // Retry an LRU worker start that failed at construction.
  if (!query_cache_->IsBackgroundWorkerRunning()) {
    if (const auto lru_start_result = query_cache_->StartBackgroundWorker(); !lru_start_result) {
      enabled_.store(false, std::memory_order_release);
      mygram::utils::StructuredLog()
          .Event("cache_lru_worker_start_failed")
          .FieldError(lru_start_result.error())
          .Error();
      return false;
    }
  }

  // Enable order: start the invalidation queue BEFORE flipping
  // enabled_ to true. Otherwise an Invalidate() observing enabled_ == true
  // would call invalidation_queue_->Enqueue while running_ is still false;
  // Enqueue would either fall through to its synchronous fallback (an
  // inconsistency vs. the async contract) or, worse, observe a stale
  // stopped_ == true (set by the previous Stop() and reset by Start()) and
  // silently drop the event entirely.
  //
  // Symmetric with Disable(), which stops the queue first and then flips
  // enabled_ to false.
  if (!invalidation_queue_->IsRunning()) {
    const auto start_result = invalidation_queue_->Start();
    if (!start_result.has_value()) {
      enabled_.store(false, std::memory_order_release);
      mygram::utils::StructuredLog()
          .Event("cache_invalidation_worker_start_failed")
          .Field("error", start_result.error().message())
          .Error();
      return false;
    }
  }

  enabled_.store(true, std::memory_order_release);

  return true;
}

void CacheManager::Disable() {
  // Serialize the entire lifecycle transition with Enable and cache mutation.
  // This keeps enabled_ and the invalidation worker in one coherent state.
  std::lock_guard<std::mutex> serialize_lock(serialize_mutex_);

  // Flip enabled_ before Clear() so a concurrent Insert observing the new state short-circuits
  // at the enabled_ check and cannot repopulate the cache after it is emptied.
  enabled_.store(false, std::memory_order_release);

  // Stop the invalidation queue after closing the public enabled_ gate so no
  // new invalidation work can be enqueued while Stop() drains pending work.
  if (invalidation_queue_ && invalidation_queue_->IsRunning()) {
    invalidation_queue_->Stop();
  }

  //
  // Clear() short-circuits when !enabled_, so we run query_cache_->Clear()
  // and invalidation_mgr_->Clear() directly here. This is the safe default:
  // invalidation events arriving during the disabled window would be
  // silently dropped, so we proactively flush rather than leave potentially
  // stale entries to be served on re-enable.
  // Run the same body as CacheManager::Clear() but bypass the enabled_ guard.
  // We still take serialize_mutex_ to serialize against any in-flight Insert
  // that already passed the enabled_ check before we flipped it. Insert()
  // re-checks enabled_ after acquiring the same mutex, so a caller that was
  // queued behind this Clear exits without adding post-disable metadata.
  last_global_clear_version_ = data_version_.fetch_add(1, std::memory_order_acq_rel) + 1;
  table_data_versions_.clear();
  if (query_cache_) {
    query_cache_->Clear();
  }
  if (invalidation_mgr_) {
    invalidation_mgr_->Clear();
  }
}

void CacheManager::SetMinQueryCost(double min_query_cost_ms) {
  if (query_cache_) {
    query_cache_->SetMinQueryCost(min_query_cost_ms);
  }
}

void CacheManager::SetTtl(int ttl_seconds) {
  ttl_seconds_ = ttl_seconds;
  // Apply TTL to query cache if it exists
  if (query_cache_) {
    query_cache_->SetTtl(ttl_seconds);
  }
}

size_t CacheManager::GetTrackedInvalidationEntries() const {
  if (!invalidation_mgr_) {
    return 0;
  }
  return invalidation_mgr_->GetTrackedEntryCount();
}

}  // namespace mygramdb::cache
