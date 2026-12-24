#pragma once

#include <gtest/gtest.h>

#include "cache/cache_entry.h"
#include "cache/cache_key.h"
#include "cache/invalidation_manager.h"

namespace mygramdb::testing {

/**
 * Registers a resident entry the way an admitted insert does: pending first,
 * then promoted. A key whose earlier generation is still registered fails.
 */
inline void RegisterResidentEntry(cache::InvalidationManager& manager, const cache::CacheKey& key,
                                  const cache::CacheMetadata& metadata) {
  const cache::CacheEntryIdentity identity{key, metadata.entry_generation};
  ASSERT_TRUE(manager.RegisterPendingCacheEntry(identity, metadata)) << "the identity is already registered";
  ASSERT_EQ(manager.PromotePendingCacheEntry(identity, metadata.cache_discriminator),
            cache::InvalidationManager::PendingRegistrationStatus::kValid);
}

}  // namespace mygramdb::testing
