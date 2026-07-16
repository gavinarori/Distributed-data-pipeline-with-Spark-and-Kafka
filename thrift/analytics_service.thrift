include "event.thrift"

namespace py analytics.service
namespace scala analytics.service

struct ProductStats {
  1: required string productId,
  2: required i64 viewCount,
  3: required i64 purchaseCount,
  4: required double revenue
}

struct UserStats {
  1: required string userId,
  2: required i64 totalEvents,
  3: required i64 totalPurchases,
  4: required double lifetimeValue
}

struct Alert {
  1: required string userId,
  2: required string reason,
  3: required i64 timestamp,
  4: required i64 eventCountInWindow
}

exception NotFoundException {
  1: required string message
}

service AnalyticsService {

  // Historical / batch-backed lookups
  UserStats getUserStats(1: string userId) throws (1: NotFoundException e),

  list<ProductStats> getTopProducts(1: i32 limit, 2: string window),

  // Live / streaming-backed lookups
  list<Alert> getLiveAlerts(1: i32 limit),

  // Health check convention used by Baseplate/Thrift services
  bool isHealthy()
}
