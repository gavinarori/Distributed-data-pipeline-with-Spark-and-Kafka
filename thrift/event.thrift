namespace py analytics.event
namespace scala analytics.event

enum EventType {
  VIEW = 0,
  CLICK = 1,
  ADD_TO_CART = 2,
  PURCHASE = 3
}

struct Event {
  1: required string eventId,
  2: required string userId,
  3: required string productId,
  4: required EventType eventType,
  5: required i64 timestamp,   // epoch millis
  6: optional double price,    // set for PURCHASE events
  7: optional string sessionId
}
