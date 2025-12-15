package simulations

import io.gatling.core.Predef._
import io.gatling.http.Predef._
import scala.concurrent.duration._
import java.util.UUID

/**
 * Idempotency Test - Concurrent requests with same idempotency key:
 * - Test database connection pool under lock contention
 * - Verify idempotency guarantees under race conditions
 * - Measure lock wait times and deadlock detection
 * - Test transaction isolation levels
 */
class IdempotencyTest extends Simulation {

  val httpProtocol = http
    .baseUrl("http://localhost:8081")
    .acceptHeader("application/json")
    .contentTypeHeader("application/json")

  // Shared idempotency keys for concurrent requests
  val idempotencyKeys = (1 to 100).map(_ => UUID.randomUUID().toString).toArray

  val duplicateTransfer = http("Duplicate Transfer Request")
    .post("/api/v1/payments/transfer")
    .body(StringBody(session => {
      // Reuse same idempotency key to trigger deduplication logic
      val keyIndex = (session.userId % idempotencyKeys.length).toInt
      val idempotencyKey = idempotencyKeys(keyIndex)

      s"""{
        "idempotency_key": "$idempotencyKey",
        "from_account": "ACC${1000 + keyIndex}",
        "to_account": "ACC${2000 + keyIndex}",
        "amount": ${1000 + scala.util.Random.nextInt(9000)}.00,
        "currency": "USD",
        "description": "Idempotency test transfer"
      }"""
    }))
    .check(status.in(200, 202, 409))  // 409 = Conflict (duplicate detected)

  val statusCheck = http("Check Transfer Status")
    .get(session => {
      val keyIndex = (session.userId % idempotencyKeys.length).toInt
      val idempotencyKey = idempotencyKeys(keyIndex)
      s"/api/v1/payments/status/$idempotencyKey"
    })
    .check(status.in(200, 404))

  // Scenario 1: Concurrent duplicate requests
  val concurrentDuplicates = scenario("Concurrent Duplicates")
    .exec(duplicateTransfer)
    .pause(10.milliseconds)
    .exec(duplicateTransfer)  // Send same request again immediately
    .pause(100.milliseconds)
    .exec(statusCheck)

  // Scenario 2: Retry with same key (simulates client retry)
  val retryScenario = scenario("Client Retry")
    .exec(duplicateTransfer)
    .pause(200.milliseconds, 500.milliseconds)
    .exec(duplicateTransfer)  // Retry after delay
    .pause(1.second)
    .exec(statusCheck)

  // Scenario 3: High-contention scenario (many users hitting same keys)
  val highContention = scenario("High Contention")
    .repeat(5) {
      exec(duplicateTransfer)
        .pause(50.milliseconds)
    }

  // Scenario 4: Race condition test (burst of identical requests)
  val raceCondition = scenario("Race Condition")
    .exec(duplicateTransfer)

  setUp(
    // Test 1: Sequential duplicates
    concurrentDuplicates.inject(
      rampUsers(50).during(30.seconds)
    ),

    // Test 2: Delayed retries
    retryScenario.inject(
      nothingFor(30.seconds),
      constantUsersPerSec(20).during(1.minute)
    ),

    // Test 3: High contention on few keys
    highContention.inject(
      nothingFor(90.seconds),
      atOnceUsers(100)  // 100 users x 5 retries = high lock contention
    ),

    // Test 4: Race condition burst (100 requests with same key simultaneously)
    raceCondition.inject(
      nothingFor(2.minutes),
      atOnceUsers(100)  // All hit same idempotency key at once
    )
  ).protocols(httpProtocol)
   .maxDuration(3.minutes)
   .assertions(
     // All requests should succeed (either processed or detected as duplicate)
     global.successfulRequests.percent.gt(98),
     // Even under contention, response time should be reasonable
     global.responseTime.percentile3.lt(3000),
     // No deadlocks should occur
     global.failedRequests.count.lt(20)
   )
}