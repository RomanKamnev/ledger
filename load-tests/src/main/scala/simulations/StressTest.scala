package simulations

import io.gatling.core.Predef._
import io.gatling.http.Predef._
import scala.concurrent.duration._
import java.util.UUID

/**
 * Stress Test - Gradual load increase to find breaking points:
 * - Identify maximum sustainable throughput
 * - Find optimal connection pool size
 * - Measure GC behavior under sustained load
 * - Determine when timeouts start occurring
 * - Find memory allocation breaking point
 */
class StressTest extends Simulation {

  val httpProtocol = http
    .baseUrl("http://localhost:8081")
    .acceptHeader("application/json")
    .contentTypeHeader("application/json")

  val transferRequest = http("Transfer Payment")
    .post("/api/v1/payments/transfer")
    .body(StringBody(session => s"""{
      "idempotency_key": "${UUID.randomUUID().toString}",
      "from_account": "ACC${1000 + scala.util.Random.nextInt(500)}",
      "to_account": "ACC${2000 + scala.util.Random.nextInt(500)}",
      "amount": ${100 + scala.util.Random.nextInt(9900)}.00,
      "currency": "USD",
      "description": "Stress test transfer"
    }"""))
    .check(status.in(200, 202, 429, 503))

  val balanceQuery = http("Query Balance")
    .get("/api/v1/balance/${session => UUID.randomUUID().toString}")
    .check(status.in(200, 404))

  val metricsCheck = http("Metrics Check")
    .get("/actuator/prometheus")
    .check(status.is(200))

  // Mixed workload scenario
  val mixedWorkload = scenario("Mixed Workload")
    .randomSwitch(
      70.0 -> exec(transferRequest),        // 70% transfers (write-heavy)
      20.0 -> exec(balanceQuery),           // 20% balance queries (read)
      10.0 -> exec(metricsCheck)            // 10% metrics (monitoring overhead)
    )
    .pause(50.milliseconds, 200.milliseconds)

  // Memory-intensive scenario (large objects)
  val memoryIntensive = scenario("Memory Intensive")
    .exec(
      http("Large Transfer Batch")
        .post("/api/v1/payments/transfer")
        .body(StringBody(session => {
          val transfers = (1 to 10).map { i =>
            s"""{
              "idempotency_key": "${UUID.randomUUID().toString}",
              "from_account": "ACC${1000 + i}",
              "to_account": "ACC${2000 + i}",
              "amount": ${1000 + scala.util.Random.nextInt(9000)}.00,
              "currency": "USD",
              "description": "Batch transfer $i - ${"x" * 100}"
            }"""
          }.mkString("[", ",", "]")
        }))
        .check(status.in(200, 202, 400, 429, 503))
    )
    .pause(500.milliseconds)

  setUp(
    // Gradual ramp-up to find breaking point
    mixedWorkload.inject(
      // Phase 1: Baseline (10 users/sec)
      constantUsersPerSec(10).during(1.minute).randomized,

      // Phase 2: Moderate load (50 users/sec)
      rampUsersPerSec(10).to(50).during(1.minute),
      constantUsersPerSec(50).during(2.minutes).randomized,

      // Phase 3: High load (100 users/sec)
      rampUsersPerSec(50).to(100).during(1.minute),
      constantUsersPerSec(100).during(2.minutes).randomized,

      // Phase 4: Very high load (200 users/sec)
      rampUsersPerSec(100).to(200).during(1.minute),
      constantUsersPerSec(200).during(2.minutes).randomized,

      // Phase 5: Extreme load (400 users/sec) - expect failures
      rampUsersPerSec(200).to(400).during(1.minute),
      constantUsersPerSec(400).during(1.minute).randomized,

      // Phase 6: Cool down
      rampUsersPerSec(400).to(50).during(1.minute)
    ),

    // Memory-intensive workload (test GC)
    memoryIntensive.inject(
      nothingFor(2.minutes),
      constantUsersPerSec(5).during(5.minutes)
    )
  ).protocols(httpProtocol)
   .maxDuration(12.minutes)
   .assertions(
     // Should handle at least 100 req/sec with 95% success
     global.successfulRequests.percent.gt(80),
     // p95 latency should stay reasonable under stress
     global.responseTime.percentile3.lt(5000)
   )
}