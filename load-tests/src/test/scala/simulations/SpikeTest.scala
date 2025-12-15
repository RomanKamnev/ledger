package simulations

import io.gatling.core.Predef._
import io.gatling.http.Predef._
import scala.concurrent.duration._
import java.util.UUID

/**
 * Spike Test - Sudden traffic bursts to test:
 * - Circuit breaker behavior under sudden failures
 * - Connection pool exhaustion and recovery
 * - GC behavior under memory pressure
 * - Bulkhead isolation (if configured)
 */
class SpikeTest extends Simulation {

  val httpProtocol = http
    .baseUrl("http://localhost:8081")
    .acceptHeader("application/json")
    .contentTypeHeader("application/json")

  val transferRequest = http("Transfer Payment")
    .post("/api/v1/payments/transfer")
    .body(StringBody(session => s"""{
      "idempotency_key": "${UUID.randomUUID().toString}",
      "from_account": "ACC${1000 + scala.util.Random.nextInt(100)}",
      "to_account": "ACC${2000 + scala.util.Random.nextInt(100)}",
      "amount": ${100 + scala.util.Random.nextInt(9900)}.00,
      "currency": "USD",
      "description": "Spike test transfer"
    }"""))
    .check(status.in(200, 202, 429, 503))  // Accept rate limiting and circuit breaker responses

  val healthCheck = http("Health Check")
    .get("/actuator/health")
    .check(status.is(200))

  // Scenario 1: Sudden spike (simulates traffic surge)
  val spikeScenario = scenario("Sudden Spike")
    .exec(transferRequest)
    .pause(100.milliseconds)

  // Scenario 2: Concurrent requests (stress connection pool)
  val concurrentScenario = scenario("Concurrent Requests")
    .repeat(10) {
      exec(transferRequest)
    }

  // Scenario 3: Health monitoring during spike
  val monitoringScenario = scenario("Health Monitoring")
    .forever {
      exec(healthCheck)
        .pause(5.seconds)
    }

  setUp(
    // Normal baseline load
    spikeScenario.inject(
      constantUsersPerSec(10).during(30.seconds)
    ),

    // Sudden spike to 500 users
    spikeScenario.inject(
      nothingFor(30.seconds),
      atOnceUsers(500)  // Instant spike - tests circuit breaker and pool exhaustion
    ),

    // Recovery period with lower load
    spikeScenario.inject(
      nothingFor(35.seconds),
      constantUsersPerSec(20).during(30.seconds)
    ),

    // Second spike (test if system recovered)
    spikeScenario.inject(
      nothingFor(65.seconds),
      atOnceUsers(300)
    ),

    // Concurrent connections test (pool exhaustion)
    concurrentScenario.inject(
      nothingFor(95.seconds),
      atOnceUsers(50)  // 50 users x 10 requests = 500 concurrent requests
    ),

    // Continuous health monitoring
    monitoringScenario.inject(
      atOnceUsers(1)
    )
  ).protocols(httpProtocol)
   .maxDuration(3.minutes)
   .assertions(
     // Allow some failures during spike
     global.successfulRequests.percent.gt(70),
     // Response time should recover after spike
     global.responseTime.percentile4.lt(10000)
   )
}