package simulations

import io.gatling.core.Predef._
import io.gatling.http.Predef._
import scala.concurrent.duration._
import java.util.UUID

class PaymentLoadTest extends Simulation {

  val httpProtocol = http
    .baseUrl("http://localhost:8081")
    .acceptHeader("application/json")
    .contentTypeHeader("application/json")

  val transferRequest = http("Transfer Payment")
    .post("/api/v1/payments/transfer")
    .body(StringBody(session => s"""{
      "idempotency_key": "${UUID.randomUUID().toString}",
      "from_account": "ACC001",
      "to_account": "ACC002",
      "amount": ${100 + scala.util.Random.nextInt(900)}.00,
      "currency": "USD",
      "description": "Load test transfer"
    }"""))
    .check(status.in(200, 202))

  val scn = scenario("Payment Load Test")
    .exec(transferRequest)
    .pause(1)

  setUp(
    scn.inject(
      rampUsers(100).during(30.seconds),
      constantUsersPerSec(50).during(60.seconds),
      rampUsers(200).during(30.seconds)
    )
  ).protocols(httpProtocol)
   .assertions(
     global.responseTime.max.lt(5000),
     global.successfulRequests.percent.gt(95)
   )
}