package simulations;

import io.gatling.javaapi.core.*;
import io.gatling.javaapi.http.*;
import java.util.UUID;
import java.util.Random;
import java.time.Duration;

import static io.gatling.javaapi.core.CoreDsl.*;
import static io.gatling.javaapi.http.HttpDsl.*;

public class PaymentLoadTest extends Simulation {

    private static final Random random = new Random();

    HttpProtocolBuilder httpProtocol = http
        .baseUrl("http://localhost:8081")
        .acceptHeader("application/json")
        .contentTypeHeader("application/json");

    ChainBuilder transferRequest = exec(
        http("Transfer Payment")
            .post("/api/v1/payments/transfer")
            .body(StringBody(session -> String.format("""
                {
                  "idempotency_key": "%s",
                  "from_account": "ACC001",
                  "to_account": "ACC002",
                  "amount": %.2f,
                  "currency": "USD",
                  "description": "Load test transfer"
                }
                """,
                UUID.randomUUID().toString(),
                100.0 + random.nextInt(900)
            )))
            .check(status().in(200, 202))
    ).pause(Duration.ofSeconds(1));

    ScenarioBuilder scn = scenario("Payment Load Test")
        .exec(transferRequest);

    {
        setUp(
            scn.injectOpen(
                rampUsers(100).during(Duration.ofSeconds(30)),
                constantUsersPerSec(50).during(Duration.ofSeconds(60)),
                rampUsers(200).during(Duration.ofSeconds(30))
            )
        ).protocols(httpProtocol)
         .assertions(
             global().responseTime().max().lt(5000),
             global().successfulRequests().percent().gt(95.0)
         );
    }
}