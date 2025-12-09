package simulations;

import io.gatling.javaapi.core.*;
import io.gatling.javaapi.http.*;
import java.time.Duration;

import static io.gatling.javaapi.core.CoreDsl.*;
import static io.gatling.javaapi.http.HttpDsl.*;

public class IdempotencyTest extends Simulation {

    private static final String SAME_IDEMPOTENCY_KEY = "idempotency-test-key";

    HttpProtocolBuilder httpProtocol = http
        .baseUrl("http://localhost:8081")
        .acceptHeader("application/json")
        .contentTypeHeader("application/json");

    ChainBuilder transferRequest = exec(
        http("Same Idempotency Key")
            .post("/api/v1/payments/transfer")
            .body(StringBody(String.format("""
                {
                  "idempotency_key": "%s",
                  "from_account": "IDEMP001",
                  "to_account": "IDEMP002",
                  "amount": 100.00,
                  "currency": "USD",
                  "description": "Idempotency test"
                }
                """, SAME_IDEMPOTENCY_KEY)))
            .check(status().in(200, 202))
    );

    ScenarioBuilder scn = scenario("Idempotency Test")
        .exec(transferRequest);

    {
        setUp(
            scn.injectOpen(
                atOnceUsers(50)
            )
        ).protocols(httpProtocol)
         .assertions(
             global().successfulRequests().count().is(50L)
         );
    }
}