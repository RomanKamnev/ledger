package simulations;

import io.gatling.javaapi.core.*;
import io.gatling.javaapi.http.*;
import java.util.UUID;
import java.util.Random;
import java.time.Duration;

import static io.gatling.javaapi.core.CoreDsl.*;
import static io.gatling.javaapi.http.HttpDsl.*;

public class StressTest extends Simulation {

    private static final Random random = new Random();

    HttpProtocolBuilder httpProtocol = http
        .baseUrl("http://localhost:8081")
        .acceptHeader("application/json")
        .contentTypeHeader("application/json");

    ChainBuilder transferRequest = exec(
        http("Transfer")
            .post("/api/v1/payments/transfer")
            .body(StringBody(session -> String.format("""
                {
                  "idempotency_key": "%s",
                  "from_account": "STRESS_%d",
                  "to_account": "STRESS_%d",
                  "amount": %.2f,
                  "currency": "USD",
                  "description": "Stress test"
                }
                """,
                UUID.randomUUID().toString(),
                random.nextInt(1000),
                random.nextInt(1000),
                10.0 + random.nextInt(1990)
            )))
            .check(status().in(200, 202, 429, 503))
    );

    ScenarioBuilder scn = scenario("Stress Test")
        .exec(transferRequest);

    {
        setUp(
            scn.injectOpen(
                incrementUsersPerSec(10)
                    .times(10)
                    .eachLevelLasting(Duration.ofSeconds(30))
                    .separatedByRampsLasting(Duration.ofSeconds(10))
                    .startingFrom(10)
            )
        ).protocols(httpProtocol)
         .maxDuration(Duration.ofMinutes(10));
    }
}