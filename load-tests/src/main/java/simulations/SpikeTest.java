package simulations;

import io.gatling.javaapi.core.*;
import io.gatling.javaapi.http.*;
import java.util.UUID;
import java.util.Random;
import java.time.Duration;

import static io.gatling.javaapi.core.CoreDsl.*;
import static io.gatling.javaapi.http.HttpDsl.*;

public class SpikeTest extends Simulation {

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
                  "from_account": "SPIKE_%d",
                  "to_account": "SPIKE_%d",
                  "amount": %.2f,
                  "currency": "USD",
                  "description": "Spike test"
                }
                """,
                UUID.randomUUID().toString(),
                random.nextInt(100),
                random.nextInt(100),
                50.0 + random.nextInt(950)
            )))
            .check(status().in(200, 202, 429, 503))
    );

    ScenarioBuilder scn = scenario("Spike Test")
        .exec(transferRequest);

    {
        setUp(
            scn.injectOpen(
                nothingFor(Duration.ofSeconds(5)),
                atOnceUsers(500),
                nothingFor(Duration.ofSeconds(30)),
                constantUsersPerSec(10).during(Duration.ofSeconds(30)),
                nothingFor(Duration.ofSeconds(5)),
                atOnceUsers(1000),
                nothingFor(Duration.ofSeconds(30))
            )
        ).protocols(httpProtocol)
         .maxDuration(Duration.ofMinutes(5));
    }
}