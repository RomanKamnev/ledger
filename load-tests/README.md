# Load Tests

## Run Tests

```bash
# All load tests
mvn gatling:test

# Specific test
mvn gatling:test -Dgatling.simulationClass=simulations.PaymentLoadTest
mvn gatling:test -Dgatling.simulationClass=simulations.StressTest
mvn gatling:test -Dgatling.simulationClass=simulations.SpikeTest
mvn gatling:test -Dgatling.simulationClass=simulations.IdempotencyTest
```

## Test Scenarios

- **PaymentLoadTest**: Gradual ramp-up, sustained load
- **StressTest**: Incremental load increase to find limits
- **SpikeTest**: Sudden traffic spikes
- **IdempotencyTest**: Concurrent requests with same idempotency key