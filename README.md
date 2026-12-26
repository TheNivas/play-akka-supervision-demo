# Play + Akka Supervision

Minimal Scala 2.13 / Play 2.9 / Akka Classic backend. Requires JDK 17 and sbt.

```sh
sbt clean compile
sbt run
```

In another terminal:

```sh
curl -i localhost:9000/calculate/10/2 # 200, result 5
curl -i localhost:9000/calculate/10/0 # 504 after 3 seconds; worker restarts
curl -i localhost:9000/calculate/20/4 # 200, result 5
```

## Request flow

```mermaid
flowchart LR
 Client --> Router --> Controller --> Supervisor --> Worker
 Worker --> Controller
```

- [Routes](conf/routes) bind integer path parameters.
- [Controller](app/controllers/CalculatorController.scala) uses Ask and Action.async, without blocking.
- [Module](app/Module.scala) binds the supervisor in Play's managed ActorSystem.
- [Supervisor](app/actors/SupervisorActor.scala) creates a child and forwards messages preserving the sender. OneForOneStrategy restarts the failed child only.
- [Worker](app/actors/WorkerActor.scala) calculates integer division and replies to the Ask sender.

Division by zero deliberately throws to demonstrate supervision. Restart preserves the ActorRef but resets instance state; the failed message is not retried. The Ask times out because no reply was sent. After more than three restart attempts within one minute, the worker stops; restart the application to recover. In production, validate division by zero and return HTTP 400 instead.

[Play Akka integration](https://www.playframework.com/documentation/2.9.x/ScalaAkka) | [Akka fault tolerance](https://doc.akka.io/docs/akka/2.6/fault-tolerance.html)

Verification: source packaged; compilation and runtime not verified in this environment.
