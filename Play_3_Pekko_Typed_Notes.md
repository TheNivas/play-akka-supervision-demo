# Play 3 + Scala 3 + Apache Pekko Typed

A backend-only calculator application and practical actor programming guide. This is the third version of the Play/Akka supervision lab: Classic Akka → Classic Pekko → Typed Pekko.

## Contents

- [Setup and complete application](#setup-and-complete-application)
- [Architecture and request lifecycle](#architecture-and-request-lifecycle)
- [Actor fundamentals](#actor-fundamentals)
- [Functional and class-based actors](#functional-and-class-based-actors)
- [Supervision and lifecycle](#supervision-and-lifecycle)
- [Asynchronous DAO operations](#asynchronous-dao-operations)
- [Timers and child monitoring](#timers-and-child-monitoring)
- [Routers and streams](#routers-and-streams)
- [Testing](#testing)
- [Migration cheat sheet](#migration-cheat-sheet)
- [Production checklist](#production-checklist)
- [References](#references)

## Setup and complete application

The example retains Play 3.0.12 and Scala 3.3.7 from the earlier migration notes as illustrative pins, not latest-release claims. Your local Scala 3.9.0 can be retained if your dependency graph resolves and tests pass; official compatibility has not been verified. Use JDK 21 and sbt. Do not mix Pekko module versions. The examples below have not been compiled in this environment.

```text
play-pekko-typed/
├── app/
│   ├── actors/WorkerActor.scala
│   ├── actors/SupervisorActor.scala
│   ├── controllers/CalculatorController.scala
│   └── Module.scala
├── conf/application.conf
├── conf/routes
├── project/plugins.sbt
├── project/build.properties
└── build.sbt
```

### build.sbt

```scala
name := "play-pekko-typed"
version := "1.0.0"
scalaVersion := "3.3.7"
lazy val root = (project in file(".")).enablePlugins(PlayScala)
libraryDependencies += guice
```

### project/plugins.sbt

```scala
addSbtPlugin("org.playframework" % "sbt-plugin" % "3.0.12")
```

### project/build.properties

```properties
sbt.version=1.10.7
```

Run `sbt dependencyTree` and `sbt evicted`. If `pekko-actor-typed` is absent, add `"org.apache.pekko" %% "pekko-actor-typed" % pekkoVersion` with `pekkoVersion` defined as the exact resolved Pekko actor version. Use the same version for typed testkit and other Pekko modules.

### app/actors/WorkerActor.scala

```scala
package actors

import org.apache.pekko.actor.typed.*
import org.apache.pekko.actor.typed.scaladsl.Behaviors

object WorkerActor:
  enum Command:
    case Calculate(a: Int, b: Int, replyTo: ActorRef[Response])
    case Crash

  enum Response:
    case Calculated(result: Int)
    case Failed(reason: String)

  def apply(): Behavior[Command] =
    Behaviors.setup { context =>
      context.log.info("Worker started")
      Behaviors.receiveMessage[Command] {
        case Command.Calculate(_, 0, replyTo) =>
          replyTo ! Response.Failed("Division by zero")
          Behaviors.same
        case Command.Calculate(a, b, replyTo) =>
          replyTo ! Response.Calculated(a / b)
          Behaviors.same
        case Command.Crash =>
          throw new ArithmeticException("Simulated failure")
      }.receiveSignal {
        case (_, PreRestart) =>
          context.log.warn("Worker restarting")
          Behaviors.same
        case (_, PostStop) =>
          context.log.info("Worker stopped")
          Behaviors.same
      }
    }
```

The object is a behavior factory, not an actor singleton. Every spawn creates an independent actor with its own mailbox. The `replyTo` reference replaces Classic `sender()`. `Command` and `Response` are closed enums, with parameterized cases. Invalid input is a normal response; Crash intentionally demonstrates supervision.

### app/actors/SupervisorActor.scala

```scala
package actors

import org.apache.pekko.actor.typed.*
import org.apache.pekko.actor.typed.scaladsl.Behaviors
import scala.concurrent.duration.*

object SupervisorActor:
  def apply(): Behavior[WorkerActor.Command] =
    Behaviors.setup { context =>
      val worker = context.spawn(
        Behaviors.supervise(WorkerActor())
          .onFailure[ArithmeticException](
            SupervisorStrategy.restart.withLimit(3, 1.minute)
          ),
        "worker"
      )
      Behaviors.receiveMessage { command =>
        worker ! command
        Behaviors.same
      }
    }
```

The supervisor shares the worker's protocol for this small application. In a larger application, give the supervisor its own enum for routing and lifecycle notifications. The original command contains the reply address, so forwarding is ordinary tell (`!`).

### app/Module.scala

```scala
import com.google.inject.AbstractModule
import play.api.libs.concurrent.PekkoGuiceSupport
import actors.SupervisorActor

class Module extends AbstractModule with PekkoGuiceSupport:
  override def configure(): Unit =
    bindTypedActor(SupervisorActor(), "supervisor")
```

Guice binds a named typed reference. The root `Module` is normally discovered automatically by Play; do not register it twice.

### app/controllers/CalculatorController.scala

```scala
package controllers

import javax.inject.*
import org.apache.pekko.actor.ActorSystem
import org.apache.pekko.actor.typed.{ActorRef, Scheduler}
import org.apache.pekko.actor.typed.scaladsl.AskPattern.*
import org.apache.pekko.actor.typed.scaladsl.adapter.*
import org.apache.pekko.util.Timeout
import play.api.mvc.*
import play.api.libs.json.Json
import scala.concurrent.ExecutionContext
import scala.concurrent.duration.*
import actors.WorkerActor.{Command, Response}

@Singleton
class CalculatorController @Inject()(
    cc: ControllerComponents,
    @Named("supervisor") supervisor: ActorRef[Command],
    system: ActorSystem
)(using ec: ExecutionContext) extends AbstractController(cc):

  private given Timeout = Timeout(3.seconds)
  private given Scheduler = system.toTyped.scheduler

  def calculate(a: Int, b: Int): Action[AnyContent] =
    Action.async {
      supervisor.ask[Response](replyTo => Command.Calculate(a, b, replyTo))
        .map {
          case Response.Calculated(result) => Ok(Json.obj("result" -> result))
          case Response.Failed(reason) => BadRequest(Json.obj("error" -> reason))
        }
        .recover {
          case _: java.util.concurrent.TimeoutException =>
            GatewayTimeout(Json.obj("error" -> "Actor response timed out"))
        }
    }

  def crash(): Action[AnyContent] = Action {
    supervisor ! Command.Crash
    Accepted(Json.obj("message" -> "Crash command submitted"))
  }
```

Typed ask returns `Future[Response]`, with no `mapTo` cast. The timeout is a `java.util.concurrent.TimeoutException` (also covers Classic AskTimeoutException). The scheduler comes from Play's existing actor system; do not create a second system per request. Keep methods indented inside the controller, or use explicit braces, to avoid the earlier `Action` type-versus-term compilation error.

### conf/routes

```text
GET   /calculate/:a/:b  controllers.CalculatorController.calculate(a: Int, b: Int)
POST  /crash            controllers.CalculatorController.crash()
```

### conf/application.conf

```hocon
play.pekko.actor-system = "application"
pekko.loglevel = "INFO"
```

### Run and smoke test

```bash
sbt clean compile
sbt run
curl -i http://localhost:9000/calculate/10/2
curl -i http://localhost:9000/calculate/10/0
curl -i -X POST http://localhost:9000/crash
curl -i http://localhost:9000/calculate/10/2
```

Expected results: 200 with result 5; 400 with division-by-zero error; 202 for submitting Crash; then 200 after restart (assuming restart budget remains). Play CSRF configuration may require a token for browser requests. Never disable CSRF globally just to expose a test route. Remove Crash and its route before production.

## Architecture and request lifecycle

```mermaid
flowchart TD
  HTTP[HTTP client] --> C[Play Controller]
  C -->|Typed ask| S[Supervisor Actor]
  S -->|Tell with replyTo| W[Worker Actor]
  W -->|Response| R[Temporary reply actor]
  R -->|Future completed| C
  C --> HTTP
```

```mermaid
sequenceDiagram
  participant C as Controller
  participant S as Supervisor
  participant W as Worker
  participant R as Ask reply actor
  C->>S: Calculate(a,b,replyTo)
  S->>W: Same command
  W->>R: Calculated or Failed
  R-->>C: Complete Future
```

The ask timeout does not cancel the underlying work. A late reply may go to dead letters. Tell is asynchronous and does not guarantee delivery or processing. A successful HTTP 202 acknowledges submission only.

## Actor fundamentals

| API | Meaning |
|---|---|
| `Behavior[T]` | Describes how to process messages of type T |
| `ActorRef[T]` | Address that accepts messages of type T |
| `Behaviors.setup` | Deferred initialization with actor context |
| `Behaviors.receiveMessage` | Message handler returning next behavior |
| `Behaviors.receive` | Handler with context and message |
| `Behaviors.same` | Keep current behavior |
| `Behaviors.unhandled` | Mark message unhandled |
| `Behaviors.stopped` | Stop current actor |
| `context.spawn` | Create named child actor |
| `context.self` | Reference to current actor |
| `context.log` | Actor-aware logger |

Actors process one mailbox message at a time; different actors can run concurrently on a shared dispatcher. They do not each own a dedicated thread. Do not block a dispatcher or access actor-confined state from arbitrary Future callbacks. Ordering is not a global guarantee; multiple senders can interleave.

### Enum versus sealed trait

Use Scala 3 enums for simple closed protocols. Both enums and sealed traits support exhaustive matching. Sealed traits are useful for layered protocols and complex inheritance. Neither makes Classic ActorRef type-safe; typed references enforce the protocol.

## Functional and class-based actors

### Functional counter with immutable state

```scala
import org.apache.pekko.actor.typed.*
import org.apache.pekko.actor.typed.scaladsl.Behaviors

object CounterActor:
  enum Command:
    case Increment
    case Reset
    case GetCount(replyTo: ActorRef[Int])

  def apply(): Behavior[Command] = running(0)

  private def running(count: Int): Behavior[Command] =
    Behaviors.receiveMessage {
      case Command.Increment => running(count + 1)
      case Command.Reset => running(0)
      case Command.GetCount(replyTo) =>
        replyTo ! count
        Behaviors.same
    }
```

Returning `running(count + 1)` changes behavior, not actor identity. The mailbox and ActorRef remain the same. This is not ordinary unbounded recursion: Pekko invokes the returned behavior for subsequent messages.

### Class-based equivalent

Using the same CounterActor protocol, replace its factory with `Behaviors.setup(ctx => new CounterBehavior(ctx))`.

```scala
import org.apache.pekko.actor.typed.*
import org.apache.pekko.actor.typed.scaladsl.{AbstractBehavior, ActorContext}

class CounterBehavior(ctx: ActorContext[CounterActor.Command])
    extends AbstractBehavior[CounterActor.Command](ctx):
  import CounterActor.Command.*
  private var count = 0
  override def onMessage(message: CounterActor.Command): Behavior[CounterActor.Command] =
    message match
      case Increment =>
        count += 1
        this
      case Reset =>
        count = 0
        this
      case GetCount(replyTo) =>
        replyTo ! count
        this
```

Functional actors are a good default for immutable state; class-based actors can simplify large mutable state machines. Both have the same runtime actor model. Never place mutable per-actor state in the singleton companion object.

## Supervision and lifecycle

| Strategy | Result |
|---|---|
| `restart` | Reinitialize behavior; discard failing message |
| `resume` | Continue with existing behavior; discard failing message |
| `stop` | Terminate actor |
| `restartWithBackoff` | Delay restarts with exponential backoff and jitter |

```scala
Behaviors.supervise(WorkerActor())
  .onFailure[ArithmeticException](SupervisorStrategy.restart.withLimit(3, 1.minute))
```

The fourth qualifying failure within the restart window can stop the worker. The minimal supervisor does not recreate a stopped worker; subsequent asks can time out. Typed actors normally stop on unhandled exceptions, unlike the usual Classic default restart. Restart preserves ActorRef but resets state initialized inside supervised setup. A failed message is not automatically replayed. PreRestart is emitted before restart; PostStop is not emitted for restart itself. Use both signals for relevant cleanup.

```scala
Behaviors.supervise(WorkerActor())
  .onFailure[Exception](SupervisorStrategy.restartWithBackoff(
    200.millis, 10.seconds, 0.2
  ))
```

Use backoff for genuinely transient failures. Do not restart on every validation or authorization error. Broad exception handling here is illustrative; classify failures in production. Supervision is not a retry mechanism for business operations.

## Asynchronous DAO operations

Use `pipeToSelf` to convert a Future completion into an internal message. The DAO is injected into the behavior factory; it must return a Future without blocking the actor thread.

```scala
import org.apache.pekko.actor.typed.*
import org.apache.pekko.actor.typed.scaladsl.Behaviors
import scala.concurrent.Future
import scala.util.{Try, Success, Failure}

object TaskActor:
  case class Task(id: Long, name: String)
  trait TaskDAO:
    def find(id: Long): Future[Option[Task]]

  enum Response:
    case Found(task: Task)
    case NotFound
    case Unavailable

  enum Command:
    case Get(id: Long, replyTo: ActorRef[Response])
    case Loaded(result: Try[Option[Task]], replyTo: ActorRef[Response])

  def apply(dao: TaskDAO): Behavior[Command] =
    Behaviors.setup { ctx =>
      Behaviors.receiveMessage {
        case Command.Get(id, replyTo) =>
          ctx.pipeToSelf(dao.find(id))(result => Command.Loaded(result, replyTo))
          Behaviors.same
        case Command.Loaded(Success(Some(task)), replyTo) =>
          replyTo ! Response.Found(task)
          Behaviors.same
        case Command.Loaded(Success(None), replyTo) =>
          replyTo ! Response.NotFound
          Behaviors.same
        case Command.Loaded(Failure(error), replyTo) =>
          ctx.log.error("DAO lookup failed", error)
          replyTo ! Response.Unavailable
          Behaviors.same
      }
    }
```

```mermaid
sequenceDiagram
  participant A as TaskActor
  participant D as DAO
  participant M as Actor mailbox
  A->>D: find(id)
  Note over A: Free to process other messages
  D-->>M: Loaded via pipeToSelf
  M->>A: Process Loaded
  Note over A: Reply safely from actor handler
```

Future completions may arrive out of order. Use correlation IDs or versions when updating state; limit in-flight work to protect the DB pool. For public APIs, consider a sealed public protocol and private internal messages instead of exposing Loaded as an enum case. A synchronous exception thrown by the DAO before returning a Future is distinct from a failed Future.

## Timers and child monitoring

### Periodic timer

```scala
import org.apache.pekko.actor.typed.*
import org.apache.pekko.actor.typed.scaladsl.Behaviors
import scala.concurrent.duration.*

object HeartbeatActor:
  enum Command:
    case Tick
    case Stop

  def apply(): Behavior[Command] =
    Behaviors.withTimers { timers =>
      timers.startTimerWithFixedDelay(Command.Tick, 5.seconds)
      Behaviors.setup { ctx =>
        Behaviors.receiveMessage {
          case Command.Tick =>
            ctx.log.info("Heartbeat")
            Behaviors.same
          case Command.Stop => Behaviors.stopped
        }
      }
    }
```

`startSingleTimer` schedules once; fixed delay avoids fixed-rate catch-up bursts after long pauses. Timers deliver messages to the mailbox, not concurrent callbacks. They are not durable across process failure.

### DeathWatch

```scala
// Inside a supervisor with its own Command protocol:
// enum Command:
//   case WorkerStopped
//   case Forward(command: WorkerActor.Command)
val worker = context.spawn(WorkerActor(), "worker")
context.watchWith(worker, Command.WorkerStopped)
```

Handle WorkerStopped explicitly, decide whether to recreate the worker or report unavailable. Use a retry budget/backoff rather than infinite immediate respawn. DeathWatch reports termination, not each restart.

## Routers and streams

### Worker pool

```scala
import org.apache.pekko.actor.typed.scaladsl.Routers
// Inside Behaviors.setup:
val pool = context.spawn(Routers.pool(4)(WorkerActor()), "workers")
pool ! command
```

A pool distributes messages among routees. It is not a guarantee of ordering across workers. Use entity-specific routing for stateful tasks. Add supervision to the routee behavior as needed.

### Pekko Streams integration

```scala
import org.apache.pekko.stream.scaladsl.{Source, Sink}
import org.apache.pekko.actor.typed.scaladsl.AskPattern.*
// Requires an implicit Materializer, typed Scheduler and Timeout.
val results = Source(1 to 100)
  .mapAsync(4)(n => supervisor.ask[WorkerActor.Response](
    replyTo => WorkerActor.Command.Calculate(n, 2, replyTo)
  ))
  .runWith(Sink.seq)
```

`mapAsync(4)` bounds concurrent asks and preserves input order in output; `mapAsyncUnordered` emits completed results without preserving order. A failed ask normally fails the stream. Sink.seq is appropriate only for bounded data; for large ingestion, use batched writes or a streaming sink. Actor tell alone does not provide stream backpressure.

## Testing

Add `"org.apache.pekko" %% "pekko-actor-testkit-typed" % pekkoVersion % Test` using the resolved actor version. The following standalone test harness can be adapted to ScalaTest; put it under test sources and run using `Test / runMain WorkerSmokeTest`.

```scala
import actors.WorkerActor
import org.apache.pekko.actor.testkit.typed.scaladsl.ActorTestKit

object WorkerSmokeTest:
  def main(args: Array[String]): Unit =
    val kit = ActorTestKit()
    try
      val worker = kit.spawn(WorkerActor())
      val probe = kit.createTestProbe[WorkerActor.Response]()
      worker ! WorkerActor.Command.Calculate(10, 2, probe.ref)
      probe.expectMessage(WorkerActor.Response.Calculated(5))
      worker ! WorkerActor.Command.Calculate(10, 0, probe.ref)
      probe.expectMessage(WorkerActor.Response.Failed("Division by zero"))
    finally kit.shutdownTestKit()
```

Test supervised restart by spawning SupervisorActor, sending Crash then Calculate from the same sender context, and asserting a response. Also test restart exhaustion, child termination, DAO failures, timeout handling and controller status codes. Use probes rather than arbitrary sleeps. TestKit assertions above are examples, not executed results.

## Migration cheat sheet

| Classic | Typed |
|---|---|
| `extends Actor` | `Behavior[T]` or `AbstractBehavior[T]` |
| `Props` | Behavior factory |
| `ActorRef` | `ActorRef[T]` |
| `receive` | `receiveMessage` / `onMessage` |
| `sender()` | Explicit replyTo |
| `forward` | Tell original command |
| `ask` + `mapTo` | Typed ask |
| `context.actorOf` | `context.spawn` |
| `context.become` | Return next behavior |
| `supervisorStrategy` | `Behaviors.supervise` |
| `preStart` | `Behaviors.setup` |
| `preRestart` | `PreRestart` signal |
| `postStop` | `PostStop` signal |
| `bindActor` | `bindTypedActor` |

Classic and Typed actors can coexist in one Pekko system using `scaladsl.adapter.*`. Migrate one protocol at a time. Typed is not inherently faster; its principal advantage is explicit protocols and compile-time checks.

## Production checklist

- Separate expected domain errors from unexpected exceptions.
- Define bounded request concurrency, mailbox policies and overload handling.
- Use deadlines and idempotency for retryable writes; ask timeout does not imply failure to execute.
- Use dedicated dispatchers for unavoidable blocking I/O.
- Watch critical children and handle termination explicitly.
- Do not expose deliberate crash commands in production.
- Use structured logs, correlation IDs, latency and timeout metrics.
- Keep durable job progress in a database or appropriate persistence layer; actor memory is not durable.
- For remote actors, configure supported serialization and test schema evolution; enum protocols do not automatically guarantee wire compatibility.
- Test graceful shutdown and failure recovery before deployment.

## References

- [Play 3 Pekko integration](https://www.playframework.com/documentation/3.0.x/ScalaPekko)
- [Play dependency injection](https://www.playframework.com/documentation/3.0.x/ScalaDependencyInjection)
- [Pekko Typed actors](https://pekko.apache.org/docs/pekko/current/typed/actors.html)
- [Interaction patterns and ask](https://pekko.apache.org/docs/pekko/current/typed/interaction-patterns.html)
- [Fault tolerance](https://pekko.apache.org/docs/pekko/current/typed/fault-tolerance.html)
- [Actor lifecycle](https://pekko.apache.org/docs/pekko/current/typed/actor-lifecycle.html)
- [Routers](https://pekko.apache.org/docs/pekko/current/typed/routers.html)
- [Testing](https://pekko.apache.org/docs/pekko/current/typed/testing.html)
- [Classic to Typed](https://pekko.apache.org/docs/pekko/current/typed/from-classic.html)
- [Scala 3 enums](https://docs.scala-lang.org/scala3/reference/enums/enums.html)
- [Earlier Play/Akka notes](Play_2.9_Akka_Supervision.md)
- [Earlier Play/Pekko Classic migration](Play_3.0_Scala_3_Pekko_Migration.md)
